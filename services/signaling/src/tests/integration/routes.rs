use super::super::*;
use moqcast_client::{
    NativeClient, NativeClientConfig, NativeSignalingEvent, SessionRequest,
    TrackCatalogEntry as NativeTrackCatalogEntry,
};
use std::time::Duration;

#[tokio::test]
async fn http_routes_create_and_delete_a_session() {
    let state = test_state();
    let app = integration_router(state.clone());
    let create_response = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/session")
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&valid_session_request()).expect("serialize request"),
                ))
                .expect("build create-session request"),
        )
        .await
        .expect("create-session response");
    assert_eq!(create_response.status(), StatusCode::OK);
    let body = to_bytes(create_response.into_body(), usize::MAX)
        .await
        .expect("read create-session body");
    let session: CreateSessionResponse =
        serde_json::from_slice(&body).expect("deserialize create-session response");
    assert!(state
        .sessions
        .read()
        .expect("session registry lock")
        .get(&session.session_id)
        .is_some());

    let delete_response = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri(format!("/v1/session/{}", session.session_id))
                .header(AUTHORIZATION, format!("Bearer {}", session.token))
                .body(Body::empty())
                .expect("build delete-session request"),
        )
        .await
        .expect("delete-session response");
    assert_eq!(delete_response.status(), StatusCode::OK);
    assert!(state
        .sessions
        .read()
        .expect("session registry lock")
        .get(&session.session_id)
        .is_none());

    let metrics_response = app
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .expect("build metrics request"),
        )
        .await
        .expect("metrics response");
    let metrics = to_bytes(metrics_response.into_body(), usize::MAX)
        .await
        .expect("read metrics body");
    assert!(String::from_utf8_lossy(&metrics).contains("moqcast_signaling_active_sessions 0"));
}

#[tokio::test]
async fn create_session_reports_an_unavailable_registry() {
    let state = test_state();
    let sessions = Arc::clone(&state.sessions);
    let _ = std::thread::spawn(move || {
        let _guard = sessions.write().expect("lock session registry");
        panic!("poison session registry for the test");
    })
    .join();

    let response = integration_router(state)
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/session")
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&valid_session_request()).expect("serialize request"),
                ))
                .expect("build create-session request"),
        )
        .await
        .expect("create-session response");

    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn websocket_route_publishes_and_cleans_up_a_track() {
    let state = test_state();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind test signaling server");
    let address = listener.local_addr().expect("test server address");
    let server = tokio::spawn({
        let app = integration_router(state.clone());
        async move { axum::serve(listener, app).await }
    });

    let session = reqwest::Client::new()
        .post(format!("http://{address}/v1/session"))
        .json(&valid_session_request())
        .send()
        .await
        .expect("create session over HTTP")
        .error_for_status()
        .expect("successful create-session status")
        .json::<CreateSessionResponse>()
        .await
        .expect("deserialize create-session response");
    let websocket_url = format!(
        "ws://{address}/v1/ws?session_id={}&ticket={}",
        session.session_id, session.signaling_ticket
    );
    let (mut socket, response) = tokio_tungstenite::connect_async(websocket_url)
        .await
        .expect("connect signaling websocket");
    assert_eq!(response.status(), StatusCode::SWITCHING_PROTOCOLS);

    let snapshot = tokio::time::timeout(Duration::from_secs(1), next_business_text(&mut socket))
        .await
        .expect("room snapshot arrives")
        .expect("snapshot text frame");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&snapshot).expect("parse room snapshot")["type"],
        "room.snapshot"
    );

    let published_track = track("publisher-1", "camera/main/video");
    let published = ClientSignalingMessage::new(ClientSignalingEvent::TrackPublished(TrackEvent {
        track: published_track.clone(),
    }));
    socket
        .send(TungsteniteMessage::Text(
            serde_json::to_string(&published).expect("serialize track event"),
        ))
        .await
        .expect("send track event");

    let catalog_event =
        tokio::time::timeout(Duration::from_secs(1), next_business_text(&mut socket))
            .await
            .expect("catalog event arrives")
            .expect("catalog event text frame");
    let catalog_event =
        serde_json::from_str::<moqcast_core::protocol::ServerSignalingMessage>(&catalog_event)
            .expect("parse catalog event");
    let moqcast_core::protocol::ServerSignalingEvent::TrackPublished(catalog_event) =
        catalog_event.event
    else {
        panic!("expected track.published event");
    };
    assert_eq!(catalog_event.revision, 1);
    assert_eq!(catalog_event.track, published_track);

    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let published = state
                .catalog
                .snapshot_with_revision(&room("live_123"))
                .map(|(_, tracks)| tracks)
                .is_some_and(|tracks| tracks.contains(&published_track));
            if published {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("published track enters room registry");

    socket.close(None).await.expect("close websocket");
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let session_removed = state
                .sessions
                .read()
                .expect("session registry lock")
                .get(&session.session_id)
                .is_none();
            let tracks_removed = state
                .catalog
                .snapshot_with_revision(&room("live_123"))
                .is_none_or(|(_, tracks)| tracks.is_empty());
            if session_removed && tracks_removed {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("websocket disconnect cleans up session and tracks");

    server.abort();
    let _ = server.await;
}

#[tokio::test]
async fn native_client_uses_the_server_signaling_contract() {
    let state = test_state();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind test signaling server");
    let address = listener.local_addr().expect("test server address");
    let server = tokio::spawn({
        let app = integration_router(state.clone());
        async move { axum::serve(listener, app).await }
    });
    let client = NativeClient::new(NativeClientConfig::new(
        format!("http://{address}/").parse().expect("signaling URL"),
    ));
    let request = valid_session_request();
    let session = client
        .create_session(SessionRequest {
            role: request.role,
            tenant_id: request.tenant_id,
            room_id: request.room_id.0,
            user_id: request.user_id.0,
            target_publisher_id: None,
            capabilities: request.capabilities,
        })
        .await
        .expect("native client creates session");
    let mut signaling = client
        .connect_signaling(&session)
        .await
        .expect("native client connects signaling");
    let snapshot = signaling
        .next_text()
        .await
        .expect("read snapshot")
        .expect("snapshot message");
    assert!(matches!(
        moqcast_client::parse_native_signaling_event(&snapshot).expect("parse snapshot"),
        Some(NativeSignalingEvent::RoomSnapshot {
            revision: 0,
            tracks
        }) if tracks.is_empty()
    ));

    let announced = NativeTrackCatalogEntry {
        namespace: session.namespace.clone(),
        track: "camera/main/video".to_string(),
        kind: "video".to_string(),
        codec: "vp8".to_string(),
        width: Some(1280),
        height: Some(720),
        fps: Some(30),
        bitrate_bps: Some(1_000_000),
    };
    signaling
        .announce_track(&announced, true)
        .await
        .expect("native client announces track");

    let published = tokio::time::timeout(Duration::from_secs(1), signaling.next_text())
        .await
        .expect("native catalog event arrives")
        .expect("read native catalog event")
        .expect("native catalog event message");
    assert!(matches!(
        moqcast_client::parse_native_signaling_event(&published).expect("parse catalog event"),
        Some(NativeSignalingEvent::TrackPublished { revision: 1, track })
            if track == announced
    ));

    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            if state
                .catalog
                .snapshot_with_revision(&room("live_123"))
                .is_some_and(|(revision, tracks)| revision == 1 && tracks.len() == 1)
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("native announcement enters catalog");

    assert!(!signaling.is_closed());
    let closed = signaling.signaling_closed();
    signaling.close().await.expect("close native signaling");
    tokio::time::timeout(Duration::from_secs(2), closed)
        .await
        .expect("I/O task publishes the completed close handshake");
    assert!(signaling.is_closed());
    server.abort();
    let _ = server.await;
}

/// P2 #1 fix: a live-but-expired session must be removable via
/// DELETE `/v1/session/{id}`. Pre-fix the registry's TTL-filtered
/// `get` returned `None`, the cleanup branch was skipped, and the
/// publisher's catalog survived the DELETE. With `get_raw` the
/// record is read regardless of TTL and the cleanup runs.
#[tokio::test]
async fn delete_session_clears_a_live_but_expired_session() {
    let state = test_state();
    let app = integration_router(state.clone());
    let create_response = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/session")
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&valid_session_request()).expect("serialize request"),
                ))
                .expect("build create-session request"),
        )
        .await
        .expect("create-session response");
    assert_eq!(create_response.status(), StatusCode::OK);
    let body = to_bytes(create_response.into_body(), usize::MAX)
        .await
        .expect("read create-session body");
    let session: CreateSessionResponse =
        serde_json::from_slice(&body).expect("deserialize create-session response");

    // Mutate the registry to force the live-but-expired state:
    // expires_at in the past, active_connection_id set (so the
    // janitor would also skip it).
    {
        let mut registry = state.sessions.write().expect("registry lock");
        let record = registry
            .sessions
            .get_mut(&session.session_id)
            .expect("inserted record present");
        record.expires_at = std::time::Instant::now() - Duration::from_secs(1);
        record.active_connection_id = Some(uuid::Uuid::new_v4());
    }

    // Pre-conditions: TTL-filtered `get` hides it, raw field
    // access still sees it. Catalog is empty (no tracks published).
    {
        let registry = state.sessions.read().expect("registry lock");
        assert!(registry.get(&session.session_id).is_none());
        assert!(registry.sessions.contains_key(&session.session_id));
    }

    let delete_response = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri(format!("/v1/session/{}", session.session_id))
                .header(AUTHORIZATION, format!("Bearer {}", session.token))
                .body(Body::empty())
                .expect("build delete-session request"),
        )
        .await
        .expect("delete-session response");
    assert_eq!(delete_response.status(), StatusCode::OK);

    // Post-conditions: registry is empty for this session.
    let registry = state.sessions.read().expect("registry lock");
    assert!(!registry.sessions.contains_key(&session.session_id));
}

/// P1 fix: the admin shared secret overrides an expired
/// publisher token, so a live-but-expired session is
/// cleanable by the control plane even though the janitor
/// (`drain_expired` + `drain_idle`) deliberately keeps live
/// connections and the publisher's own token has expired.
#[tokio::test]
async fn delete_session_admin_secret_clears_an_expired_live_session() {
    let state = integration_state_with_admin("admin-secret");
    let app = integration_router(state.clone());
    let create_response = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/session")
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&valid_session_request()).expect("serialize request"),
                ))
                .expect("build create-session request"),
        )
        .await
        .expect("create-session response");
    assert_eq!(create_response.status(), StatusCode::OK);
    let body = to_bytes(create_response.into_body(), usize::MAX)
        .await
        .expect("read create-session body");
    let session: CreateSessionResponse =
        serde_json::from_slice(&body).expect("deserialize create-session response");

    // Plant the live-but-expired state.
    {
        let mut registry = state.sessions.write().expect("registry lock");
        let record = registry
            .sessions
            .get_mut(&session.session_id)
            .expect("inserted record present");
        record.expires_at = std::time::Instant::now() - Duration::from_secs(1);
        record.active_connection_id = Some(uuid::Uuid::new_v4());
    }

    // Publisher-token path returns 401 (token not expired, but
    // it expires later than the registry's expires_at; the
    // HMAC verifier checks the claim's exp, which is set on
    // creation. Since the registry plant does not touch the
    // HMAC token itself, the publisher-token path is still
    // valid. Verify admin override succeeds and cleanup runs.
    let delete_response = app
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri(format!("/v1/session/{}", session.session_id))
                .header(AUTHORIZATION, "Bearer admin-secret")
                .body(Body::empty())
                .expect("build admin delete-session request"),
        )
        .await
        .expect("delete-session response");
    assert_eq!(delete_response.status(), StatusCode::OK);

    let registry = state.sessions.read().expect("registry lock");
    assert!(!registry.sessions.contains_key(&session.session_id));
}

#[tokio::test]
async fn concurrent_session_creations_cannot_overrun_user_quota() {
    let state = test_state();
    let app = integration_router(state.clone());
    let responses = futures_util::future::join_all((0..32).map(|_| {
        app.clone().oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/session")
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&valid_session_request()).unwrap(),
                ))
                .unwrap(),
        )
    }))
    .await;
    assert_eq!(
        responses
            .iter()
            .filter(|r| r.as_ref().unwrap().status() == StatusCode::OK)
            .count(),
        16
    );
    assert_eq!(
        responses
            .iter()
            .filter(|r| r.as_ref().unwrap().status() == StatusCode::TOO_MANY_REQUESTS)
            .count(),
        16
    );
    assert_eq!(state.sessions.read().unwrap().sessions.len(), 16);
}

#[tokio::test(start_paused = true)]
async fn stalled_http_body_times_out_without_creating_a_session() {
    let state = test_state();
    let body = Body::from_stream(futures_util::stream::pending::<
        Result<axum::body::Bytes, std::io::Error>,
    >());
    let response = integration_router(state.clone())
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/session")
                .header(CONTENT_TYPE, "application/json")
                .body(body)
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::REQUEST_TIMEOUT);
    assert_eq!(response.headers()["connection"], "close");
    assert!(state.sessions.read().unwrap().sessions.is_empty());
}

#[tokio::test]
async fn websocket_size_and_rate_limits_close_and_clean_up_the_session() {
    use futures_util::StreamExt;
    for (payload, repeats, policy_close) in [
        ("invalid json".to_string(), 200, true),
        ("x".repeat(64 * 1024), 8, true),
        ("x".repeat(64 * 1024 + 1), 1, false),
    ] {
        let state = test_state();
        let session_id = Uuid::new_v4();
        state.sessions.write().unwrap().sessions.insert(
            session_id,
            session_record(session_id, SessionRole::Publisher, "publisher-1"),
        );
        state
            .catalog
            .publish_track(&room("live_123"), session_id, track("publisher-1", "video"));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(moqcast_base::http_server::serve(
            listener,
            integration_router(state.clone()),
            2,
            Duration::from_secs(1),
            Duration::from_secs(30),
            async {
                let _ = stopped.await;
            },
        ));
        let (mut socket, _) = tokio_tungstenite::connect_async(format!(
            "ws://{addr}/v1/ws?session_id={session_id}&ticket=test-ticket"
        ))
        .await
        .unwrap();
        assert!(next_business_text(&mut socket).await.is_some());
        for _ in 0..repeats {
            if socket
                .send(TungsteniteMessage::Text(payload.clone()))
                .await
                .is_err()
            {
                break;
            }
        }
        let close = tokio::time::timeout(Duration::from_secs(2), async {
            while let Some(Ok(frame)) = socket.next().await {
                if let TungsteniteMessage::Close(close) = frame {
                    return close;
                }
            }
            None
        })
        .await
        .expect("limited connection closes promptly");
        if policy_close {
            assert_eq!(
                close.expect("rate limit close frame").code,
                tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode::Policy
            );
        }
        tokio::time::timeout(Duration::from_secs(2), async {
            while state
                .sessions
                .read()
                .unwrap()
                .sessions
                .contains_key(&session_id)
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(state.catalog.registry_snapshot().unwrap().track_count(), 0);
        drop(socket);
        stop.send(()).unwrap();
        server.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn oversized_session_request_is_rejected_before_session_creation() {
    let state = test_state();
    let mut request = serde_json::to_value(valid_session_request()).unwrap();
    request["padding"] = serde_json::json!("x".repeat(64 * 1024));
    let response = integration_router(state.clone())
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/session")
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from(serde_json::to_vec(&request).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert!(state.sessions.read().unwrap().sessions.is_empty());
}
