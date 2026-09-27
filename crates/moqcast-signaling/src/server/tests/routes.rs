use super::*;
use moqcast_client::{
    NativeClient, NativeClientConfig, NativeSignalingEvent, SessionRequest,
    TrackCatalogEntry as NativeTrackCatalogEntry,
};

#[tokio::test]
async fn http_routes_create_and_delete_a_session() {
    let state = integration_state();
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
        .lock()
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
        .lock()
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
    let state = integration_state();
    let sessions = Arc::clone(&state.sessions);
    let _ = std::thread::spawn(move || {
        let _guard = sessions.lock().expect("lock session registry");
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
    let state = integration_state();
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

    let snapshot = tokio::time::timeout(Duration::from_secs(1), socket.next())
        .await
        .expect("room snapshot arrives")
        .expect("websocket remains open")
        .expect("valid websocket message");
    let TungsteniteMessage::Text(snapshot) = snapshot else {
        panic!("expected initial room snapshot");
    };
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

    let catalog_event = tokio::time::timeout(Duration::from_secs(1), socket.next())
        .await
        .expect("catalog event arrives")
        .expect("websocket remains open")
        .expect("valid websocket message");
    let TungsteniteMessage::Text(catalog_event) = catalog_event else {
        panic!("expected track.published event");
    };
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
                .lock()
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
    let state = integration_state();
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

    signaling.close().await.expect("close native signaling");
    server.abort();
    let _ = server.await;
}
