//! Relay stats and management HTTP routes.

use axum::{
    extract::{Request, State},
    http::{header::CACHE_CONTROL, HeaderMap, StatusCode},
    middleware::{self, Next},
    response::Response,
    routing::get,
    Json, Router,
};
use moqcast_core::protocol::RelayStatsResponse;
use moqcast_relay::MoqtRelayState;
use std::{net::SocketAddr, sync::Arc};
use tokio::net::TcpListener;
use tracing::error;

#[derive(Clone)]
struct StatsServerState {
    relay: Arc<MoqtRelayState>,
    access_token: Option<Arc<str>>,
}

pub(crate) async fn start_stats_server(
    addr: SocketAddr,
    access_token: Option<String>,
    state: Arc<MoqtRelayState>,
    peers: Arc<crate::peer::PeerManager>,
    certificate_hash: [u8; 32],
) -> anyhow::Result<tokio::task::JoinHandle<()>> {
    let app = Router::new()
        .route("/healthz", get(healthz_handler))
        .route("/stats", get(stats_handler))
        .with_state(StatsServerState {
            relay: state,
            access_token: access_token.clone().map(Arc::from),
        })
        .merge(management_router(peers, access_token, certificate_hash));
    let listener = TcpListener::bind(addr).await?;
    Ok(tokio::spawn(async move {
        if let Err(error) = moqcast_base::http_server::serve(
            listener,
            app,
            128,
            std::time::Duration::from_secs(10),
            std::time::Duration::from_secs(30),
            std::future::pending(),
        )
        .await
        {
            error!(%error, "relay stats server failed");
        }
    }))
}

fn management_router(
    peers: Arc<crate::peer::PeerManager>,
    token: Option<String>,
    certificate_hash: [u8; 32],
) -> Router {
    super::forwarding_router(peers)
        .route(
            "/v1/media/certificate-hash",
            get(move || async move { ([(CACHE_CONTROL, "no-store")], Json(certificate_hash)) }),
        )
        .route_layer(middleware::from_fn_with_state(
            token
                .filter(|token| !token.trim().is_empty())
                .map(Arc::<str>::from),
            authorize_management,
        ))
}

async fn authorize_management(
    State(expected): State<Option<Arc<str>>>,
    request: Request,
    next: Next,
) -> Result<Response, StatusCode> {
    let expected = expected.ok_or(StatusCode::NOT_FOUND)?;
    let provided = request
        .headers()
        .get("x-moqcast-stats-token")
        .and_then(|v| v.to_str().ok());
    if provided != Some(expected.as_ref()) {
        return Err(StatusCode::UNAUTHORIZED);
    }
    Ok(next.run(request).await)
}

async fn healthz_handler() -> &'static str {
    "ok"
}

async fn stats_handler(
    State(server): State<StatsServerState>,
    headers: HeaderMap,
) -> Result<Json<RelayStatsResponse>, StatusCode> {
    if let Some(expected) = &server.access_token {
        let provided = headers
            .get("x-moqcast-stats-token")
            .and_then(|value| value.to_str().ok());
        if provided != Some(expected.as_ref()) {
            return Err(StatusCode::UNAUTHORIZED);
        }
    }
    server.relay.snapshot().map(Json).map_err(|error| {
        error!(%error, "relay stats unavailable");
        StatusCode::SERVICE_UNAVAILABLE
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{extract::State, http::HeaderMap, Json};
    use std::sync::Arc;

    #[tokio::test]
    async fn stats_endpoint_keeps_its_flat_wire_contract() {
        let state = Arc::new(MoqtRelayState::default());
        let Json(response) = stats_handler(
            State(StatsServerState {
                relay: state,
                access_token: None,
            }),
            HeaderMap::new(),
        )
        .await
        .unwrap();
        let encoded = serde_json::to_value(response).unwrap();
        assert_eq!(encoded["schema_version"], 1);
        assert_eq!(encoded["active_publishers"], 0);
        assert_eq!(encoded["total_enqueued_fanout_objects"], 0);
        assert!(encoded.get("track_stats").unwrap().is_array());
    }

    #[tokio::test]
    async fn stats_endpoint_requires_configured_access_token() {
        let server = StatsServerState {
            relay: Arc::new(MoqtRelayState::default()),
            access_token: Some(Arc::from("relay-secret")),
        };

        let denied = stats_handler(State(server.clone()), HeaderMap::new())
            .await
            .expect_err("missing token must be rejected");
        assert_eq!(denied, StatusCode::UNAUTHORIZED);

        let mut headers = HeaderMap::new();
        headers.insert("x-moqcast-stats-token", "relay-secret".parse().unwrap());
        assert!(stats_handler(State(server), headers).await.is_ok());
    }
}

#[cfg(test)]
mod management_tests {
    use super::*;
    use axum::{
        body::{to_bytes, Body},
        http::Request,
    };
    use tower::ServiceExt;

    #[tokio::test]
    async fn forwarding_management_requires_a_configured_matching_token() {
        for configured in [None, Some("management-secret".to_string())] {
            let peers = Arc::new(crate::peer::PeerManager::new(
                "127.0.0.1:1".parse().unwrap(),
                None,
            ));
            let app = management_router(peers, configured.clone(), [0; 32]);
            let rule = r#"{"direction":"push","endpoint":"https://127.0.0.1:2/moq","namespace":{"tenant_id":"test","room_id":"room","publisher_id":"publisher"},"track":"video"}"#;
            for method in ["GET", "PUT", "DELETE"] {
                for supplied in [None, Some("wrong"), Some("management-secret")] {
                    let mut request = Request::builder()
                        .method(method)
                        .uri("/v1/forwarding/rule")
                        .header("content-type", "application/json");
                    if let Some(token) = supplied {
                        request = request.header("x-moqcast-stats-token", token);
                    }
                    let response = app
                        .clone()
                        .oneshot(request.body(Body::from(rule)).unwrap())
                        .await
                        .unwrap();
                    if configured.is_none() {
                        assert_eq!(response.status(), StatusCode::NOT_FOUND);
                    } else if supplied != Some("management-secret") {
                        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
                    } else {
                        let expected = match method {
                            "GET" => StatusCode::NOT_FOUND,
                            "PUT" => StatusCode::CREATED,
                            "DELETE" => StatusCode::NO_CONTENT,
                            _ => unreachable!(),
                        };
                        assert_eq!(response.status(), expected);
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn certificate_hash_endpoint_returns_the_active_digest_to_authorized_callers() {
        let hash = std::array::from_fn::<_, 32, _>(|index| index as u8);
        let peers = Arc::new(crate::peer::PeerManager::new(
            "127.0.0.1:1".parse().unwrap(),
            None,
        ));
        let app = management_router(peers, Some("management-secret".into()), hash);
        for token in ["wrong", "management-secret"] {
            let response = app
                .clone()
                .oneshot(
                    Request::get("/v1/media/certificate-hash")
                        .header("x-moqcast-stats-token", token)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            if token == "management-secret" {
                assert_eq!(response.status(), StatusCode::OK);
                assert_eq!(response.headers()[CACHE_CONTROL], "no-store");
                let body = to_bytes(response.into_body(), 1024).await.unwrap();
                assert_eq!(serde_json::from_slice::<[u8; 32]>(&body).unwrap(), hash);
            } else {
                assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
            }
        }
    }
}
