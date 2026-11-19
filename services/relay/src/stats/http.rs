//! Relay stats HTTP routing, authentication, and server startup.

use axum::{
    extract::{Request, State},
    http::{HeaderMap, HeaderValue, Method, StatusCode},
    middleware::{self, Next},
    response::Response,
    routing::get,
    Json, Router,
};
use moqcast_core::protocol::RelayStatsResponse;
use moqcast_relay::StandardRelayState;
use std::{net::SocketAddr, sync::Arc};
use tokio::net::TcpListener;
use tower_http::cors::CorsLayer;
use tracing::error;

#[derive(Clone)]
struct StatsServerState {
    relay: Arc<StandardRelayState>,
    access_token: Option<Arc<str>>,
}

pub(crate) async fn start_stats_server(
    addr: SocketAddr,
    web_origin: String,
    access_token: Option<String>,
    state: Arc<StandardRelayState>,
    peers: Arc<crate::peer::PeerManager>,
) -> anyhow::Result<tokio::task::JoinHandle<()>> {
    let cors = match web_origin.parse::<HeaderValue>() {
        Ok(origin) => Some(
            CorsLayer::new()
                .allow_origin(origin)
                .allow_methods([Method::GET, Method::PUT, Method::DELETE, Method::OPTIONS])
                .allow_headers(tower_http::cors::Any),
        ),
        Err(error) => {
            error!(%error, %web_origin, "invalid stats CORS origin");
            None
        }
    };
    let app = Router::new()
        .route("/healthz", get(healthz_handler))
        .route("/stats", get(stats_handler))
        .with_state(StatsServerState {
            relay: state,
            access_token: access_token.clone().map(Arc::from),
        })
        .merge(forwarding_router(peers, access_token));
    let app = if let Some(cors) = cors {
        app.layer(cors)
    } else {
        app
    };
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

fn forwarding_router(peers: Arc<crate::peer::PeerManager>, token: Option<String>) -> Router {
    crate::peer::router(peers).route_layer(middleware::from_fn_with_state(
        token
            .filter(|token| !token.trim().is_empty())
            .map(Arc::<str>::from),
        authorize_forwarding,
    ))
}

async fn authorize_forwarding(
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
        let state = Arc::new(StandardRelayState::default());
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
        assert!(encoded.get("track_stats").unwrap().is_array());
    }

    #[tokio::test]
    async fn stats_endpoint_requires_configured_access_token() {
        let server = StatsServerState {
            relay: Arc::new(StandardRelayState::default()),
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
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    #[tokio::test]
    async fn forwarding_management_requires_a_configured_matching_token() {
        for configured in [None, Some("management-secret".to_string())] {
            let peers = Arc::new(crate::peer::PeerManager::new(
                "127.0.0.1:1".parse().unwrap(),
                None,
            ));
            let app = forwarding_router(peers.clone(), configured.clone());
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
}
