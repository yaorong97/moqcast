//! Relay stats HTTP routing, authentication, and server startup.

use axum::{
    extract::State,
    http::{HeaderMap, HeaderValue, Method, StatusCode},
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
            access_token: access_token.map(Arc::from),
        })
        .merge(crate::peer::router(peers));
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
    Ok(Json(super::snapshot(&server.relay).await))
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
