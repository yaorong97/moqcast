//! Relay stats HTTP routing, authentication, and server startup.

use crate::state::RelayState;
use axum::{
    extract::State,
    http::{HeaderMap, HeaderValue, Method, StatusCode},
    routing::get,
    Json, Router,
};
use moqcast_core::protocol::RelayStatsResponse;
use std::{net::SocketAddr, sync::Arc};
use tokio::net::TcpListener;
use tower_http::cors::CorsLayer;
use tracing::error;

#[derive(Clone)]
struct StatsServerState {
    relay: Arc<RelayState>,
    access_token: Option<Arc<str>>,
}

pub(crate) async fn start_stats_server(
    addr: SocketAddr,
    web_origin: String,
    access_token: Option<String>,
    state: Arc<RelayState>,
) -> anyhow::Result<tokio::task::JoinHandle<()>> {
    let cors = match web_origin.parse::<HeaderValue>() {
        Ok(origin) => Some(
            CorsLayer::new()
                .allow_origin(origin)
                .allow_methods([Method::GET])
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
        });
    let app = if let Some(cors) = cors {
        app.layer(cors)
    } else {
        app
    };
    let listener = TcpListener::bind(addr).await?;
    Ok(tokio::spawn(async move {
        if let Err(error) = axum::serve(listener, app).await {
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
    use super::super::RelayTrackStats;
    use super::*;
    use crate::state::RelayState;
    use axum::{extract::State, http::HeaderMap, Json};
    use std::sync::Arc;

    #[tokio::test]
    async fn stats_endpoint_keeps_its_flat_wire_contract() {
        let state = Arc::new(RelayState::default());
        {
            let mut stats = state.stats.lock().await;
            stats.publisher_connections = 1;
            stats.subscriber_connections = 2;
            stats.active_publishers = 3;
            stats.active_subscribers = 4;
            stats.ingested_objects = 5;
            stats.ingested_bytes = 6;
            stats.fanout_objects = 7;
            stats.fanout_bytes = 8;
            stats.replay_objects = 9;
            stats.replay_bytes = 10;
            stats.dropped_subscribers = 11;
            stats.queued_fanout_objects = 12;
            stats.subscriber_queue_dropped_delta = 13;
            stats.subscriber_queue_dropped_non_delta = 14;
            stats.slow_subscribers = 15;
            stats.slow_subscriber_disconnects = 16;
            stats.ingested_datagram_objects = 17;
            stats.ingested_datagram_bytes = 18;
            stats.fanout_datagram_objects = 19;
            stats.fanout_datagram_send_failures = 20;
            stats.fanout_stream_objects = 21;
            stats.tracks.insert(
                "tenant/demo/room/live_123/publisher/web_pub/track/camera/main/video".to_string(),
                RelayTrackStats {
                    namespace: "tenant/demo/room/live_123/publisher/web_pub".to_string(),
                    track: "camera/main/video".to_string(),
                    ingested_objects: 22,
                    ingested_bytes: 23,
                    fanout_objects: 24,
                    fanout_bytes: 25,
                    queued_fanout_objects: 26,
                    subscriber_queue_dropped_delta: 27,
                    subscriber_queue_dropped_non_delta: 28,
                    slow_subscribers: 29,
                    ingested_datagram_objects: 30,
                    ingested_datagram_bytes: 31,
                    fanout_datagram_objects: 32,
                    fanout_datagram_send_failures: 33,
                    fanout_stream_objects: 34,
                },
            );
        }

        let Json(response) = stats_handler(
            State(StatsServerState {
                relay: state,
                access_token: None,
            }),
            HeaderMap::new(),
        )
        .await
        .expect("stats handler should allow an unprotected local request");
        let encoded = serde_json::to_value(response).expect("serialize relay stats response");

        assert_eq!(
            encoded,
            serde_json::json!({
                "schema_version": 1,
                "publisher_connections": 1,
                "subscriber_connections": 2,
                "active_publishers": 3,
                "active_subscribers": 4,
                "ingested_objects": 5,
                "ingested_bytes": 6,
                "fanout_objects": 7,
                "fanout_bytes": 8,
                "replay_objects": 9,
                "replay_bytes": 10,
                "dropped_subscribers": 11,
                "queued_fanout_objects": 12,
                "subscriber_queue_dropped_delta": 13,
                "subscriber_queue_dropped_non_delta": 14,
                "slow_subscribers": 15,
                "slow_subscriber_disconnects": 16,
                "ingested_datagram_objects": 17,
                "ingested_datagram_bytes": 18,
                "fanout_datagram_objects": 19,
                "fanout_datagram_send_failures": 20,
                "fanout_stream_objects": 21,
                "replay_groups": [],
                "track_stats": [{
                    "namespace": "tenant/demo/room/live_123/publisher/web_pub",
                    "track": "camera/main/video",
                    "ingested_objects": 22,
                    "ingested_bytes": 23,
                    "fanout_objects": 24,
                    "fanout_bytes": 25,
                    "queued_fanout_objects": 26,
                    "subscriber_queue_dropped_delta": 27,
                    "subscriber_queue_dropped_non_delta": 28,
                    "slow_subscribers": 29,
                    "ingested_datagram_objects": 30,
                    "ingested_datagram_bytes": 31,
                    "fanout_datagram_objects": 32,
                    "fanout_datagram_send_failures": 33,
                    "fanout_stream_objects": 34,
                }],
                "subscriber_stats": [],
            })
        );
    }

    #[tokio::test]
    async fn stats_endpoint_requires_configured_access_token() {
        let server = StatsServerState {
            relay: Arc::new(RelayState::default()),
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
