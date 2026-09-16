use super::RelayState;
use axum::{
    extract::State,
    http::{HeaderValue, Method},
    routing::get,
    Json, Router,
};
use std::{collections::HashMap, net::SocketAddr, sync::Arc};
use tokio::net::TcpListener;
use tower_http::cors::CorsLayer;
use tracing::error;

#[derive(Default, Clone, serde::Serialize)]
pub(super) struct RelayStats {
    pub(super) publisher_connections: u64,
    pub(super) subscriber_connections: u64,
    pub(super) active_publishers: u64,
    pub(super) active_subscribers: u64,
    pub(super) ingested_objects: u64,
    pub(super) ingested_bytes: u64,
    pub(super) fanout_objects: u64,
    pub(super) fanout_bytes: u64,
    pub(super) replay_objects: u64,
    pub(super) replay_bytes: u64,
    pub(super) dropped_subscribers: u64,
    pub(super) queued_fanout_objects: u64,
    pub(super) subscriber_queue_dropped_delta: u64,
    pub(super) subscriber_queue_dropped_non_delta: u64,
    pub(super) slow_subscribers: u64,
    pub(super) slow_subscriber_disconnects: u64,
    pub(super) ingested_datagram_objects: u64,
    pub(super) ingested_datagram_bytes: u64,
    pub(super) fanout_datagram_objects: u64,
    pub(super) fanout_datagram_send_failures: u64,
    pub(super) fanout_stream_objects: u64,
    pub(super) tracks: HashMap<String, RelayTrackStats>,
}

#[derive(Default, Clone, serde::Serialize)]
pub(super) struct RelayTrackStats {
    pub(super) namespace: String,
    pub(super) track: String,
    pub(super) ingested_objects: u64,
    pub(super) ingested_bytes: u64,
    pub(super) fanout_objects: u64,
    pub(super) fanout_bytes: u64,
    pub(super) queued_fanout_objects: u64,
    pub(super) subscriber_queue_dropped_delta: u64,
    pub(super) subscriber_queue_dropped_non_delta: u64,
    pub(super) slow_subscribers: u64,
    pub(super) ingested_datagram_objects: u64,
    pub(super) ingested_datagram_bytes: u64,
    pub(super) fanout_datagram_objects: u64,
    pub(super) fanout_datagram_send_failures: u64,
    pub(super) fanout_stream_objects: u64,
}

#[derive(serde::Serialize)]
pub(super) struct RelayStatsResponse {
    publisher_connections: u64,
    subscriber_connections: u64,
    active_publishers: u64,
    active_subscribers: u64,
    ingested_objects: u64,
    ingested_bytes: u64,
    fanout_objects: u64,
    fanout_bytes: u64,
    replay_objects: u64,
    replay_bytes: u64,
    dropped_subscribers: u64,
    queued_fanout_objects: u64,
    subscriber_queue_dropped_delta: u64,
    subscriber_queue_dropped_non_delta: u64,
    slow_subscribers: u64,
    slow_subscriber_disconnects: u64,
    ingested_datagram_objects: u64,
    ingested_datagram_bytes: u64,
    fanout_datagram_objects: u64,
    fanout_datagram_send_failures: u64,
    fanout_stream_objects: u64,
    replay_groups: Vec<moqcast_relay::ReplayGroupStats>,
    track_stats: Vec<RelayTrackStats>,
    subscriber_stats: Vec<SubscriberStatsResponse>,
}

#[derive(serde::Serialize)]
struct SubscriberStatsResponse {
    subscriber_id: u64,
    namespace: String,
    track: String,
    connected_seconds: u64,
    queued_objects: usize,
    queued_bytes: usize,
    slow_strikes: u32,
    total_queued_objects: u64,
    dropped_delta: u64,
    dropped_non_delta: u64,
    slow_events: u64,
    closed: bool,
}

impl RelayStats {
    fn to_response(
        self,
        replay_groups: Vec<moqcast_relay::ReplayGroupStats>,
        subscriber_stats: Vec<SubscriberStatsResponse>,
    ) -> RelayStatsResponse {
        let mut track_stats = self.tracks.values().cloned().collect::<Vec<_>>();
        track_stats.sort_by(|left, right| {
            (&left.namespace, &left.track).cmp(&(&right.namespace, &right.track))
        });
        RelayStatsResponse {
            publisher_connections: self.publisher_connections,
            subscriber_connections: self.subscriber_connections,
            active_publishers: self.active_publishers,
            active_subscribers: self.active_subscribers,
            ingested_objects: self.ingested_objects,
            ingested_bytes: self.ingested_bytes,
            fanout_objects: self.fanout_objects,
            fanout_bytes: self.fanout_bytes,
            replay_objects: self.replay_objects,
            replay_bytes: self.replay_bytes,
            dropped_subscribers: self.dropped_subscribers,
            queued_fanout_objects: self.queued_fanout_objects,
            subscriber_queue_dropped_delta: self.subscriber_queue_dropped_delta,
            subscriber_queue_dropped_non_delta: self.subscriber_queue_dropped_non_delta,
            slow_subscribers: self.slow_subscribers,
            slow_subscriber_disconnects: self.slow_subscriber_disconnects,
            ingested_datagram_objects: self.ingested_datagram_objects,
            ingested_datagram_bytes: self.ingested_datagram_bytes,
            fanout_datagram_objects: self.fanout_datagram_objects,
            fanout_datagram_send_failures: self.fanout_datagram_send_failures,
            fanout_stream_objects: self.fanout_stream_objects,
            replay_groups,
            track_stats,
            subscriber_stats,
        }
    }
}

pub(super) async fn run_stats_server(addr: SocketAddr, web_origin: String, state: Arc<RelayState>) {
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
        .with_state(state);
    let app = if let Some(cors) = cors {
        app.layer(cors)
    } else {
        app
    };
    match TcpListener::bind(addr).await {
        Ok(listener) => {
            if let Err(error) = axum::serve(listener, app).await {
                error!(%error, "relay stats server failed");
            }
        }
        Err(error) => error!(%error, %addr, "failed to bind relay stats server"),
    }
}

async fn healthz_handler() -> &'static str {
    "ok"
}

pub(super) async fn stats_handler(
    State(state): State<Arc<RelayState>>,
) -> Json<RelayStatsResponse> {
    let stats = state.stats.lock().await.clone();
    let replay_groups = state.catalog.lock().await.replay_group_stats();
    let subscribers = state.subscribers.lock().await.clone();
    let mut subscriber_stats = Vec::with_capacity(subscribers.len());
    for (subscriber_id, subscriber) in subscribers {
        let snapshot = subscriber.queue.snapshot().await;
        subscriber_stats.push(SubscriberStatsResponse {
            subscriber_id,
            namespace: subscriber.namespace.as_moq_path(),
            track: subscriber.track.0.clone(),
            connected_seconds: subscriber.connected_at.elapsed().as_secs(),
            queued_objects: snapshot.queued_objects,
            queued_bytes: snapshot.queued_bytes,
            slow_strikes: snapshot.slow_strikes,
            total_queued_objects: snapshot.total_queued_objects,
            dropped_delta: snapshot.dropped_delta,
            dropped_non_delta: snapshot.dropped_non_delta,
            slow_events: snapshot.slow_events,
            closed: snapshot.closed,
        });
    }
    subscriber_stats.sort_by_key(|subscriber| subscriber.subscriber_id);
    Json(stats.to_response(replay_groups, subscriber_stats))
}
