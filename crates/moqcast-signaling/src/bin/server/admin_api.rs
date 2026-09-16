use super::AppState;
use axum::{extract::State, http::HeaderMap, http::StatusCode, Json};
use serde::Serialize;

#[derive(Clone)]
pub(super) struct AdminConfig {
    pub(super) secret: String,
    pub(super) relay_stats_url: String,
    pub(super) client: reqwest::Client,
}

#[derive(Serialize)]
pub(super) struct AdminOverview {
    pub(super) relay_available: bool,
    pub(super) active_publishers: u64,
    pub(super) active_subscribers: u64,
    pub(super) ingested_objects: u64,
    pub(super) ingested_bytes: u64,
    pub(super) fanout_objects: u64,
    pub(super) fanout_bytes: u64,
    pub(super) slow_subscribers: u64,
    pub(super) slow_subscriber_disconnects: u64,
    pub(super) transport_normal: usize,
    pub(super) transport_guarded: usize,
    pub(super) transport_congested: usize,
    pub(super) transport_severe: usize,
    pub(super) rooms: Vec<AdminRoomOverview>,
}

#[derive(Serialize)]
pub(super) struct AdminRoomOverview {
    pub(super) tenant_id: String,
    pub(super) room_id: String,
    pub(super) streams: Vec<AdminStreamOverview>,
}

#[derive(Serialize)]
pub(super) struct AdminStreamOverview {
    pub(super) publisher_id: String,
    pub(super) track: String,
    pub(super) kind: String,
    pub(super) codec: String,
    pub(super) viewers: usize,
    pub(super) queued_objects: usize,
    pub(super) queued_bytes: usize,
    pub(super) slow_viewers: usize,
    pub(super) ingested_objects: u64,
    pub(super) ingested_bytes: u64,
    pub(super) fanout_objects: u64,
    pub(super) fanout_bytes: u64,
    pub(super) slow_subscribers: u64,
    pub(super) ingested_datagram_objects: u64,
    pub(super) ingested_datagram_bytes: u64,
    pub(super) fanout_datagram_objects: u64,
    pub(super) fanout_datagram_send_failures: u64,
    pub(super) fanout_stream_objects: u64,
    pub(super) transport_state: &'static str,
}

pub(super) async fn admin_overview(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<AdminOverview>, StatusCode> {
    super::handle_admin_overview(state, headers).await
}
