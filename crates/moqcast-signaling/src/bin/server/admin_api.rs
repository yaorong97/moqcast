use super::{
    auth::bearer_token,
    relay_stats_client::{
        ratio, RelayStatsSnapshot, RelayTrackStatsSnapshot, RELAY_DATAGRAM_FAILURE_CONGESTED_RATIO,
        RELAY_DATAGRAM_FAILURE_SEVERE_RATIO, RELAY_STREAM_FALLBACK_CONGESTED_RATIO,
        RELAY_STREAM_FALLBACK_MIN_DATAGRAM_INGEST,
    },
    room_registry::RoomRegistry,
    state::AppState,
    ws_events::TrackCatalogEntry,
};
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    Json,
};
use serde::Serialize;
use tracing::warn;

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
    let admin = state.admin.as_ref().ok_or(StatusCode::NOT_FOUND)?;
    if bearer_token(&headers) != Some(admin.secret.as_str()) {
        return Err(StatusCode::UNAUTHORIZED);
    }
    let relay = match admin.client.get(&admin.relay_stats_url).send().await {
        Ok(response) if response.status().is_success() => response.json().await.ok(),
        Ok(response) => {
            warn!(status = %response.status(), "relay stats request failed");
            None
        }
        Err(error) => {
            warn!(%error, "relay stats request unavailable");
            None
        }
    };
    let rooms = state
        .rooms
        .lock()
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    Ok(Json(build_admin_overview(&rooms, relay.as_ref())))
}

pub(super) fn build_admin_overview(
    rooms: &RoomRegistry,
    relay: Option<&RelayStatsSnapshot>,
) -> AdminOverview {
    let mut room_entries = rooms
        .rooms
        .iter()
        .map(|(room, state)| {
            let mut streams = state
                .tracks
                .values()
                .map(|track| admin_stream_overview(track, relay))
                .collect::<Vec<_>>();
            streams.sort_by(|left, right| {
                (&left.publisher_id, &left.track).cmp(&(&right.publisher_id, &right.track))
            });
            AdminRoomOverview {
                tenant_id: room.tenant_id.clone(),
                room_id: room.room_id.clone(),
                streams,
            }
        })
        .collect::<Vec<_>>();
    room_entries.sort_by(|left, right| {
        (&left.tenant_id, &left.room_id).cmp(&(&right.tenant_id, &right.room_id))
    });
    let relay_available = relay.is_some();
    let relay = relay.cloned().unwrap_or_else(|| RelayStatsSnapshot {
        schema_version: moqcast_core::PROTOCOL_SCHEMA_VERSION,
        publisher_connections: 0,
        subscriber_connections: 0,
        active_publishers: 0,
        active_subscribers: 0,
        ingested_objects: 0,
        ingested_bytes: 0,
        fanout_objects: 0,
        fanout_bytes: 0,
        slow_subscribers: 0,
        slow_subscriber_disconnects: 0,
        replay_objects: 0,
        replay_bytes: 0,
        dropped_subscribers: 0,
        queued_fanout_objects: 0,
        subscriber_queue_dropped_delta: 0,
        subscriber_queue_dropped_non_delta: 0,
        ingested_datagram_objects: 0,
        ingested_datagram_bytes: 0,
        fanout_datagram_objects: 0,
        fanout_datagram_send_failures: 0,
        fanout_stream_objects: 0,
        replay_groups: Vec::new(),
        track_stats: Vec::new(),
        subscriber_stats: Vec::new(),
    });
    let mut transport_normal = 0_usize;
    let mut transport_guarded = 0_usize;
    let mut transport_congested = 0_usize;
    let mut transport_severe = 0_usize;
    for room in &room_entries {
        for stream in &room.streams {
            match stream.transport_state {
                "guarded" => transport_guarded += 1,
                "congested" => transport_congested += 1,
                "severe" => transport_severe += 1,
                _ => transport_normal += 1,
            }
        }
    }
    AdminOverview {
        relay_available,
        active_publishers: relay.active_publishers,
        active_subscribers: relay.active_subscribers,
        ingested_objects: relay.ingested_objects,
        ingested_bytes: relay.ingested_bytes,
        fanout_objects: relay.fanout_objects,
        fanout_bytes: relay.fanout_bytes,
        slow_subscribers: relay.slow_subscribers,
        slow_subscriber_disconnects: relay.slow_subscriber_disconnects,
        transport_normal,
        transport_guarded,
        transport_congested,
        transport_severe,
        rooms: room_entries,
    }
}

fn admin_stream_overview(
    track: &TrackCatalogEntry,
    relay: Option<&RelayStatsSnapshot>,
) -> AdminStreamOverview {
    let namespace = format!(
        "tenant/{}/room/{}/publisher/{}",
        track.namespace.tenant_id, track.namespace.room_id, track.namespace.publisher_id
    );
    let subscribers = relay
        .map(|relay| {
            relay
                .subscriber_stats
                .iter()
                .filter(|subscriber| {
                    subscriber.namespace == namespace
                        && (subscriber.track == track.track || subscriber.track == "*")
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let relay_track = relay.and_then(|relay| {
        relay
            .track_stats
            .iter()
            .find(|candidate| candidate.track == track.track && candidate.namespace == namespace)
    });
    let transport_state = relay_track.map_or("normal", |stats| relay_transport_state(stats));
    AdminStreamOverview {
        publisher_id: track.namespace.publisher_id.clone(),
        track: track.track.clone(),
        kind: track.kind.clone(),
        codec: track.codec.clone(),
        viewers: subscribers.len(),
        queued_objects: subscribers
            .iter()
            .map(|subscriber| subscriber.queued_objects)
            .map(|value| value as usize)
            .sum(),
        queued_bytes: subscribers
            .iter()
            .map(|subscriber| subscriber.queued_bytes)
            .map(|value| value as usize)
            .sum(),
        slow_viewers: subscribers
            .iter()
            .filter(|subscriber| subscriber.slow_strikes > 0)
            .count(),
        ingested_objects: relay_track.map_or(0, |stats| stats.ingested_objects),
        ingested_bytes: relay_track.map_or(0, |stats| stats.ingested_bytes),
        fanout_objects: relay_track.map_or(0, |stats| stats.fanout_objects),
        fanout_bytes: relay_track.map_or(0, |stats| stats.fanout_bytes),
        slow_subscribers: relay_track.map_or(0, |stats| stats.slow_subscribers),
        ingested_datagram_objects: relay_track.map_or(0, |stats| stats.ingested_datagram_objects),
        ingested_datagram_bytes: relay_track.map_or(0, |stats| stats.ingested_datagram_bytes),
        fanout_datagram_objects: relay_track.map_or(0, |stats| stats.fanout_datagram_objects),
        fanout_datagram_send_failures: relay_track
            .map_or(0, |stats| stats.fanout_datagram_send_failures),
        fanout_stream_objects: relay_track.map_or(0, |stats| stats.fanout_stream_objects),
        transport_state,
    }
}

fn relay_transport_state(track: &RelayTrackStatsSnapshot) -> &'static str {
    let datagram_attempts = track.fanout_datagram_objects + track.fanout_datagram_send_failures;
    let datagram_failure_ratio = ratio(
        track.fanout_datagram_send_failures,
        datagram_attempts.max(1),
    );
    let fanout_delivery = track.fanout_datagram_objects + track.fanout_stream_objects;
    let stream_fallback_ratio = ratio(track.fanout_stream_objects, fanout_delivery.max(1));
    if track.slow_subscribers >= 8 || datagram_failure_ratio >= RELAY_DATAGRAM_FAILURE_SEVERE_RATIO
    {
        return "severe";
    }
    if track.slow_subscribers > 0
        || datagram_failure_ratio >= RELAY_DATAGRAM_FAILURE_CONGESTED_RATIO
        || stream_fallback_ratio >= RELAY_STREAM_FALLBACK_CONGESTED_RATIO
    {
        return "congested";
    }
    if datagram_attempts >= RELAY_STREAM_FALLBACK_MIN_DATAGRAM_INGEST {
        return "guarded";
    }
    "normal"
}
