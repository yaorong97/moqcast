use crate::{
    adaptation::relay_pressure_policy::relay_transport_state,
    admin::relay_stats_service::{
        RelayPressureSnapshot, RelayStatsSnapshot, RelaySubscriberStatsSnapshot,
        RelayTrackStatsSnapshot,
    },
    catalog::room_registry::RoomRegistry,
    session::auth::bearer_token,
    signaling::ws_protocol::TrackCatalogEntry,
    state::AppState,
};
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    Json,
};
use serde::Serialize;
use std::collections::HashMap;

#[derive(Clone)]
pub(crate) struct AdminConfig {
    pub(crate) secret: String,
}

#[derive(Serialize)]
pub(crate) struct AdminOverview {
    pub(crate) relay_available: bool,
    pub(crate) active_publishers: u64,
    pub(crate) active_subscribers: u64,
    pub(crate) ingested_objects: u64,
    pub(crate) ingested_bytes: u64,
    pub(crate) fanout_objects: u64,
    pub(crate) fanout_bytes: u64,
    pub(crate) slow_subscribers: u64,
    pub(crate) slow_subscriber_disconnects: u64,
    pub(crate) transport_normal: usize,
    pub(crate) transport_guarded: usize,
    pub(crate) transport_congested: usize,
    pub(crate) transport_severe: usize,
    pub(crate) rooms: Vec<AdminRoomOverview>,
}

#[derive(Serialize)]
pub(crate) struct AdminRoomOverview {
    pub(crate) tenant_id: String,
    pub(crate) room_id: String,
    pub(crate) streams: Vec<AdminStreamOverview>,
}

#[derive(Serialize)]
pub(crate) struct AdminStreamOverview {
    pub(crate) publisher_id: String,
    pub(crate) track: String,
    pub(crate) kind: String,
    pub(crate) codec: String,
    pub(crate) viewers: usize,
    pub(crate) queued_objects: usize,
    pub(crate) queued_bytes: usize,
    pub(crate) slow_viewers: usize,
    pub(crate) ingested_objects: u64,
    pub(crate) ingested_bytes: u64,
    pub(crate) fanout_objects: u64,
    pub(crate) fanout_bytes: u64,
    pub(crate) slow_subscribers: u64,
    pub(crate) ingested_datagram_objects: u64,
    pub(crate) ingested_datagram_bytes: u64,
    pub(crate) fanout_datagram_objects: u64,
    pub(crate) fanout_datagram_send_failures: u64,
    pub(crate) fanout_stream_objects: u64,
    pub(crate) transport_state: &'static str,
}

pub(crate) async fn admin_overview(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<AdminOverview>, StatusCode> {
    let admin = state.admin.as_ref().ok_or(StatusCode::NOT_FOUND)?;
    if bearer_token(&headers) != Some(admin.secret.as_str()) {
        return Err(StatusCode::UNAUTHORIZED);
    }
    let reading = state
        .relay_stats
        .as_ref()
        .and_then(|relay_stats| relay_stats.latest());
    let relay = reading.as_deref().map(|reading| &reading.snapshot);
    let pressure = reading.as_deref().map(|reading| &reading.pressure);
    let rooms = state
        .catalog
        .registry_snapshot()
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
    Ok(Json(build_admin_overview(&rooms, relay, pressure)))
}

pub(crate) fn build_admin_overview(
    rooms: &RoomRegistry,
    relay: Option<&RelayStatsSnapshot>,
    pressure: Option<&RelayPressureSnapshot>,
) -> AdminOverview {
    let relay_index = RelayStatsIndex::new(relay);
    let mut room_entries = rooms
        .rooms
        .iter()
        .filter(|(_, state)| !state.tracks.is_empty())
        .map(|(room, state)| {
            let mut streams = state
                .tracks
                .values()
                .map(|track| admin_stream_overview(&track.entry, &relay_index, pressure))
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

#[derive(Default)]
struct RelayStatsIndex<'a> {
    tracks: HashMap<(&'a str, &'a str), &'a RelayTrackStatsSnapshot>,
    subscribers: HashMap<(&'a str, &'a str), Vec<&'a RelaySubscriberStatsSnapshot>>,
}

impl<'a> RelayStatsIndex<'a> {
    fn new(relay: Option<&'a RelayStatsSnapshot>) -> Self {
        let Some(relay) = relay else {
            return Self::default();
        };
        let mut tracks = HashMap::new();
        for track in &relay.track_stats {
            tracks
                .entry((track.namespace.as_str(), track.track.as_str()))
                .or_insert(track);
        }
        let mut subscribers = HashMap::new();
        for subscriber in &relay.subscriber_stats {
            subscribers
                .entry((subscriber.namespace.as_str(), subscriber.track.as_str()))
                .or_insert_with(Vec::new)
                .push(subscriber);
        }
        Self {
            tracks,
            subscribers,
        }
    }

    fn track(&self, namespace: &str, track: &str) -> Option<&'a RelayTrackStatsSnapshot> {
        self.tracks.get(&(namespace, track)).copied()
    }

    fn subscribers(&self, namespace: &str, track: &str) -> Vec<&'a RelaySubscriberStatsSnapshot> {
        let exact = self.subscribers.get(&(namespace, track));
        if track == "*" {
            return exact.into_iter().flatten().copied().collect();
        }
        exact
            .into_iter()
            .chain(self.subscribers.get(&(namespace, "*")))
            .flatten()
            .copied()
            .collect()
    }
}

fn admin_stream_overview(
    track: &TrackCatalogEntry,
    relay: &RelayStatsIndex<'_>,
    pressure: Option<&RelayPressureSnapshot>,
) -> AdminStreamOverview {
    let namespace = format!(
        "tenant/{}/room/{}/publisher/{}",
        track.namespace.tenant_id, track.namespace.room_id, track.namespace.publisher_id
    );
    let subscribers = relay.subscribers(&namespace, &track.track);
    let relay_track = relay.track(&namespace, &track.track);
    let transport_state = relay_track.map_or("normal", |stats| {
        relay_transport_state(
            &pressure
                .map(|pressure| pressure.track(&stats.namespace, &stats.track))
                .unwrap_or_default(),
            &subscribers,
        )
        .as_str()
    });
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
#[cfg(test)]
mod tests {
    use crate::admin::relay_stats_service::RelayStatsWindow;
    use crate::tests::{relay_pressure_after_zero_baseline, relay_track, room, track};

    use super::*;

    #[test]
    fn admin_overview_joins_catalog_with_relay_viewers() {
        let mut rooms = RoomRegistry::default();
        rooms.publish_track(
            &room("live_123"),
            track("publisher-1", "camera/main/video"),
            uuid::Uuid::new_v4(),
        );
        let relay = RelayStatsSnapshot {
            schema_version: moqcast_core::PROTOCOL_SCHEMA_VERSION,
            publisher_connections: 0,
            subscriber_connections: 0,
            replay_objects: 0,
            replay_bytes: 0,
            dropped_subscribers: 0,
            queued_fanout_objects: 0,
            subscriber_queue_dropped_delta: 0,
            subscriber_queue_dropped_non_delta: 0,
            active_publishers: 1,
            active_subscribers: 2,
            ingested_objects: 100,
            ingested_bytes: 1_000,
            fanout_objects: 200,
            fanout_bytes: 2_000,
            slow_subscribers: 1,
            slow_subscriber_disconnects: 0,
            ingested_datagram_objects: 0,
            ingested_datagram_bytes: 0,
            fanout_datagram_objects: 0,
            fanout_datagram_send_failures: 0,
            fanout_stream_objects: 0,
            replay_groups: Vec::new(),
            track_stats: vec![RelayTrackStatsSnapshot {
                namespace: "tenant/demo/room/live_123/publisher/publisher-1".to_string(),
                track: "camera/main/video".to_string(),
                ingested_objects: 100,
                ingested_bytes: 1_000,
                fanout_objects: 200,
                fanout_bytes: 2_000,
                slow_subscribers: 1,
                ingested_datagram_objects: 0,
                ingested_datagram_bytes: 0,
                fanout_datagram_objects: 0,
                fanout_datagram_send_failures: 0,
                fanout_stream_objects: 0,
                queued_fanout_objects: 0,
                subscriber_queue_dropped_delta: 0,
                subscriber_queue_dropped_non_delta: 0,
            }],
            subscriber_stats: vec![
                RelaySubscriberStatsSnapshot {
                    namespace: "tenant/demo/room/live_123/publisher/publisher-1".to_string(),
                    track: "camera/main/video".to_string(),
                    queued_objects: 3,
                    queued_bytes: 300,
                    slow_strikes: 1,
                    ..Default::default()
                },
                RelaySubscriberStatsSnapshot {
                    namespace: "tenant/demo/room/live_123/publisher/publisher-1".to_string(),
                    track: "*".to_string(),
                    queued_objects: 2,
                    queued_bytes: 200,
                    slow_strikes: 0,
                    ..Default::default()
                },
            ],
        };

        let pressure = relay_pressure_after_zero_baseline(&relay);
        let overview = build_admin_overview(&rooms, Some(&relay), Some(&pressure));
        let stream = &overview.rooms[0].streams[0];
        assert!(overview.relay_available);
        assert_eq!(overview.active_subscribers, 2);
        assert_eq!(stream.viewers, 2);
        assert_eq!(stream.queued_objects, 5);
        assert_eq!(stream.queued_bytes, 500);
        assert_eq!(stream.slow_viewers, 1);
        assert_eq!(stream.fanout_objects, 200);
        assert_eq!(stream.transport_state, "congested");
    }

    #[test]
    fn admin_overview_counts_transport_states() {
        let mut rooms = RoomRegistry::default();
        rooms.publish_track(
            &room("live_123"),
            track("publisher-1", "camera/main/video"),
            uuid::Uuid::new_v4(),
        );
        rooms.publish_track(
            &room("live_123"),
            track("publisher-2", "screen/main/video"),
            uuid::Uuid::new_v4(),
        );
        let relay = RelayStatsSnapshot {
            schema_version: moqcast_core::PROTOCOL_SCHEMA_VERSION,
            publisher_connections: 0,
            subscriber_connections: 0,
            replay_objects: 0,
            replay_bytes: 0,
            dropped_subscribers: 0,
            queued_fanout_objects: 0,
            subscriber_queue_dropped_delta: 0,
            subscriber_queue_dropped_non_delta: 0,
            active_publishers: 2,
            active_subscribers: 0,
            ingested_objects: 0,
            ingested_bytes: 0,
            fanout_objects: 0,
            fanout_bytes: 0,
            slow_subscribers: 0,
            slow_subscriber_disconnects: 0,
            ingested_datagram_objects: 0,
            ingested_datagram_bytes: 0,
            fanout_datagram_objects: 0,
            fanout_datagram_send_failures: 0,
            fanout_stream_objects: 0,
            replay_groups: Vec::new(),
            track_stats: vec![
                RelayTrackStatsSnapshot {
                    namespace: "tenant/demo/room/live_123/publisher/publisher-1".to_string(),
                    track: "camera/main/video".to_string(),
                    ingested_objects: 0,
                    ingested_bytes: 0,
                    fanout_objects: 0,
                    fanout_bytes: 0,
                    slow_subscribers: 0,
                    ingested_datagram_objects: 30,
                    ingested_datagram_bytes: 30,
                    fanout_datagram_objects: 30,
                    fanout_datagram_send_failures: 0,
                    fanout_stream_objects: 0,
                    queued_fanout_objects: 0,
                    subscriber_queue_dropped_delta: 0,
                    subscriber_queue_dropped_non_delta: 0,
                },
                RelayTrackStatsSnapshot {
                    namespace: "tenant/demo/room/live_123/publisher/publisher-2".to_string(),
                    track: "screen/main/video".to_string(),
                    ingested_objects: 0,
                    ingested_bytes: 0,
                    fanout_objects: 0,
                    fanout_bytes: 0,
                    slow_subscribers: 0,
                    ingested_datagram_objects: 0,
                    ingested_datagram_bytes: 0,
                    fanout_datagram_objects: 0,
                    fanout_datagram_send_failures: 4,
                    fanout_stream_objects: 0,
                    queued_fanout_objects: 0,
                    subscriber_queue_dropped_delta: 0,
                    subscriber_queue_dropped_non_delta: 0,
                },
            ],
            subscriber_stats: Vec::new(),
        };

        let pressure = relay_pressure_after_zero_baseline(&relay);
        let overview = build_admin_overview(&rooms, Some(&relay), Some(&pressure));
        assert_eq!(overview.transport_normal, 1);
        assert_eq!(overview.transport_guarded, 1);
        assert_eq!(overview.transport_congested, 0);
        assert_eq!(overview.transport_severe, 0);
    }

    #[test]
    fn admin_overview_uses_live_subscriber_queue_pressure() {
        let mut rooms = RoomRegistry::default();
        rooms.publish_track(
            &room("live_123"),
            track("publisher-1", "camera/main/video"),
            uuid::Uuid::new_v4(),
        );
        let relay = RelayStatsSnapshot {
            schema_version: moqcast_core::PROTOCOL_SCHEMA_VERSION,
            track_stats: vec![relay_track()],
            subscriber_stats: vec![RelaySubscriberStatsSnapshot {
                namespace: "tenant/demo/room/live_123/publisher/publisher-1".to_string(),
                track: "camera/main/video".to_string(),
                queued_objects: 48,
                ..Default::default()
            }],
            ..Default::default()
        };

        let pressure = relay_pressure_after_zero_baseline(&relay);
        let overview = build_admin_overview(&rooms, Some(&relay), Some(&pressure));
        let stream = &overview.rooms[0].streams[0];
        assert_eq!(stream.transport_state, "severe");
        assert_eq!(overview.transport_severe, 1);
    }

    #[test]
    fn admin_overview_does_not_treat_baseline_counters_as_current_pressure() {
        let mut rooms = RoomRegistry::default();
        rooms.publish_track(
            &room("live_123"),
            track("publisher-1", "camera/main/video"),
            uuid::Uuid::new_v4(),
        );
        let relay = RelayStatsSnapshot {
            schema_version: moqcast_core::PROTOCOL_SCHEMA_VERSION,
            track_stats: vec![RelayTrackStatsSnapshot {
                slow_subscribers: 100,
                ingested_datagram_objects: 1_000,
                fanout_datagram_objects: 100,
                fanout_datagram_send_failures: 900,
                fanout_stream_objects: 900,
                ..relay_track()
            }],
            ..Default::default()
        };
        let pressure = RelayStatsWindow::default().observe(&relay);

        let overview = build_admin_overview(&rooms, Some(&relay), Some(&pressure));
        assert_eq!(overview.rooms[0].streams[0].transport_state, "normal");
        assert_eq!(overview.transport_normal, 1);
    }
}
