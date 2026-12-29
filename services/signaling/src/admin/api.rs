use crate::{
    adaptation::{relay_transport_state, AdaptationService, RelayPressureSnapshot},
    catalog::{CatalogService, CatalogSnapshot},
    relay::{RelayStatsIndex, RelayStatsService, RelayStatsSnapshot},
    session::bearer_token,
};
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    Json,
};
use moqcast_core::protocol::{RelayQueuePressure, TrackCatalogEntry};
use serde::Serialize;
use std::sync::Arc;

#[derive(Clone)]
pub(crate) struct AdminConfig {
    pub(crate) secret: String,
}

pub(crate) struct AdminApi {
    pub(crate) admin: Option<AdminConfig>,
    pub(crate) catalog: Arc<CatalogService>,
    pub(crate) adaptation: Arc<AdaptationService>,
    pub(crate) relay_stats: Option<RelayStatsService>,
}

#[derive(Serialize)]
pub(crate) struct AdminOverview {
    relay_available: bool,
    active_publishers: u64,
    active_subscribers: u64,
    slow_viewers: usize,
    ingested_objects: u64,
    ingested_bytes: u64,
    fanout_objects: u64,
    fanout_bytes: u64,
    slow_subscribers: u64,
    slow_subscriber_disconnects: u64,
    transport_normal: usize,
    transport_guarded: usize,
    transport_congested: usize,
    transport_severe: usize,
    rooms: Vec<AdminRoomOverview>,
}

#[derive(Serialize)]
struct AdminRoomOverview {
    tenant_id: String,
    room_id: String,
    streams: Vec<AdminStreamOverview>,
}

#[derive(Serialize)]
struct AdminStreamOverview {
    publisher_id: String,
    track: String,
    kind: String,
    codec: String,
    viewers: usize,
    queued_objects: usize,
    queued_bytes: usize,
    slow_viewers: usize,
    ingested_objects: u64,
    ingested_bytes: u64,
    fanout_objects: u64,
    fanout_bytes: u64,
    slow_subscribers: u64,
    ingested_datagram_objects: u64,
    ingested_datagram_bytes: u64,
    fanout_datagram_objects: u64,
    fanout_datagram_send_failures: u64,
    fanout_stream_objects: u64,
    transport_state: &'static str,
}

pub(crate) async fn admin_overview(
    State(state): State<Arc<AdminApi>>,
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
    let pressure = relay.and_then(|_| state.adaptation.latest_relay_pressure());
    let rooms = state
        .catalog
        .snapshot()
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
    Ok(Json(build_admin_overview(&rooms, relay, pressure.as_ref())))
}

fn build_admin_overview(
    rooms: &CatalogSnapshot,
    relay: Option<&RelayStatsSnapshot>,
    pressure: Option<&RelayPressureSnapshot>,
) -> AdminOverview {
    let relay_available = relay.is_some();
    let empty = RelayStatsSnapshot::default();
    let relay = relay.unwrap_or(&empty);
    let relay_index = RelayStatsIndex::new(relay);
    let mut room_entries = rooms
        .active_rooms()
        .map(|(room, tracks)| {
            let mut streams = tracks
                .map(|track| admin_stream_overview(track, &relay_index, pressure))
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
        slow_viewers: relay
            .subscriber_stats
            .iter()
            .filter(|s| !s.closed && s.queue_pressure() != RelayQueuePressure::Normal)
            .count(),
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
            subscribers.clone(),
        )
        .as_str()
    });
    let (mut viewers, mut queued_objects, mut queued_bytes, mut slow_viewers) = (0, 0, 0, 0);
    for subscriber in subscribers {
        viewers += 1;
        queued_objects += subscriber.pending_objects as usize;
        queued_bytes += subscriber.pending_payload_bytes as usize;
        slow_viewers += usize::from(subscriber.queue_pressure() != RelayQueuePressure::Normal);
    }
    AdminStreamOverview {
        publisher_id: track.namespace.publisher_id.clone(),
        track: track.track.clone(),
        kind: track.kind.clone(),
        codec: track.codec.clone(),
        viewers,
        queued_objects,
        queued_bytes,
        slow_viewers,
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
    use crate::adaptation::RelayPressureWindow;
    use crate::relay::{RelaySubscriberStatsSnapshot, RelayTrackStatsSnapshot};
    use crate::tests::{relay_pressure_after_zero_baseline, relay_track, room, track};

    use super::*;

    #[test]
    fn admin_overview_joins_catalog_with_relay_viewers() {
        let rooms = crate::tests::test_state().catalog;
        rooms.publish_track(
            &room("live_123"),
            uuid::Uuid::new_v4(),
            track("publisher-1", "camera/main/video"),
        );
        let relay = RelayStatsSnapshot {
            schema_version: moqcast_core::PROTOCOL_SCHEMA_VERSION,
            active_publishers: 1,
            active_subscribers: 2,
            ingested_objects: 100,
            ingested_bytes: 1_000,
            fanout_objects: 200,
            fanout_bytes: 2_000,
            slow_subscribers: 1,
            track_stats: vec![RelayTrackStatsSnapshot {
                namespace: "tenant/demo/room/live_123/publisher/publisher-1".to_string(),
                track: "camera/main/video".to_string(),
                ingested_objects: 100,
                ingested_bytes: 1_000,
                fanout_objects: 200,
                fanout_bytes: 2_000,
                slow_subscribers: 1,
                ..Default::default()
            }],
            subscriber_stats: vec![
                RelaySubscriberStatsSnapshot {
                    namespace: "tenant/demo/room/live_123/publisher/publisher-1".to_string(),
                    track: "camera/main/video".to_string(),
                    pending_objects: 3,
                    pending_payload_bytes: 300,
                    slow_strikes: 1,
                    ..Default::default()
                },
                RelaySubscriberStatsSnapshot {
                    namespace: "tenant/demo/room/live_123/publisher/publisher-1".to_string(),
                    track: "*".to_string(),
                    pending_objects: 2,
                    pending_payload_bytes: 200,
                    slow_strikes: 0,
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        let pressure = relay_pressure_after_zero_baseline(&relay);
        let overview =
            build_admin_overview(&rooms.snapshot().unwrap(), Some(&relay), Some(&pressure));
        let stream = &overview.rooms[0].streams[0];
        assert!(overview.relay_available);
        assert_eq!(overview.active_subscribers, 2);
        assert_eq!(overview.slow_viewers, 1);
        assert_eq!(stream.viewers, 2);
        assert_eq!(stream.queued_objects, 5);
        assert_eq!(stream.queued_bytes, 500);
        assert_eq!(stream.slow_viewers, 1);
        assert_eq!(stream.fanout_objects, 200);
        assert_eq!(stream.transport_state, "normal");
    }

    #[test]
    fn admin_overview_counts_transport_states() {
        let rooms = crate::tests::test_state().catalog;
        rooms.publish_track(
            &room("live_123"),
            uuid::Uuid::new_v4(),
            track("publisher-1", "camera/main/video"),
        );
        rooms.publish_track(
            &room("live_123"),
            uuid::Uuid::new_v4(),
            track("publisher-2", "screen/main/video"),
        );
        let relay = RelayStatsSnapshot {
            schema_version: moqcast_core::PROTOCOL_SCHEMA_VERSION,
            active_publishers: 2,
            track_stats: vec![
                RelayTrackStatsSnapshot {
                    namespace: "tenant/demo/room/live_123/publisher/publisher-1".to_string(),
                    track: "camera/main/video".to_string(),
                    ingested_datagram_objects: 30,
                    ingested_datagram_bytes: 30,
                    fanout_datagram_objects: 30,
                    ..Default::default()
                },
                RelayTrackStatsSnapshot {
                    namespace: "tenant/demo/room/live_123/publisher/publisher-2".to_string(),
                    track: "screen/main/video".to_string(),
                    fanout_datagram_send_failures: 4,
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        let pressure = relay_pressure_after_zero_baseline(&relay);
        let overview =
            build_admin_overview(&rooms.snapshot().unwrap(), Some(&relay), Some(&pressure));
        assert_eq!(overview.transport_normal, 2);
        assert_eq!(overview.transport_guarded, 0);
        assert_eq!(overview.transport_congested, 0);
        assert_eq!(overview.transport_severe, 0);
    }

    #[test]
    fn admin_overview_uses_live_subscriber_queue_pressure() {
        let rooms = crate::tests::test_state().catalog;
        rooms.publish_track(
            &room("live_123"),
            uuid::Uuid::new_v4(),
            track("publisher-1", "camera/main/video"),
        );
        let relay = RelayStatsSnapshot {
            schema_version: moqcast_core::PROTOCOL_SCHEMA_VERSION,
            track_stats: vec![relay_track()],
            subscriber_stats: vec![RelaySubscriberStatsSnapshot {
                namespace: "tenant/demo/room/live_123/publisher/publisher-1".to_string(),
                track: "camera/main/video".to_string(),
                pending_objects: 48,
                ..Default::default()
            }],
            ..Default::default()
        };

        let pressure = relay_pressure_after_zero_baseline(&relay);
        let overview =
            build_admin_overview(&rooms.snapshot().unwrap(), Some(&relay), Some(&pressure));
        let stream = &overview.rooms[0].streams[0];
        assert_eq!(stream.transport_state, "severe");
        assert_eq!(stream.slow_viewers, 1);
        assert_eq!(overview.slow_viewers, 1);
        assert_eq!(overview.transport_severe, 1);
    }

    #[test]
    fn admin_overview_does_not_treat_baseline_counters_as_current_pressure() {
        let rooms = crate::tests::test_state().catalog;
        rooms.publish_track(
            &room("live_123"),
            uuid::Uuid::new_v4(),
            track("publisher-1", "camera/main/video"),
        );
        let relay = RelayStatsSnapshot {
            schema_version: moqcast_core::PROTOCOL_SCHEMA_VERSION,
            slow_subscribers: 100,
            subscriber_stats: vec![RelaySubscriberStatsSnapshot {
                namespace: "tenant/demo/room/live_123/publisher/publisher-1".to_string(),
                track: "camera/main/video".to_string(),
                slow_strikes: 8,
                closed: true,
                ..Default::default()
            }],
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
        let pressure = RelayPressureWindow::default().observe(&relay);

        let overview =
            build_admin_overview(&rooms.snapshot().unwrap(), Some(&relay), Some(&pressure));
        assert_eq!(overview.rooms[0].streams[0].transport_state, "normal");
        assert_eq!(overview.rooms[0].streams[0].slow_viewers, 0);
        assert_eq!(overview.slow_viewers, 0);
        assert_eq!(overview.slow_subscribers, 100);
        assert_eq!(overview.transport_normal, 1);
    }
}
