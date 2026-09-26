use super::{stats::RelayTrackStats, RelayState};
use moqcast_core::{Namespace, TrackName};
use moqcast_transport::MediaObject;
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use tracing::warn;

pub(super) fn wall_clock_timestamp_us() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as u64
}

pub(super) async fn ingest_and_broadcast_object(
    state: &Arc<RelayState>,
    namespace: &Namespace,
    object: MediaObject,
    object_len: usize,
) {
    let relay_ingest_timestamp_us = wall_clock_timestamp_us();
    let mut object = object;
    object.header.timing.relay_ingest_timestamp_us = relay_ingest_timestamp_us;
    object.header.timing.relay_fanout_timestamp_us = wall_clock_timestamp_us();
    let object = Arc::new(object);
    {
        let mut stats = state.stats.lock().await;
        stats.ingested_bytes += object_len as u64;
        stats.ingested_objects += 1;
    }
    {
        let mut catalog = state.catalog.lock().await;
        catalog.ingest_object(namespace, Arc::clone(&object));
    }
    record_track_ingest(state, namespace, &object.header.track, object_len as u64).await;
    broadcast_object(state, namespace, object).await;
}

async fn record_track_ingest(
    state: &Arc<RelayState>,
    namespace: &Namespace,
    track: &TrackName,
    bytes: u64,
) {
    let mut stats = state.stats.lock().await;
    let namespace = namespace.as_moq_path();
    let track_stats = stats
        .tracks
        .entry(format!("{namespace}/track/{}", track.0))
        .or_insert_with(|| RelayTrackStats {
            namespace,
            track: track.0.clone(),
            ..RelayTrackStats::default()
        });
    track_stats.ingested_objects += 1;
    track_stats.ingested_bytes += bytes;
}

pub(super) async fn record_datagram_ingest(
    state: &Arc<RelayState>,
    namespace: &Namespace,
    track: &TrackName,
    bytes: u64,
) {
    let mut stats = state.stats.lock().await;
    stats.ingested_datagram_objects += 1;
    stats.ingested_datagram_bytes += bytes;
    let namespace = namespace.as_moq_path();
    let track_stats = stats
        .tracks
        .entry(format!("{namespace}/track/{}", track.0))
        .or_insert_with(|| RelayTrackStats {
            namespace,
            track: track.0.clone(),
            ..RelayTrackStats::default()
        });
    track_stats.ingested_datagram_objects += 1;
    track_stats.ingested_datagram_bytes += bytes;
}

pub(super) async fn broadcast_object(
    state: &Arc<RelayState>,
    namespace: &Namespace,
    object: Arc<MediaObject>,
) {
    let track = object.header.track.clone();
    let Some(queue) = state.active_media_queue(namespace, &track).await else {
        return;
    };
    let datagram = object.header.payload_kind == moqcast_core::PayloadKind::EncodedAudioBatch;
    let object_bytes = object.payload.len() as u64;
    let result = queue.push(object).await;
    let delivered = result.queued;
    let dropped_delta = result.dropped_delta;
    let dropped_non_delta = result.dropped_non_delta;
    let slow = result.slow;
    let fanout_datagrams = if datagram { delivered } else { 0 };
    let fanout_streams = if datagram { 0 } else { delivered };
    let disconnects = state
        .subscriber_ids_for_cursors(namespace, &track, &result.disconnects)
        .await;

    if !disconnects.is_empty() {
        let mut removed = Vec::with_capacity(disconnects.len());
        for subscriber_id in &disconnects {
            if state.remove_subscriber(*subscriber_id).await.is_some() {
                removed.push(*subscriber_id);
            }
        }
        let removed_count = removed.len() as u64;
        for subscriber_id in removed {
            warn!(
                subscriber_id,
                "disconnecting slow subscriber after repeated queue pressure"
            );
        }
        if removed_count > 0 {
            let mut stats = state.stats.lock().await;
            stats.active_subscribers = stats.active_subscribers.saturating_sub(removed_count);
        }
    }

    if delivered > 0
        || dropped_delta > 0
        || dropped_non_delta > 0
        || slow > 0
        || !disconnects.is_empty()
    {
        let mut stats = state.stats.lock().await;
        stats.fanout_objects += delivered;
        stats.fanout_bytes += delivered * object_bytes;
        stats.queued_fanout_objects += delivered;
        stats.subscriber_queue_dropped_delta += dropped_delta;
        stats.subscriber_queue_dropped_non_delta += dropped_non_delta;
        stats.slow_subscribers += slow;
        stats.slow_subscriber_disconnects += disconnects.len() as u64;
        stats.fanout_datagram_objects += fanout_datagrams;
        stats.fanout_stream_objects += fanout_streams;
        let track_stats = stats
            .tracks
            .entry(format!("{}/track/{}", namespace.as_moq_path(), track.0))
            .or_insert_with(|| RelayTrackStats {
                namespace: namespace.as_moq_path(),
                track: track.0.clone(),
                ..RelayTrackStats::default()
            });
        track_stats.fanout_objects += delivered;
        track_stats.fanout_bytes += delivered * object_bytes;
        track_stats.queued_fanout_objects += delivered;
        track_stats.subscriber_queue_dropped_delta += dropped_delta;
        track_stats.subscriber_queue_dropped_non_delta += dropped_non_delta;
        track_stats.slow_subscribers += slow;
        track_stats.fanout_datagram_objects += fanout_datagrams;
        track_stats.fanout_stream_objects += fanout_streams;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::{RelayState, SubscriberHandle};
    use moqcast_core::{Namespace, ObjectPriority, TrackName};
    use moqcast_transport::MediaObject;
    use std::{sync::Arc, time::Instant};

    fn namespace(room_id: &str, publisher_id: &str) -> Namespace {
        Namespace {
            tenant_id: "demo".to_string(),
            room_id: moqcast_core::RoomId(room_id.to_string()),
            publisher_id: moqcast_core::UserId(publisher_id.to_string()),
        }
    }

    #[tokio::test]
    async fn fanout_is_isolated_by_namespace() {
        let state = Arc::new(RelayState::default());
        let first_namespace = namespace("room-a", "publisher-a");
        let other_namespace = namespace("room-b", "publisher-b");
        let track = TrackName("camera/main/video".to_string());
        let first_queue = state.media_queue(&first_namespace, &track).await;
        let other_queue = state.media_queue(&other_namespace, &track).await;
        let first_cursor = first_queue.subscribe().await;
        let other_cursor = other_queue.subscribe().await;
        {
            let mut subscribers = state.subscribers.lock().await;
            subscribers.insert(
                1,
                SubscriberHandle {
                    queue: Arc::clone(&first_queue),
                    cursor: Arc::clone(&first_cursor),
                    namespace: first_namespace.clone(),
                    track: track.clone(),
                    connected_at: Instant::now(),
                },
            );
            subscribers.insert(
                2,
                SubscriberHandle {
                    queue: Arc::clone(&other_queue),
                    cursor: Arc::clone(&other_cursor),
                    namespace: other_namespace,
                    track: track.clone(),
                    connected_at: Instant::now(),
                },
            );
        }

        broadcast_object(
            &state,
            &first_namespace,
            Arc::new(MediaObject {
                header: moqcast_core::MediaObjectHeader {
                    track,
                    group_id: 1,
                    object_id: 0,
                    sequence: 1,
                    timing: moqcast_core::MediaObjectTiming::legacy(1),
                    duration_us: None,
                    priority: ObjectPriority::VideoDelta,
                    payload_kind: moqcast_core::PayloadKind::EncodedVideoChunk,
                },
                payload: vec![1, 2, 3],
            }),
        )
        .await;

        assert!(first_queue.try_pop(&first_cursor).await.is_some());
        assert!(other_queue.try_pop(&other_cursor).await.is_none());
    }
}
