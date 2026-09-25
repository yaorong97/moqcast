use super::{stats::RelayTrackStats, RelayState};
use moqcast_core::{Namespace, TrackName};
use moqcast_transport::{moqt, MediaObject};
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
    {
        let mut stats = state.stats.lock().await;
        stats.ingested_bytes += object_len as u64;
        stats.ingested_objects += 1;
    }
    {
        let mut catalog = state.catalog.lock().await;
        catalog.ingest_object(namespace, object.clone());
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
    mut object: MediaObject,
) {
    let track = object.header.track.clone();
    let subscribers = state.subscribers.lock().await.for_track(namespace, &track);
    let priority = object.header.priority;
    let mut delivered = 0_u64;
    let mut dropped_delta = 0_u64;
    let mut dropped_non_delta = 0_u64;
    let mut slow = 0_u64;
    let mut fanout_datagrams = 0_u64;
    let mut fanout_streams = 0_u64;
    let mut disconnects = Vec::new();

    for (subscriber_id, subscriber) in subscribers {
        object.header.timing.relay_fanout_timestamp_us = wall_clock_timestamp_us();
        let frame_result =
            if object.header.payload_kind == moqcast_core::PayloadKind::EncodedAudioBatch {
                object
                    .to_object_datagram(subscriber.track_alias)
                    .and_then(|object| moqt::encode_object_datagram(&object))
                    .map(|frame| (frame, true))
            } else {
                object
                    .to_subgroup(subscriber.track_alias)
                    .and_then(|subgroup| moqt::encode_subgroup(&subgroup))
                    .map(|frame| (frame, false))
            };
        let Ok((frame, datagram)) = frame_result else {
            continue;
        };
        let frame: Arc<[u8]> = Arc::from(frame);
        let result = subscriber
            .queue
            .push(frame.clone(), priority, datagram)
            .await;
        if result.queued {
            delivered += 1;
            if datagram {
                fanout_datagrams += 1;
            } else {
                fanout_streams += 1;
            }
        }
        dropped_delta += result.dropped_delta;
        dropped_non_delta += result.dropped_non_delta;
        if result.marked_slow {
            slow += 1;
        }
        if result.disconnect {
            disconnects.push((subscriber_id, Arc::clone(&subscriber.queue)));
        }
    }

    if !disconnects.is_empty() {
        let removed = {
            let mut subscribers = state.subscribers.lock().await;
            disconnects
                .iter()
                .filter_map(|(subscriber_id, _)| {
                    subscribers
                        .remove(subscriber_id)
                        .map(|subscriber| (*subscriber_id, subscriber.queue))
                })
                .collect::<Vec<_>>()
        };
        let removed_count = removed.len() as u64;
        for (subscriber_id, queue) in removed {
            queue.close().await;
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
        let object_bytes = object.payload.len() as u64;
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
    use crate::{
        state::{RelayState, SubscriberHandle},
        subscriber_queue::SubscriberQueue,
    };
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
        let first_queue = Arc::new(SubscriberQueue::new());
        let other_queue = Arc::new(SubscriberQueue::new());
        {
            let mut subscribers = state.subscribers.lock().await;
            subscribers.insert(
                1,
                SubscriberHandle {
                    queue: Arc::clone(&first_queue),
                    namespace: first_namespace.clone(),
                    track: track.clone(),
                    track_alias: 1,
                    connected_at: Instant::now(),
                },
            );
            subscribers.insert(
                2,
                SubscriberHandle {
                    queue: Arc::clone(&other_queue),
                    namespace: other_namespace,
                    track: track.clone(),
                    track_alias: 1,
                    connected_at: Instant::now(),
                },
            );
        }

        broadcast_object(
            &state,
            &first_namespace,
            MediaObject {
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
            },
        )
        .await;

        assert!(first_queue.try_pop().await.is_some());
        assert!(other_queue.try_pop().await.is_none());
    }
}
