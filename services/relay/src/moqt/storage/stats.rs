//! Per-track counters, relay queue totals and registry snapshots.
use super::{cache::CacheEntry, Key, Registry, Stored};
use moqcast_core::protocol::{
    RelayReplayGroupStats, RelayStatsResponse, RelaySubscriberStats, RelayTrackStats,
};
use moqcast_transport::{media::object_priority, moqt as wire};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::atomic::{AtomicU64, Ordering},
    time::Instant,
};

/// Process-wide totals for media delivery and forced disconnects.
#[derive(Default, Clone, Copy)]
pub(super) struct CumulativeCounters {
    pub(super) total_enqueued_fanout_objects: u64,
    pub(super) subscriber_queue_dropped_delta: u64,
    pub(super) subscriber_queue_dropped_non_delta: u64,
    pub(super) slow_subscribers: u64,
    pub(super) slow_subscriber_disconnects: u64,
    pub(super) dropped_subscribers: u64,
}

/// Ingest updates these under the registry lock. LiveOutput shares the
/// counters through an Arc and records sends without taking that lock.
/// Relaxed loads suffice for the instantaneous /stats snapshot.
#[derive(Default)]
pub(in crate::moqt) struct TrackCounters {
    ingested_objects: AtomicU64,
    ingested_bytes: AtomicU64,
    fanout_objects: AtomicU64,
    fanout_bytes: AtomicU64,
    ingested_datagram_objects: AtomicU64,
    ingested_datagram_bytes: AtomicU64,
    fanout_datagram_objects: AtomicU64,
    fanout_datagram_send_failures: AtomicU64,
    fanout_stream_objects: AtomicU64,
    total_enqueued_fanout_objects: AtomicU64,
    subscriber_queue_dropped_delta: AtomicU64,
    subscriber_queue_dropped_non_delta: AtomicU64,
    slow_subscribers: AtomicU64,
}

fn namespace_string(namespace: &wire::Namespace) -> String {
    namespace
        .iter()
        .map(|segment| String::from_utf8_lossy(segment).into_owned())
        .collect::<Vec<_>>()
        .join("/")
}

fn track_string(track: &wire::TrackName) -> String {
    String::from_utf8_lossy(track).into_owned()
}

pub(in crate::moqt) struct RegistrySnapshot {
    captured_at: Instant,
    active_publishers: u64,
    active_subscribers: u64,
    sums: CumulativeCounters,
    tracks: Vec<TrackSnapshot>,
}

struct TrackSnapshot {
    key: Key,
    counters: RelayTrackStats,
    subscribers: Vec<RelaySubscriberStats>,
    cache: VecDeque<CacheEntry>,
}

impl Registry {
    pub(in crate::moqt) fn capture_stats(&self) -> RegistrySnapshot {
        let captured_at = Instant::now();
        let tracks = self
            .tracks
            .iter()
            .map(|(key, track)| TrackSnapshot {
                key: key.clone(),
                counters: track.counters.snapshot(),
                subscribers: track
                    .subscribers
                    .iter()
                    .map(|s| s.snapshot(captured_at))
                    .collect(),
                cache: track.cache.snapshot_entries(),
            })
            .collect();
        RegistrySnapshot {
            captured_at,
            active_publishers: self.tracks.values().filter(|t| t.is_published()).count() as u64,
            active_subscribers: self.subscribers as u64,
            sums: self.aggregate_sums(),
            tracks,
        }
    }

    // Relay totals outlive individual tracks and their subscribers.
    pub(super) fn aggregate_sums(&self) -> CumulativeCounters {
        self.cumulative
    }
}

impl RegistrySnapshot {
    /// Format names and group cache entries after releasing the registry lock.
    pub(in crate::moqt) fn into_response(
        self,
        mut result: RelayStatsResponse,
    ) -> RelayStatsResponse {
        result.schema_version = moqcast_core::PROTOCOL_SCHEMA_VERSION;
        result.active_publishers = self.active_publishers;
        result.active_subscribers = self.active_subscribers;
        result.total_enqueued_fanout_objects = self.sums.total_enqueued_fanout_objects;
        result.subscriber_queue_dropped_delta = self.sums.subscriber_queue_dropped_delta;
        result.subscriber_queue_dropped_non_delta = self.sums.subscriber_queue_dropped_non_delta;
        result.slow_subscribers = self.sums.slow_subscribers;
        result.slow_subscriber_disconnects = self.sums.slow_subscriber_disconnects;
        result.dropped_subscribers = self.sums.dropped_subscribers;
        result.track_stats.reserve(self.tracks.len());
        for track in self.tracks {
            track.append_to(&mut result, self.captured_at);
        }
        result
    }
}

impl TrackSnapshot {
    fn append_to(self, result: &mut RelayStatsResponse, captured_at: Instant) {
        let namespace = namespace_string(&self.key.namespace);
        let track = track_string(&self.key.track);
        result
            .subscriber_stats
            .extend(self.subscribers.into_iter().map(|s| RelaySubscriberStats {
                namespace: namespace.clone(),
                track: track.clone(),
                ..s
            }));

        // Arrival order can interleave groups. Emit them in ascending group order.
        let mut groups = BTreeMap::<u64, (u64, u64)>::new();
        for entry in self.cache {
            if entry
                .expires_at
                .is_some_and(|deadline| deadline < captured_at)
            {
                continue;
            }
            let group = groups.entry(entry.location.group_id).or_default();
            group.0 += 1;
            group.1 += u64::from(entry.payload_bytes);
        }
        result.replay_groups.extend(groups.into_iter().map(
            |(group_id, (objects, payload_bytes))| RelayReplayGroupStats {
                namespace: namespace.clone(),
                track: track.clone(),
                group_id,
                objects,
                payload_bytes,
            },
        ));
        result.track_stats.push(RelayTrackStats {
            namespace,
            track,
            ..self.counters
        });
    }
}

impl TrackCounters {
    pub(super) fn record_ingest(&self, stored: &Stored) {
        // Ingress stats use payload bytes, excluding queue and cache overhead.
        let payload_bytes = stored.object.payload.len() as u64;
        self.ingested_objects.fetch_add(1, Ordering::Relaxed);
        self.ingested_bytes
            .fetch_add(payload_bytes, Ordering::Relaxed);
        if stored.datagram.is_some() {
            self.ingested_datagram_objects
                .fetch_add(1, Ordering::Relaxed);
            self.ingested_datagram_bytes
                .fetch_add(payload_bytes, Ordering::Relaxed);
        }
    }

    pub(super) fn record_enqueue(
        &self,
        cumulative: &mut CumulativeCounters,
        priority: u8,
        enqueued: u64,
        dropped: u64,
    ) {
        self.total_enqueued_fanout_objects
            .fetch_add(enqueued, Ordering::Relaxed);
        cumulative.total_enqueued_fanout_objects += enqueued;
        if dropped == 0 {
            return;
        }
        if priority >= object_priority::RELAY_DELTA_MIN {
            self.subscriber_queue_dropped_delta
                .fetch_add(dropped, Ordering::Relaxed);
            cumulative.subscriber_queue_dropped_delta += dropped;
        } else {
            self.subscriber_queue_dropped_non_delta
                .fetch_add(dropped, Ordering::Relaxed);
            cumulative.subscriber_queue_dropped_non_delta += dropped;
        }
    }

    pub(super) fn record_disconnects(
        &self,
        cumulative: &mut CumulativeCounters,
        disconnected: u64,
    ) {
        if disconnected > 0 {
            self.slow_subscribers
                .fetch_add(disconnected, Ordering::Relaxed);
            cumulative.slow_subscribers += disconnected;
            cumulative.slow_subscriber_disconnects += disconnected;
            cumulative.dropped_subscribers += disconnected;
        }
    }

    pub(in crate::moqt) fn record_fanout(&self, stored: &Stored) {
        self.fanout_objects.fetch_add(1, Ordering::Relaxed);
        self.fanout_bytes
            .fetch_add(stored.object.payload.len() as u64, Ordering::Relaxed);
        let transport_counter = if stored.datagram.is_some() {
            &self.fanout_datagram_objects
        } else {
            &self.fanout_stream_objects
        };
        transport_counter.fetch_add(1, Ordering::Relaxed);
    }

    pub(in crate::moqt) fn record_datagram_failure(&self) {
        self.fanout_datagram_send_failures
            .fetch_add(1, Ordering::Relaxed);
    }

    fn snapshot(&self) -> RelayTrackStats {
        RelayTrackStats {
            ingested_objects: self.ingested_objects.load(Ordering::Relaxed),
            ingested_bytes: self.ingested_bytes.load(Ordering::Relaxed),
            fanout_objects: self.fanout_objects.load(Ordering::Relaxed),
            fanout_bytes: self.fanout_bytes.load(Ordering::Relaxed),
            ingested_datagram_objects: self.ingested_datagram_objects.load(Ordering::Relaxed),
            ingested_datagram_bytes: self.ingested_datagram_bytes.load(Ordering::Relaxed),
            fanout_datagram_objects: self.fanout_datagram_objects.load(Ordering::Relaxed),
            fanout_datagram_send_failures: self
                .fanout_datagram_send_failures
                .load(Ordering::Relaxed),
            fanout_stream_objects: self.fanout_stream_objects.load(Ordering::Relaxed),
            total_enqueued_fanout_objects: self
                .total_enqueued_fanout_objects
                .load(Ordering::Relaxed),
            subscriber_queue_dropped_delta: self
                .subscriber_queue_dropped_delta
                .load(Ordering::Relaxed),
            subscriber_queue_dropped_non_delta: self
                .subscriber_queue_dropped_non_delta
                .load(Ordering::Relaxed),
            slow_subscribers: self.slow_subscribers.load(Ordering::Relaxed),
            ..Default::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::{test_registry, Event};
    use crate::moqt::tests::support::stored;
    use std::sync::Arc;
    use tokio::sync::mpsc;

    // Removing a closed subscriber must release its subscription while retaining
    // process counters, including after the originating track is evicted.
    #[test]
    fn slow_subscriber_counters_survive_removal_and_track_eviction() {
        let (mut registry, owner, key) = test_registry();
        let (sender, receiver) = mpsc::channel::<Event>(8);
        drop(receiver);
        registry.test_add_subscriber(&key, sender, uuid::Uuid::new_v4(), 7);
        let mut stored = (*stored(3, 1)).clone();
        stored.object.priority = 200;
        stored.header.as_mut().unwrap().priority = Some(200);
        registry.ingest(&key, owner, Arc::new(stored)).unwrap();

        assert_eq!(registry.test_subscriber_count(&key), 0);
        let sums = registry.capture_stats().into_response(Default::default());
        assert!(sums.subscriber_stats.is_empty());
        let tracks = &sums.track_stats;
        assert_eq!(tracks.len(), 1);
        assert_eq!(tracks[0].slow_subscribers, 1);
        assert_eq!(tracks[0].subscriber_queue_dropped_delta, 1);
        assert_eq!(sums.slow_subscribers, 1);
        assert_eq!(sums.slow_subscriber_disconnects, 1);
        assert_eq!(sums.dropped_subscribers, 1);
        assert_eq!(sums.total_enqueued_fanout_objects, 0);
        assert_eq!(sums.subscriber_queue_dropped_delta, 1);

        registry.test_remove_track(&key);
        let after = registry.capture_stats().into_response(Default::default());
        assert!(after.track_stats.is_empty());
        assert_eq!(after.slow_subscribers, 1);
        assert_eq!(after.slow_subscriber_disconnects, 1);
        assert_eq!(after.dropped_subscribers, 1);
        assert_eq!(after.subscriber_queue_dropped_delta, 1);
    }
}
