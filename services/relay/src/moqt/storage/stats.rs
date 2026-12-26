//! Read-only projections of the registry and its counters.
use super::{CacheEntry, CumulativeCounters, Key, Registry, TrackCounters, TrackSubscriber};
use moqcast_core::protocol::{
    RelayReplayGroupStats, RelayStatsResponse, RelaySubscriberStats, RelayTrackStats,
};
use moqcast_transport::moqt as wire;
use std::{
    collections::{BTreeMap, VecDeque},
    sync::atomic::Ordering,
    time::Instant,
};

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

fn subscriber_id(session: uuid::Uuid, request: u64) -> u64 {
    let id = session.to_u128_le();
    let lo = id as u64;
    let hi = (id >> 64) as u64;
    lo.wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .wrapping_add(hi)
        .wrapping_add(request)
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
                cache: track.order.clone(),
            })
            .collect();
        RegistrySnapshot {
            captured_at,
            active_publishers: self.tracks.values().filter(|t| t.owner.is_some()).count() as u64,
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

impl TrackSubscriber {
    fn snapshot(&self, now: Instant) -> RelaySubscriberStats {
        // Disconnected subscribers have already been removed. Their drops
        // remain in the per-track and process-wide counters.
        RelaySubscriberStats {
            subscriber_id: subscriber_id(self.session, self.request),
            connected_seconds: now.saturating_duration_since(self.connected_at).as_secs(),
            pending_objects: self.pending.objects.load(Ordering::Relaxed),
            pending_payload_bytes: self.pending.payload_bytes.load(Ordering::Relaxed),
            total_enqueued_objects: self.total_enqueued_objects,
            ..Default::default()
        }
    }
}

impl TrackCounters {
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
