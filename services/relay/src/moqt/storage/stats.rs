//! Read-only projections of the registry and its counters.
use super::{expired, Registry, TrackCounters};
use moqcast_core::protocol::{RelayReplayGroupStats, RelaySubscriberStats, RelayTrackStats};
use moqcast_transport::moqt as wire;
use std::{collections::BTreeMap, sync::atomic::Ordering, time::Instant};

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

impl Registry {
    pub(in crate::moqt) fn active_publishers(&self) -> u64 {
        self.tracks.values().filter(|t| t.owner.is_some()).count() as u64
    }

    pub(in crate::moqt) fn active_subscribers(&self) -> u64 {
        self.subscribers as u64
    }

    /// Cached objects and payload bytes by group, excluding expired objects.
    pub(in crate::moqt) fn replay_groups(&self) -> Vec<RelayReplayGroupStats> {
        let mut result = Vec::new();
        for (key, track) in &self.tracks {
            let mut groups = BTreeMap::<u64, (u64, u64)>::new();
            for stored in track
                .objects
                .values()
                .filter(|s| !expired(s, &track.properties))
            {
                let group = groups.entry(stored.object.group_id).or_default();
                group.0 += 1;
                group.1 += stored.object.payload.len() as u64;
            }
            for (group_id, (objects, payload_bytes)) in groups {
                result.push(RelayReplayGroupStats {
                    namespace: namespace_string(&key.namespace),
                    track: track_string(&key.track),
                    group_id,
                    objects,
                    payload_bytes,
                });
            }
        }
        result
    }

    /// Per-track counters, including registered tracks with no traffic yet.
    pub(in crate::moqt) fn track_stats(&self) -> Vec<RelayTrackStats> {
        self.tracks
            .iter()
            .map(|(key, track)| {
                let snap = track.counters.snapshot();
                RelayTrackStats {
                    namespace: namespace_string(&key.namespace),
                    track: track_string(&key.track),
                    ingested_objects: snap.ingested_objects,
                    ingested_bytes: snap.ingested_bytes,
                    fanout_objects: snap.fanout_objects,
                    fanout_bytes: snap.fanout_bytes,
                    total_enqueued_fanout_objects: snap.total_enqueued_fanout_objects,
                    subscriber_queue_dropped_delta: snap.subscriber_queue_dropped_delta,
                    subscriber_queue_dropped_non_delta: snap.subscriber_queue_dropped_non_delta,
                    // Cumulative on the track itself, NOT a sum of live
                    // `subscriber.slow_events`. The signaling
                    // `RelayStatsWindow` treats this as monotonic and
                    // computes deltas against the previous snapshot, so a
                    // value that drops when subscriptions disconnect
                    // would be mis-read as a counter reset and break the
                    // pressure window.
                    slow_subscribers: snap.slow_subscribers,
                    ingested_datagram_objects: snap.ingested_datagram_objects,
                    ingested_datagram_bytes: snap.ingested_datagram_bytes,
                    fanout_datagram_objects: snap.fanout_datagram_objects,
                    fanout_datagram_send_failures: snap.fanout_datagram_send_failures,
                    fanout_stream_objects: snap.fanout_stream_objects,
                }
            })
            .collect()
    }

    /// Per-subscriber counters as exposed to the signaling/admin consumers.
    /// Includes every subscriber still attached to a track — both the open
    /// ones and the recently-closed ones (whose budget overflowed or whose
    /// channel died during broadcast). The latter are kept around for one
    /// or more snapshot cycles so the slow-strike / dropped accounting
    /// actually reaches the consumer.
    pub(in crate::moqt) fn subscriber_stats(&self) -> Vec<RelaySubscriberStats> {
        let now = Instant::now();
        let mut out = Vec::new();
        for (key, track) in &self.tracks {
            let namespace = namespace_string(&key.namespace);
            let track_name = track_string(&key.track);
            for subscriber in &track.subscribers {
                let connected_seconds = now
                    .saturating_duration_since(subscriber.connected_at)
                    .as_secs();
                out.push(RelaySubscriberStats {
                    subscriber_id: subscriber_id(subscriber.session, subscriber.request),
                    namespace: namespace.clone(),
                    track: track_name.clone(),
                    connected_seconds,
                    pending_objects: subscriber.pending.objects.load(Ordering::Relaxed),
                    // Payload-only basis — the signaling
                    // `relay_track_pressure` compares this against
                    // 262_144 / 786_432 byte thresholds. Exclude the
                    // properties and fixed object overhead used for admission.
                    pending_payload_bytes: subscriber.pending.payload_bytes.load(Ordering::Relaxed),
                    slow_strikes: subscriber.slow_strikes.load(Ordering::Relaxed),
                    total_enqueued_objects: subscriber
                        .total_enqueued_objects
                        .load(Ordering::Relaxed),
                    dropped_delta: subscriber.dropped_delta.load(Ordering::Relaxed),
                    dropped_non_delta: subscriber.dropped_non_delta.load(Ordering::Relaxed),
                    slow_events: subscriber.slow_events.load(Ordering::Relaxed),
                    closed: subscriber.closed,
                });
            }
        }
        out
    }

    #[cfg(test)]
    pub(in crate::moqt) fn test_cumulative(&self) -> AggregateSums {
        self.aggregate_sums()
    }

    /// Process-wide cumulative sums of the per-track queue / slow
    /// counters. The wire contract documents these as relay-level
    /// counters — monotonic, from relay start, never reset.
    ///
    /// The accounting is duplicated on each `Track` (for the per-track
    /// /stats breakdown) and on the `Registry` (so the totals survive
    /// when a track is evicted under the `MAX_TRACKS` cap). Reads from
    /// `self.cumulative` directly so the values never decrease just
    /// because a track was reaped, and so the slow / drop / disconnect
    /// deltas that the signaling `RelayStatsWindow` consumes stay
    /// non-decreasing across evictions.
    pub(in crate::moqt) fn aggregate_sums(&self) -> AggregateSums {
        AggregateSums {
            total_enqueued_fanout_objects: self.cumulative.total_enqueued_fanout_objects,
            subscriber_queue_dropped_delta: self.cumulative.subscriber_queue_dropped_delta,
            subscriber_queue_dropped_non_delta: self.cumulative.subscriber_queue_dropped_non_delta,
            slow_subscribers: self.cumulative.slow_subscribers,
            slow_subscriber_disconnects: self.cumulative.slow_subscriber_disconnects,
            dropped_subscribers: self.cumulative.dropped_subscribers,
        }
    }
}

#[derive(Default, Clone, Copy)]
pub(in crate::moqt) struct AggregateSums {
    pub(in crate::moqt) total_enqueued_fanout_objects: u64,
    pub(in crate::moqt) subscriber_queue_dropped_delta: u64,
    pub(in crate::moqt) subscriber_queue_dropped_non_delta: u64,
    pub(in crate::moqt) slow_subscribers: u64,
    pub(in crate::moqt) slow_subscriber_disconnects: u64,
    /// Subscribers forcibly removed by the relay — currently the
    /// union of the byte-budget overflow and the delivery-channel
    /// closed paths in `Registry::ingest`. Distinct from
    /// `slow_subscriber_disconnects` in intent: the latter is the
    /// narrow "transition triggered by a slow event" count, while
    /// this is the broad "relay initiated the close" total that the
    /// web demo's `断开的观看者` column reads from
    /// `RelayStatsResponse.dropped_subscribers`.
    pub(in crate::moqt) dropped_subscribers: u64,
}

impl TrackCounters {
    /// Snapshot every counter into the wire-shaped struct. Reads use
    /// `Relaxed` because the values are monotonic and the consumer
    /// (`RelayTrackStats` projection in `Registry::track_stats`)
    /// treats them as a point-in-time observation, not a
    /// synchronising publish.
    fn snapshot(&self) -> RelayTrackCountersSnapshot {
        RelayTrackCountersSnapshot {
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
        }
    }
}

/// Plain (non-atomic) snapshot of `TrackCounters`. Mirrors the wire
/// fields used by `Registry::track_stats`. Cheap to clone and free of
/// atomics, so a caller holding a snapshot doesn't keep the backing
/// `Arc<TrackCounters>` alive.
#[derive(Default, Clone, Copy)]
struct RelayTrackCountersSnapshot {
    ingested_objects: u64,
    ingested_bytes: u64,
    fanout_objects: u64,
    fanout_bytes: u64,
    ingested_datagram_objects: u64,
    ingested_datagram_bytes: u64,
    fanout_datagram_objects: u64,
    fanout_datagram_send_failures: u64,
    fanout_stream_objects: u64,
    total_enqueued_fanout_objects: u64,
    subscriber_queue_dropped_delta: u64,
    subscriber_queue_dropped_non_delta: u64,
    slow_subscribers: u64,
}
