use super::{qoe_controller::QoePressure, room_registry::RoomKey};
pub(super) use moqcast_core::protocol::{
    RelayStatsResponse as RelayStatsSnapshot, RelaySubscriberStats as RelaySubscriberStatsSnapshot,
    RelayTrackStats as RelayTrackStatsSnapshot,
};
use moqcast_core::MediaCongestionState;
use std::collections::HashMap;

pub(super) const RELAY_DATAGRAM_FAILURE_CONGESTED_RATIO: f64 = 0.10;
pub(super) const RELAY_DATAGRAM_FAILURE_SEVERE_RATIO: f64 = 0.25;
pub(super) const RELAY_STREAM_FALLBACK_CONGESTED_RATIO: f64 = 0.50;
pub(super) const RELAY_STREAM_FALLBACK_MIN_DATAGRAM_INGEST: u64 = 30;

#[derive(Clone)]
pub(super) struct RelayPressureConfig {
    pub(super) url: String,
    pub(super) client: reqwest::Client,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(super) struct RelayTrackKey {
    namespace: String,
    track: String,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) struct RelayTrackPressureSample {
    pub(super) slow_subscribers: u64,
    pub(super) ingested_datagram_objects: u64,
    pub(super) fanout_datagram_objects: u64,
    pub(super) fanout_datagram_send_failures: u64,
    pub(super) fanout_stream_objects: u64,
}

#[derive(Default)]
pub(super) struct RelayStatsWindow {
    previous: HashMap<RelayTrackKey, RelayTrackPressureSample>,
}

#[derive(Default)]
pub(super) struct RelayPressureSnapshot {
    tracks: HashMap<RelayTrackKey, RelayTrackPressureSample>,
}

impl RelayStatsWindow {
    pub(super) fn observe(&mut self, snapshot: &RelayStatsSnapshot) -> RelayPressureSnapshot {
        let current = snapshot
            .track_stats
            .iter()
            .map(|track| {
                (
                    RelayTrackKey::from(track),
                    RelayTrackPressureSample::from(track),
                )
            })
            .collect::<HashMap<_, _>>();
        let tracks = current
            .iter()
            .map(|(key, counters)| {
                let sample = self
                    .previous
                    .get(key)
                    .map_or_else(RelayTrackPressureSample::default, |previous| {
                        counters.delta_since(*previous)
                    });
                (key.clone(), sample)
            })
            .collect();
        self.previous = current;
        RelayPressureSnapshot { tracks }
    }
}

impl RelayPressureSnapshot {
    pub(super) fn track(&self, namespace: &str, track: &str) -> RelayTrackPressureSample {
        self.tracks
            .get(&RelayTrackKey {
                namespace: namespace.to_string(),
                track: track.to_string(),
            })
            .copied()
            .unwrap_or_default()
    }
}

impl From<&RelayTrackStatsSnapshot> for RelayTrackKey {
    fn from(track: &RelayTrackStatsSnapshot) -> Self {
        Self {
            namespace: track.namespace.clone(),
            track: track.track.clone(),
        }
    }
}

impl From<&RelayTrackStatsSnapshot> for RelayTrackPressureSample {
    fn from(track: &RelayTrackStatsSnapshot) -> Self {
        Self {
            slow_subscribers: track.slow_subscribers,
            ingested_datagram_objects: track.ingested_datagram_objects,
            fanout_datagram_objects: track.fanout_datagram_objects,
            fanout_datagram_send_failures: track.fanout_datagram_send_failures,
            fanout_stream_objects: track.fanout_stream_objects,
        }
    }
}

impl RelayTrackPressureSample {
    fn delta_since(self, previous: Self) -> Self {
        Self {
            slow_subscribers: counter_delta(self.slow_subscribers, previous.slow_subscribers),
            ingested_datagram_objects: counter_delta(
                self.ingested_datagram_objects,
                previous.ingested_datagram_objects,
            ),
            fanout_datagram_objects: counter_delta(
                self.fanout_datagram_objects,
                previous.fanout_datagram_objects,
            ),
            fanout_datagram_send_failures: counter_delta(
                self.fanout_datagram_send_failures,
                previous.fanout_datagram_send_failures,
            ),
            fanout_stream_objects: counter_delta(
                self.fanout_stream_objects,
                previous.fanout_stream_objects,
            ),
        }
    }
}

pub(super) fn room_for_relay_namespace(namespace: &str) -> Option<(RoomKey, String)> {
    let parts = namespace.split('/').collect::<Vec<_>>();
    if parts.len() != 6 {
        return None;
    }
    if parts[0] != "tenant" || parts[2] != "room" || parts[4] != "publisher" {
        return None;
    }
    Some((
        RoomKey {
            tenant_id: parts[1].to_string(),
            room_id: parts[3].to_string(),
        },
        parts[5].to_string(),
    ))
}

pub(super) fn relay_track_pressure(
    sample: &RelayTrackPressureSample,
    subscribers: &[&RelaySubscriberStatsSnapshot],
) -> QoePressure {
    match relay_transport_state(sample, subscribers) {
        MediaCongestionState::Normal | MediaCongestionState::Guarded => QoePressure::Normal,
        MediaCongestionState::Congested => QoePressure::Congested,
        MediaCongestionState::Severe => QoePressure::Severe,
    }
}

pub(super) fn relay_transport_state(
    sample: &RelayTrackPressureSample,
    subscribers: &[&RelaySubscriberStatsSnapshot],
) -> MediaCongestionState {
    let queued_objects = subscribers
        .iter()
        .map(|subscriber| subscriber.queued_objects)
        .sum::<u64>();
    let queued_bytes = subscribers
        .iter()
        .map(|subscriber| subscriber.queued_bytes)
        .sum::<u64>();
    let slow_strikes = subscribers
        .iter()
        .map(|subscriber| subscriber.slow_strikes)
        .sum::<u32>();
    let datagram_attempts = sample.fanout_datagram_objects + sample.fanout_datagram_send_failures;
    let datagram_failure_ratio = ratio(
        sample.fanout_datagram_send_failures,
        datagram_attempts.max(1),
    );
    let fanout_delivery = sample.fanout_datagram_objects + sample.fanout_stream_objects;
    let stream_fallback_ratio = ratio(sample.fanout_stream_objects, fanout_delivery.max(1));
    if sample.slow_subscribers >= 8
        || queued_objects >= 48
        || queued_bytes >= 786_432
        || slow_strikes >= 8
        || (datagram_attempts >= RELAY_STREAM_FALLBACK_MIN_DATAGRAM_INGEST
            && datagram_failure_ratio >= RELAY_DATAGRAM_FAILURE_SEVERE_RATIO)
    {
        return MediaCongestionState::Severe;
    }
    if sample.slow_subscribers > 0
        || queued_objects >= 16
        || queued_bytes >= 262_144
        || slow_strikes > 0
        || (datagram_attempts >= RELAY_STREAM_FALLBACK_MIN_DATAGRAM_INGEST
            && datagram_failure_ratio >= RELAY_DATAGRAM_FAILURE_CONGESTED_RATIO)
        || (sample.ingested_datagram_objects >= RELAY_STREAM_FALLBACK_MIN_DATAGRAM_INGEST
            && stream_fallback_ratio >= RELAY_STREAM_FALLBACK_CONGESTED_RATIO)
    {
        return MediaCongestionState::Congested;
    }
    if datagram_attempts >= RELAY_STREAM_FALLBACK_MIN_DATAGRAM_INGEST
        || sample.ingested_datagram_objects >= RELAY_STREAM_FALLBACK_MIN_DATAGRAM_INGEST
    {
        return MediaCongestionState::Guarded;
    }
    MediaCongestionState::Normal
}

pub(super) fn ratio(numerator: u64, denominator: u64) -> f64 {
    if denominator == 0 {
        return 0.0;
    }
    numerator as f64 / denominator as f64
}

fn counter_delta(current: u64, previous: u64) -> u64 {
    if current >= previous {
        current - previous
    } else {
        current
    }
}
