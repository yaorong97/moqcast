use super::{qoe_controller::QoePressure, room_registry::RoomKey};
pub(super) use moqcast_core::protocol::{
    RelayStatsResponse as RelayStatsSnapshot, RelaySubscriberStats as RelaySubscriberStatsSnapshot,
    RelayTrackStats as RelayTrackStatsSnapshot,
};
use moqcast_core::MediaCongestionState;

pub(super) const RELAY_DATAGRAM_FAILURE_CONGESTED_RATIO: f64 = 0.10;
pub(super) const RELAY_DATAGRAM_FAILURE_SEVERE_RATIO: f64 = 0.25;
pub(super) const RELAY_STREAM_FALLBACK_CONGESTED_RATIO: f64 = 0.50;
pub(super) const RELAY_STREAM_FALLBACK_MIN_DATAGRAM_INGEST: u64 = 30;

#[derive(Clone)]
pub(super) struct RelayPressureConfig {
    pub(super) url: String,
    pub(super) client: reqwest::Client,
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
    track: &RelayTrackStatsSnapshot,
    subscribers: &[&RelaySubscriberStatsSnapshot],
) -> QoePressure {
    match relay_transport_state(track, subscribers) {
        MediaCongestionState::Normal | MediaCongestionState::Guarded => QoePressure::Normal,
        MediaCongestionState::Congested => QoePressure::Congested,
        MediaCongestionState::Severe => QoePressure::Severe,
    }
}

pub(super) fn relay_transport_state(
    track: &RelayTrackStatsSnapshot,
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
    let datagram_attempts = track.fanout_datagram_objects + track.fanout_datagram_send_failures;
    let datagram_failure_ratio = ratio(
        track.fanout_datagram_send_failures,
        datagram_attempts.max(1),
    );
    let fanout_delivery = track.fanout_datagram_objects + track.fanout_stream_objects;
    let stream_fallback_ratio = ratio(track.fanout_stream_objects, fanout_delivery.max(1));
    if track.slow_subscribers >= 8
        || queued_objects >= 48
        || queued_bytes >= 786_432
        || slow_strikes >= 8
        || (datagram_attempts >= RELAY_STREAM_FALLBACK_MIN_DATAGRAM_INGEST
            && datagram_failure_ratio >= RELAY_DATAGRAM_FAILURE_SEVERE_RATIO)
    {
        return MediaCongestionState::Severe;
    }
    if track.slow_subscribers > 0
        || queued_objects >= 16
        || queued_bytes >= 262_144
        || slow_strikes > 0
        || (datagram_attempts >= RELAY_STREAM_FALLBACK_MIN_DATAGRAM_INGEST
            && datagram_failure_ratio >= RELAY_DATAGRAM_FAILURE_CONGESTED_RATIO)
        || (track.ingested_datagram_objects >= RELAY_STREAM_FALLBACK_MIN_DATAGRAM_INGEST
            && stream_fallback_ratio >= RELAY_STREAM_FALLBACK_CONGESTED_RATIO)
    {
        return MediaCongestionState::Congested;
    }
    if datagram_attempts >= RELAY_STREAM_FALLBACK_MIN_DATAGRAM_INGEST
        || track.ingested_datagram_objects >= RELAY_STREAM_FALLBACK_MIN_DATAGRAM_INGEST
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
