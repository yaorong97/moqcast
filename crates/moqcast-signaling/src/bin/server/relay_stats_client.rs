use super::{QoePressure, RoomKey};
use serde::Deserialize;

pub(super) const RELAY_DATAGRAM_FAILURE_CONGESTED_RATIO: f64 = 0.10;
pub(super) const RELAY_DATAGRAM_FAILURE_SEVERE_RATIO: f64 = 0.25;
pub(super) const RELAY_STREAM_FALLBACK_CONGESTED_RATIO: f64 = 0.50;
pub(super) const RELAY_STREAM_FALLBACK_MIN_DATAGRAM_INGEST: u64 = 30;

#[derive(Clone)]
pub(super) struct RelayPressureConfig {
    pub(super) url: String,
    pub(super) client: reqwest::Client,
}

#[derive(Clone, Debug, Deserialize)]
#[allow(dead_code)]
pub(super) struct RelayStatsSnapshot {
    pub(super) active_publishers: u64,
    pub(super) active_subscribers: u64,
    pub(super) ingested_objects: u64,
    pub(super) ingested_bytes: u64,
    pub(super) fanout_objects: u64,
    pub(super) fanout_bytes: u64,
    pub(super) slow_subscribers: u64,
    pub(super) slow_subscriber_disconnects: u64,
    #[serde(default)]
    pub(super) ingested_datagram_objects: u64,
    #[serde(default)]
    pub(super) ingested_datagram_bytes: u64,
    #[serde(default)]
    pub(super) fanout_datagram_objects: u64,
    #[serde(default)]
    pub(super) fanout_datagram_send_failures: u64,
    #[serde(default)]
    pub(super) fanout_stream_objects: u64,
    pub(super) track_stats: Vec<RelayTrackStatsSnapshot>,
    pub(super) subscriber_stats: Vec<RelaySubscriberStatsSnapshot>,
}

#[derive(Clone, Debug, Deserialize)]
#[allow(dead_code)]
pub(super) struct RelayTrackStatsSnapshot {
    pub(super) namespace: String,
    pub(super) track: String,
    pub(super) ingested_objects: u64,
    pub(super) ingested_bytes: u64,
    pub(super) fanout_objects: u64,
    pub(super) fanout_bytes: u64,
    pub(super) slow_subscribers: u64,
    #[serde(default)]
    pub(super) ingested_datagram_objects: u64,
    #[serde(default)]
    pub(super) ingested_datagram_bytes: u64,
    #[serde(default)]
    pub(super) fanout_datagram_objects: u64,
    #[serde(default)]
    pub(super) fanout_datagram_send_failures: u64,
    #[serde(default)]
    pub(super) fanout_stream_objects: u64,
}

#[derive(Clone, Debug, Deserialize)]
pub(super) struct RelaySubscriberStatsSnapshot {
    pub(super) namespace: String,
    pub(super) track: String,
    pub(super) queued_objects: usize,
    pub(super) queued_bytes: usize,
    pub(super) slow_strikes: u32,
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
    let queued_objects = subscribers
        .iter()
        .map(|subscriber| subscriber.queued_objects)
        .sum::<usize>();
    let queued_bytes = subscribers
        .iter()
        .map(|subscriber| subscriber.queued_bytes)
        .sum::<usize>();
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
        return QoePressure::Severe;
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
        return QoePressure::Congested;
    }
    QoePressure::Normal
}

pub(super) fn ratio(numerator: u64, denominator: u64) -> f64 {
    if denominator == 0 {
        return 0.0;
    }
    numerator as f64 / denominator as f64
}
