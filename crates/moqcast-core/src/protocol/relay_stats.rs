use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct RelayStatsResponse {
    pub schema_version: u16,
    pub publisher_connections: u64,
    pub subscriber_connections: u64,
    pub active_publishers: u64,
    pub active_subscribers: u64,
    pub ingested_objects: u64,
    pub ingested_bytes: u64,
    pub fanout_objects: u64,
    pub fanout_bytes: u64,
    pub replay_objects: u64,
    pub replay_bytes: u64,
    pub dropped_subscribers: u64,
    pub total_enqueued_fanout_objects: u64,
    pub subscriber_queue_dropped_delta: u64,
    pub subscriber_queue_dropped_non_delta: u64,
    pub slow_subscribers: u64,
    pub slow_subscriber_disconnects: u64,
    pub ingested_datagram_objects: u64,
    pub ingested_datagram_bytes: u64,
    pub fanout_datagram_objects: u64,
    pub fanout_datagram_send_failures: u64,
    pub fanout_stream_objects: u64,
    pub replay_groups: Vec<RelayReplayGroupStats>,
    pub track_stats: Vec<RelayTrackStats>,
    pub subscriber_stats: Vec<RelaySubscriberStats>,
}

#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct RelayReplayGroupStats {
    pub namespace: String,
    pub track: String,
    pub group_id: u64,
    pub objects: u64,
    pub payload_bytes: u64,
}

#[derive(Clone, Debug, Default, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct RelayTrackStats {
    pub namespace: String,
    pub track: String,
    pub ingested_objects: u64,
    pub ingested_bytes: u64,
    pub fanout_objects: u64,
    pub fanout_bytes: u64,
    pub total_enqueued_fanout_objects: u64,
    pub subscriber_queue_dropped_delta: u64,
    pub subscriber_queue_dropped_non_delta: u64,
    pub slow_subscribers: u64,
    pub ingested_datagram_objects: u64,
    pub ingested_datagram_bytes: u64,
    pub fanout_datagram_objects: u64,
    pub fanout_datagram_send_failures: u64,
    pub fanout_stream_objects: u64,
}

#[derive(Clone, Debug, Default, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct RelaySubscriberStats {
    pub subscriber_id: u64,
    pub namespace: String,
    pub track: String,
    pub connected_seconds: u64,
    pub pending_objects: u64,
    pub pending_payload_bytes: u64,
    pub slow_strikes: u32,
    pub total_enqueued_objects: u64,
    pub dropped_delta: u64,
    pub dropped_non_delta: u64,
    pub slow_events: u64,
    pub closed: bool,
}

// The v1 slow_strikes field encodes current queue pressure. Its values match
// the existing > 0 and >= 8 thresholds, independent of the stats polling rate.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u32)]
pub enum RelayQueuePressure {
    Normal = 0,
    Congested = 1,
    Severe = 8,
}

impl RelayQueuePressure {
    pub fn from_metrics(objects: u64, payload_bytes: u64, slow_strikes: u64) -> Self {
        if objects >= 48 || payload_bytes >= 786_432 || slow_strikes >= Self::Severe as u64 {
            Self::Severe
        } else if objects >= 16 || payload_bytes >= 262_144 || slow_strikes > 0 {
            Self::Congested
        } else {
            Self::Normal
        }
    }
}

impl RelaySubscriberStats {
    pub fn queue_pressure(&self) -> RelayQueuePressure {
        RelayQueuePressure::from_metrics(
            self.pending_objects,
            self.pending_payload_bytes,
            self.slow_strikes.into(),
        )
    }
}
