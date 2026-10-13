use crate::MediaCongestionState;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct SubscriberQoeReport {
    #[serde(flatten)]
    pub context: ReportContext,
    #[serde(flatten)]
    pub video: VideoQoe,
    #[serde(flatten)]
    pub audio: AudioQoe,
    #[serde(flatten)]
    pub relay: RelayPressure,
}

#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct ReportContext {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher_id: Option<String>,
    pub track: String,
}

#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct VideoQoe {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_frame_ms: Option<u64>,
    pub receive_kbps: f64,
    pub decode_fps: f64,
    pub paint_fps: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latency_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub receive_latency_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub receive_to_decode_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decode_latency_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paint_latency_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decode_to_paint_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub video_decode_gap_count: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub video_decode_max_gap_ms: Option<u64>,
    /// Times the receive reorder buffer advanced over a Location gap it could
    /// not fill. MOQT allows Object ID gaps, so this is not confirmed loss and
    /// is reported for diagnostics only, never as a decode gap.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub video_gap_skips: Option<u64>,
    pub decode_errors: u64,
    pub waiting_for_keyframe: bool,
}

#[derive(Clone, Debug, Default, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct AudioQoe {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audio_playout_queue_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audio_playout_latency_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub av_sync_skew_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub av_sync_corrections: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audio_jitter_underflow_frames: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audio_jitter_dropped_frames: Option<u64>,
}

#[derive(Clone, Debug, Default, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct RelayPressure {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay_track_dropped_delta: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay_track_slow_subscribers: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay_subscriber_queued_objects: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay_subscriber_queued_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay_subscriber_slow_strikes: Option<u64>,
}

#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct PublisherTelemetryReport {
    #[serde(flatten)]
    pub identity: PublisherIdentity,
    #[serde(flatten)]
    pub congestion: CongestionTelemetry,
    #[serde(flatten)]
    pub profile: ProfileTelemetry,
    #[serde(flatten)]
    pub send: SendTelemetry,
    #[serde(flatten)]
    pub transport: TransportTelemetry,
    #[serde(flatten)]
    pub relay: RelayTelemetry,
    #[serde(flatten)]
    pub qoe: QoeCounters,
}

#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct PublisherIdentity {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher_id: Option<String>,
    pub track: String,
    pub video_delta_transport_mode: String,
}

#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct CongestionTelemetry {
    pub congestion_state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub congestion_state_since_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub congestion_transition_count: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub congestion_candidate_state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub congestion_candidate_age_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_congestion_transition_from: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_congestion_transition_to: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_congestion_transition_dwell_ms: Option<u64>,
}

#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct ProfileTelemetry {
    pub video_profile: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile_age_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile_transition_count: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_profile_transition_from: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_profile_transition_to: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_profile_transition_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_profile_transition_dwell_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub healthy_recovery_score: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub healthy_recovery_age_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile_window_dropped_objects: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile_window_playback_gaps: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile_window_remote_adaptations: Option<u64>,
}

#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct SendTelemetry {
    pub send_kbps: f64,
    pub pending_objects: u64,
    pub pending_bytes: u64,
    pub max_pending_objects: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_write_ms: Option<f64>,
    pub write_p50_ms: f64,
    pub write_p95_ms: f64,
    pub max_write_ms: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_object_age_ms: Option<f64>,
    pub max_object_age_ms: f64,
    pub dropped_objects: u64,
    pub dropped_video_delta_objects: u64,
    pub decoder_queue_drops: u64,
    pub keyframe_requests_sent: u64,
    pub drop_reason_writer_missing: u64,
    pub drop_reason_pending_limit: u64,
    pub drop_reason_object_age: u64,
    pub drop_reason_writer_slow: u64,
    pub drop_reason_severe_congestion: u64,
    pub drop_reason_dependency: u64,
    pub drop_reason_encoder_queue: u64,
    pub drop_reason_decoder_queue: u64,
    pub datagram_preferred_objects: u64,
    pub datagram_fallback_objects: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub datagram_fallback_ratio: Option<f64>,
    pub stream_sent_objects: u64,
}

#[derive(Clone, Debug, Default, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct QoeCounters {
    pub qoe_reports_sent: u64,
    pub qoe_reports_received: u64,
    pub qoe_adaptation_requests_received: u64,
}

#[derive(Clone, Debug, Default, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct TransportTelemetry {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_frame_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub browser_rtt_ms: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub browser_downlink_mbps: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_transport_rtt_ms: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_transport_smoothed_rtt_ms: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_transport_min_rtt_ms: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_transport_estimated_send_rate_kbps: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_transport_datagrams_sent: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_transport_datagrams_received: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_transport_bytes_sent: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_transport_bytes_received: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_transport_packets_lost: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_transport_packets_sent_delta: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_transport_packets_lost_delta: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_transport_loss_per_mille: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_transport_pto_count_delta: Option<u64>,
}

#[derive(Clone, Debug, Default, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct RelayTelemetry {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay_track_dropped_delta: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay_track_slow_subscribers: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay_subscriber_queued_objects: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay_subscriber_queued_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay_subscriber_slow_strikes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_congestion_state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_congestion_source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_congestion_reason: Option<String>,
}

#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct AdaptationRequest {
    pub publisher_id: String,
    pub track: String,
    pub target_state: MediaCongestionState,
    pub source: String,
    pub reason: String,
    pub sample_count: u64,
    pub bad_sample_count: u64,
    pub severe_sample_count: u64,
    pub max_score: u32,
    pub avg_score: u32,
}
