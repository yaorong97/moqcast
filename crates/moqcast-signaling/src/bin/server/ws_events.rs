use super::RoomKey;
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize)]
#[serde(tag = "type")]
pub(super) enum SignalingClientEvent {
    #[serde(rename = "track.published")]
    TrackPublished { track: TrackCatalogEntry },
    #[serde(rename = "track.unpublished")]
    TrackUnpublished { track: TrackCatalogEntry },
    #[serde(rename = "video.keyframe.request")]
    VideoKeyframeRequest {
        track: String,
        publisher_id: Option<String>,
    },
    #[serde(rename = "subscriber.qoe.report")]
    SubscriberQoeReport(SubscriberQoeReport),
    #[serde(rename = "publisher.telemetry.report")]
    PublisherTelemetryReport(PublisherTelemetryReport),
    #[serde(other)]
    Other,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct TrackCatalogEntry {
    pub(super) namespace: NamespaceValue,
    pub(super) track: String,
    pub(super) kind: String,
    pub(super) codec: String,
    pub(super) width: Option<u32>,
    pub(super) height: Option<u32>,
    pub(super) fps: Option<u32>,
    pub(super) bitrate_bps: Option<u32>,
}

#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub(super) struct NamespaceValue {
    pub(super) tenant_id: String,
    pub(super) room_id: String,
    pub(super) publisher_id: String,
}

#[derive(Debug, Deserialize)]
pub(super) struct SubscriberQoeReport {
    #[serde(flatten)]
    pub(super) context: ReportContext,
    #[serde(flatten)]
    pub(super) video: VideoQoe,
    #[serde(flatten)]
    pub(super) audio: AudioQoe,
    #[serde(flatten)]
    pub(super) relay: RelayPressure,
}

#[derive(Debug, Deserialize)]
pub(super) struct ReportContext {
    pub(super) session_id: Option<String>,
    pub(super) publisher_id: Option<String>,
    pub(super) track: String,
}

#[derive(Debug, Deserialize)]
pub(super) struct VideoQoe {
    pub(super) first_frame_ms: Option<u64>,
    pub(super) receive_kbps: f64,
    pub(super) decode_fps: f64,
    pub(super) paint_fps: f64,
    pub(super) latency_ms: Option<u64>,
    pub(super) receive_latency_ms: Option<u64>,
    pub(super) decode_latency_ms: Option<u64>,
    pub(super) paint_latency_ms: Option<u64>,
    pub(super) video_decode_gap_count: Option<u64>,
    pub(super) video_decode_max_gap_ms: Option<u64>,
    pub(super) decode_errors: u64,
    pub(super) waiting_for_keyframe: bool,
}

#[derive(Debug, Deserialize)]
pub(super) struct AudioQoe {
    pub(super) audio_playout_queue_ms: Option<u64>,
    pub(super) audio_playout_latency_ms: Option<u64>,
    pub(super) av_sync_skew_ms: Option<i64>,
    pub(super) av_sync_corrections: Option<u64>,
    pub(super) audio_jitter_underflow_frames: Option<u64>,
    pub(super) audio_jitter_dropped_frames: Option<u64>,
}

#[derive(Debug, Deserialize)]
pub(super) struct RelayPressure {
    pub(super) relay_track_dropped_delta: Option<u64>,
    pub(super) relay_track_slow_subscribers: Option<u64>,
    pub(super) relay_subscriber_queued_objects: Option<u64>,
    pub(super) relay_subscriber_queued_bytes: Option<u64>,
    pub(super) relay_subscriber_slow_strikes: Option<u64>,
}

#[derive(Debug, Deserialize)]
pub(super) struct PublisherTelemetryReport {
    #[serde(flatten)]
    pub(super) identity: PublisherIdentity,
    #[serde(flatten)]
    pub(super) congestion: CongestionTelemetry,
    #[serde(flatten)]
    pub(super) profile: ProfileTelemetry,
    #[serde(flatten)]
    pub(super) send: SendTelemetry,
    #[serde(flatten)]
    pub(super) transport: TransportTelemetry,
    #[serde(flatten)]
    pub(super) relay: RelayTelemetry,
    #[serde(flatten)]
    pub(super) qoe: QoeCounters,
}

#[derive(Debug, Deserialize)]
pub(super) struct PublisherIdentity {
    pub(super) session_id: Option<String>,
    pub(super) publisher_id: Option<String>,
    pub(super) track: String,
    pub(super) video_delta_transport_mode: String,
}

#[derive(Debug, Deserialize)]
pub(super) struct CongestionTelemetry {
    pub(super) congestion_state: String,
    pub(super) congestion_state_since_ms: Option<u64>,
    pub(super) congestion_transition_count: Option<u64>,
    pub(super) congestion_candidate_state: Option<String>,
    pub(super) congestion_candidate_age_ms: Option<u64>,
    pub(super) last_congestion_transition_from: Option<String>,
    pub(super) last_congestion_transition_to: Option<String>,
    pub(super) last_congestion_transition_dwell_ms: Option<u64>,
}

#[derive(Debug, Deserialize)]
pub(super) struct ProfileTelemetry {
    pub(super) video_profile: String,
    pub(super) profile_age_ms: Option<u64>,
    pub(super) profile_transition_count: Option<u64>,
    pub(super) last_profile_transition_from: Option<String>,
    pub(super) last_profile_transition_to: Option<String>,
    pub(super) last_profile_transition_reason: Option<String>,
    pub(super) last_profile_transition_dwell_ms: Option<u64>,
    pub(super) healthy_recovery_score: Option<u64>,
    pub(super) healthy_recovery_age_ms: Option<u64>,
    pub(super) profile_window_dropped_objects: Option<u64>,
    pub(super) profile_window_playback_gaps: Option<u64>,
    pub(super) profile_window_remote_adaptations: Option<u64>,
}

#[derive(Debug, Deserialize)]
pub(super) struct SendTelemetry {
    pub(super) send_kbps: f64,
    pub(super) pending_objects: usize,
    pub(super) pending_bytes: usize,
    pub(super) max_pending_objects: usize,
    pub(super) last_write_ms: Option<f64>,
    pub(super) write_p50_ms: f64,
    pub(super) write_p95_ms: f64,
    pub(super) max_write_ms: f64,
    pub(super) last_object_age_ms: Option<f64>,
    pub(super) max_object_age_ms: f64,
    pub(super) dropped_objects: u64,
    pub(super) dropped_video_delta_objects: u64,
    pub(super) drop_reason_writer_missing: u64,
    pub(super) drop_reason_pending_limit: u64,
    pub(super) drop_reason_object_age: u64,
    pub(super) drop_reason_writer_slow: u64,
    #[serde(default)]
    pub(super) drop_reason_severe_congestion: u64,
    #[serde(default)]
    pub(super) drop_reason_dependency: u64,
    pub(super) datagram_preferred_objects: u64,
    pub(super) datagram_fallback_objects: u64,
    pub(super) datagram_fallback_ratio: Option<f64>,
    pub(super) stream_sent_objects: u64,
}

#[derive(Debug, Deserialize)]
pub(super) struct QoeCounters {
    pub(super) qoe_reports_sent: u64,
    pub(super) qoe_reports_received: u64,
    pub(super) qoe_adaptation_requests_received: u64,
}

#[derive(Debug, Deserialize)]
pub(super) struct TransportTelemetry {
    pub(super) first_frame_ms: Option<u64>,
    pub(super) browser_rtt_ms: Option<f64>,
    pub(super) browser_downlink_mbps: Option<f64>,
    pub(super) media_transport_rtt_ms: Option<f64>,
    pub(super) media_transport_smoothed_rtt_ms: Option<f64>,
    pub(super) media_transport_min_rtt_ms: Option<f64>,
    pub(super) media_transport_estimated_send_rate_kbps: Option<f64>,
    pub(super) media_transport_datagrams_sent: Option<u64>,
    pub(super) media_transport_datagrams_received: Option<u64>,
    pub(super) media_transport_bytes_sent: Option<u64>,
    pub(super) media_transport_bytes_received: Option<u64>,
    pub(super) media_transport_packets_lost: Option<u64>,
    pub(super) media_transport_packets_sent_delta: Option<u64>,
    pub(super) media_transport_packets_lost_delta: Option<u64>,
    pub(super) media_transport_loss_per_mille: Option<f64>,
    pub(super) media_transport_pto_count_delta: Option<u64>,
}

#[derive(Debug, Deserialize)]
pub(super) struct RelayTelemetry {
    pub(super) relay_track_dropped_delta: Option<u64>,
    pub(super) relay_track_slow_subscribers: Option<u64>,
    pub(super) relay_subscriber_queued_objects: Option<u64>,
    pub(super) relay_subscriber_queued_bytes: Option<u64>,
    pub(super) relay_subscriber_slow_strikes: Option<u64>,
    pub(super) remote_congestion_state: Option<String>,
    pub(super) remote_congestion_source: Option<String>,
    pub(super) remote_congestion_reason: Option<String>,
}

#[derive(Debug, Serialize)]
pub(super) struct AdaptationRequest {
    #[serde(rename = "type")]
    pub(super) event_type: &'static str,
    pub(super) publisher_id: String,
    pub(super) track: String,
    pub(super) target_state: &'static str,
    pub(super) source: &'static str,
    pub(super) reason: &'static str,
    pub(super) sample_count: usize,
    pub(super) bad_sample_count: usize,
    pub(super) severe_sample_count: usize,
    pub(super) max_score: u32,
    pub(super) avg_score: u32,
}

#[derive(Clone, Debug)]
pub(super) struct SignalingEnvelope {
    pub(super) room: RoomKey,
    pub(super) target_publisher_id: Option<String>,
    pub(super) text: String,
}

#[derive(Debug, Deserialize)]
pub(super) struct WsQuery {
    pub(super) session_id: Option<String>,
    pub(super) token: Option<String>,
}

#[derive(Clone, Debug)]
pub(super) struct ConnectionInfo {
    pub(super) room: RoomKey,
    pub(super) role: Option<String>,
    pub(super) publisher_id: Option<String>,
    pub(super) session_id: Option<String>,
}

#[derive(Serialize)]
pub(super) struct RoomSnapshot {
    #[serde(rename = "type")]
    pub(super) event_type: &'static str,
    pub(super) tracks: Vec<TrackCatalogEntry>,
}

#[derive(Serialize)]
pub(super) struct TrackUnpublishedEvent {
    #[serde(rename = "type")]
    pub(super) event_type: &'static str,
    pub(super) track: TrackCatalogEntry,
}

#[derive(Serialize)]
pub(super) struct SessionClosedEvent {
    #[serde(rename = "type")]
    pub(super) event_type: &'static str,
    pub(super) session_id: String,
    pub(super) role: String,
}
