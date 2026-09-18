//! Platform-neutral native MoqCast client primitives.
//!
//! Platform shells own capture, encoding, decoding, rendering, and lifecycle.
//! This crate owns signaling session creation and the MOQT media protocol over
//! WebTransport, so Android and Linux do not duplicate it.

use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use moqcast_core::{
    AudioCodecCapability, ClientCapabilities, CreateSessionRequest, CreateSessionResponse,
    MediaCongestionDecision, MediaCongestionPolicy, MediaCongestionSignals, MediaCongestionState,
    MediaCongestionTracker, MediaObjectHeader, MediaObjectTiming, MediaRateControlMode,
    MediaRateController, MediaRateEstimate, MediaRateObservation, MediaRatePolicy,
    MediaRateTransportSignals, MediaTransportSignals, Namespace, ObjectPriority, PayloadKind,
    RoomId, SessionRole, TrackName, UserId, VideoCodecCapability, CURRENT_MEDIA_PROTOCOL,
    ENCODED_FRAME_OBJECT_FORMAT, MOQ_DRAFT_VERSION,
};
use moqcast_transport::{moqt, MediaObject};
use reqwest::Url;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::mpsc;
use tokio_tungstenite::{
    tungstenite::protocol::Message as WebSocketMessage, MaybeTlsStream, WebSocketStream,
};
use wtransport::{
    endpoint::endpoint_side::Client as EndpointClient, ClientConfig, Connection, Endpoint,
};

const RECEIVE_CHANNEL_CAPACITY: usize = 128;
pub const MCA1_AUDIO_PAYLOAD_HEADER_LEN: usize = 8;
fn object_age_ms(capture_timestamp_us: u64) -> u64 {
    if capture_timestamp_us == 0 {
        return 0;
    }
    let now_us = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_micros() as u64)
        .unwrap_or(capture_timestamp_us);
    now_us.saturating_sub(capture_timestamp_us) / 1_000
}

fn packet_loss_per_mille(previous: Option<(u64, u64)>, sent: u64, lost: u64) -> Option<u16> {
    previous.and_then(|(previous_sent, previous_lost)| {
        let sent_delta = sent.saturating_sub(previous_sent);
        let lost_delta = lost.saturating_sub(previous_lost);
        (sent_delta > 0).then(|| (lost_delta.saturating_mul(1_000) / sent_delta).min(1_000) as u16)
    })
}

fn percentile_ms(values: &[u64], quantile: f64) -> u64 {
    if values.is_empty() {
        return 0;
    }
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    let index = ((sorted.len() as f64 * quantile).ceil() as usize)
        .saturating_sub(1)
        .min(sorted.len() - 1);
    sorted[index]
}

#[derive(Debug, Clone)]
pub struct SessionRequest {
    pub role: SessionRole,
    pub tenant_id: String,
    pub room_id: String,
    pub user_id: String,
    pub target_publisher_id: Option<String>,
    pub capabilities: ClientCapabilities,
}

impl SessionRequest {
    pub fn into_wire(self) -> CreateSessionRequest {
        CreateSessionRequest {
            schema_version: moqcast_core::PROTOCOL_SCHEMA_VERSION,
            role: self.role,
            tenant_id: self.tenant_id,
            room_id: RoomId(self.room_id),
            user_id: UserId(self.user_id),
            target_publisher_id: self.target_publisher_id.map(UserId),
            capabilities: self.capabilities,
        }
    }
}

#[derive(Debug, Clone)]
pub struct NativeClientConfig {
    pub signaling_url: Url,
    /// Only use for the local Relay self-signed certificate.
    pub allow_insecure_certificate: bool,
}

impl NativeClientConfig {
    pub fn new(signaling_url: Url) -> Self {
        Self {
            signaling_url,
            allow_insecure_certificate: false,
        }
    }
}

pub struct NativeClient {
    http: reqwest::Client,
    config: NativeClientConfig,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativePublisherSessionConfig {
    pub tenant_id: String,
    pub room_id: String,
    pub user_id: String,
    pub video_profiles: Vec<NativeVideoProfile>,
    pub audio_profiles: Vec<NativeAudioProfile>,
    pub sender_controller: NativeSenderControllerConfig,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum VideoDeltaTransportMode {
    #[default]
    StreamFirst,
    DatagramFirst,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NativeSenderControllerConfig {
    pub video_delta_transport_mode: VideoDeltaTransportMode,
}

impl Default for NativeSenderControllerConfig {
    fn default() -> Self {
        Self {
            video_delta_transport_mode: VideoDeltaTransportMode::StreamFirst,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NativeSenderControllerDecision {
    pub prefer_datagram: bool,
    pub fallback_to_stream: bool,
    pub congestion: MediaCongestionDecision,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NativeSenderController {
    config: NativeSenderControllerConfig,
    policy: MediaCongestionPolicy,
}

impl NativeSenderController {
    pub fn new(config: NativeSenderControllerConfig) -> Self {
        Self::with_policy(config, MediaCongestionPolicy::default())
    }

    /// Uses the policy negotiated by Signaling so native applications do not
    /// copy media congestion thresholds into every platform shell.
    pub fn with_policy(
        config: NativeSenderControllerConfig,
        policy: MediaCongestionPolicy,
    ) -> Self {
        Self { config, policy }
    }

    pub fn decide(
        &self,
        priority: ObjectPriority,
        payload_kind: PayloadKind,
        payload_bytes: usize,
        max_datagram_size: usize,
    ) -> NativeSenderControllerDecision {
        self.decide_with_congestion(
            priority,
            payload_kind,
            payload_bytes,
            max_datagram_size,
            MediaCongestionSignals {
                write_p95_ms: 0,
                pending_objects: 0,
                oldest_object_age_ms: 0,
            },
        )
    }

    pub fn decide_with_congestion(
        &self,
        priority: ObjectPriority,
        payload_kind: PayloadKind,
        payload_bytes: usize,
        max_datagram_size: usize,
        signals: MediaCongestionSignals,
    ) -> NativeSenderControllerDecision {
        let congestion = self.policy.decide(signals);
        let prefer_datagram = payload_kind == PayloadKind::EncodedAudioBatch
            || (priority == ObjectPriority::VideoDelta
                && self.config.video_delta_transport_mode
                    == VideoDeltaTransportMode::DatagramFirst);
        NativeSenderControllerDecision {
            prefer_datagram,
            fallback_to_stream: prefer_datagram && payload_bytes > max_datagram_size,
            congestion,
        }
    }

    pub fn congestion_decision(&self, signals: MediaCongestionSignals) -> MediaCongestionDecision {
        self.policy.decide(signals)
    }

    pub fn congestion_decision_with_transport(
        &self,
        signals: MediaCongestionSignals,
        transport: MediaTransportSignals,
    ) -> MediaCongestionDecision {
        self.policy.decide_with_transport(signals, transport)
    }

    pub fn policy(&self) -> MediaCongestionPolicy {
        self.policy
    }

    pub fn observe_congestion(
        &self,
        tracker: &mut MediaCongestionTracker,
        now_ms: u64,
        signals: MediaCongestionSignals,
        transport: MediaTransportSignals,
    ) -> moqcast_core::MediaCongestionUpdate {
        tracker.observe(&self.policy, now_ms, signals, transport)
    }

    fn decide_with_media_decision(
        &self,
        priority: ObjectPriority,
        payload_kind: PayloadKind,
        payload_bytes: usize,
        max_datagram_size: usize,
        congestion: MediaCongestionDecision,
    ) -> NativeSenderControllerDecision {
        let prefer_datagram = payload_kind == PayloadKind::EncodedAudioBatch
            || (priority == ObjectPriority::VideoDelta
                && self.config.video_delta_transport_mode
                    == VideoDeltaTransportMode::DatagramFirst);
        NativeSenderControllerDecision {
            prefer_datagram,
            fallback_to_stream: prefer_datagram && payload_bytes > max_datagram_size,
            congestion,
        }
    }
}

pub type NativeCongestionState = MediaCongestionState;
pub type NativeCongestionTracker = MediaCongestionTracker;

#[derive(Debug, Clone, Deserialize, PartialEq, Eq, Serialize)]
pub struct NativeKeyframeRequest {
    pub publisher_id: Option<String>,
    pub track: String,
    pub reason: Option<String>,
    pub requested_by: Option<String>,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq, Serialize)]
pub struct NativeAdaptationRequest {
    pub publisher_id: String,
    pub track: String,
    pub target_state: NativeCongestionState,
    pub source: Option<String>,
    pub reason: String,
    pub sample_count: usize,
    pub bad_sample_count: usize,
    pub severe_sample_count: usize,
    pub max_score: Option<u32>,
    pub avg_score: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NativePublisherControlEvent {
    KeyframeRequest(NativeKeyframeRequest),
    AdaptationRequest(NativeAdaptationRequest),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NativeSignalingEvent {
    RoomSnapshot(Vec<TrackCatalogEntry>),
    TrackPublished(TrackCatalogEntry),
    TrackUnpublished(TrackCatalogEntry),
    SessionClosed { session_id: String, role: String },
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type")]
enum SignalingEventWire {
    #[serde(rename = "room.snapshot")]
    RoomSnapshot { tracks: Vec<TrackCatalogEntry> },
    #[serde(rename = "track.published")]
    TrackPublished { track: TrackCatalogEntry },
    #[serde(rename = "track.unpublished")]
    TrackUnpublished { track: TrackCatalogEntry },
    #[serde(rename = "session.closed")]
    SessionClosed { session_id: String, role: String },
    #[serde(other)]
    Other,
}

pub fn parse_native_signaling_event(text: &str) -> Result<Option<NativeSignalingEvent>> {
    match serde_json::from_str::<SignalingEventWire>(text).context("parse signaling event")? {
        SignalingEventWire::RoomSnapshot { tracks } => {
            Ok(Some(NativeSignalingEvent::RoomSnapshot(tracks)))
        }
        SignalingEventWire::TrackPublished { track } => {
            Ok(Some(NativeSignalingEvent::TrackPublished(track)))
        }
        SignalingEventWire::TrackUnpublished { track } => {
            Ok(Some(NativeSignalingEvent::TrackUnpublished(track)))
        }
        SignalingEventWire::SessionClosed { session_id, role } => {
            Ok(Some(NativeSignalingEvent::SessionClosed {
                session_id,
                role,
            }))
        }
        SignalingEventWire::Other => Ok(None),
    }
}

/// Shared retry policy for platform shells.  Recreating a session is left to
/// the shell because capture and playback lifecycles are platform-specific.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NativeReconnectPolicy {
    pub initial_delay: Duration,
    pub max_delay: Duration,
}

impl Default for NativeReconnectPolicy {
    fn default() -> Self {
        Self {
            // Match the Web demo's first reconnect attempt.
            initial_delay: Duration::from_secs(1),
            max_delay: Duration::from_secs(10),
        }
    }
}

impl NativeReconnectPolicy {
    pub fn delay_for_attempt(&self, attempt: u32) -> Duration {
        let multiplier = 1_u32.checked_shl(attempt.min(16)).unwrap_or(u32::MAX);
        self.initial_delay
            .checked_mul(multiplier)
            .unwrap_or(self.max_delay)
            .min(self.max_delay)
    }
}

/// A bounded sequence reordering buffer for datagram-capable media tracks.
/// It adds at most `reorder_window` objects of playout delay and advances past
/// missing objects once the bounded window fills, so one lost datagram cannot
/// stall live playback indefinitely.
#[derive(Debug)]
pub struct NativeMediaJitterBuffer {
    pending: BTreeMap<u64, MediaObject>,
    expected_sequence: Option<u64>,
    reorder_window: usize,
    dropped_late_objects: u64,
    dropped_gap_objects: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NativeMediaJitterStats {
    pub queued_objects: usize,
    pub dropped_late_objects: u64,
    pub dropped_gap_objects: u64,
}

impl NativeMediaJitterBuffer {
    pub fn new(reorder_window: usize) -> Self {
        Self {
            pending: BTreeMap::new(),
            expected_sequence: None,
            reorder_window: reorder_window.max(1),
            dropped_late_objects: 0,
            dropped_gap_objects: 0,
        }
    }

    pub fn push(&mut self, object: MediaObject) -> Vec<MediaObject> {
        let sequence = object.header.sequence;
        if self
            .expected_sequence
            .is_some_and(|expected| sequence < expected)
        {
            self.dropped_late_objects = self.dropped_late_objects.saturating_add(1);
            return Vec::new();
        }
        self.expected_sequence.get_or_insert(sequence);
        if self.pending.insert(sequence, object).is_some() {
            self.dropped_late_objects = self.dropped_late_objects.saturating_add(1);
        }
        self.drain_ready(false)
    }

    pub fn flush(&mut self) -> Vec<MediaObject> {
        self.drain_ready(true)
    }

    pub fn stats(&self) -> NativeMediaJitterStats {
        NativeMediaJitterStats {
            queued_objects: self.pending.len(),
            dropped_late_objects: self.dropped_late_objects,
            dropped_gap_objects: self.dropped_gap_objects,
        }
    }

    fn drain_ready(&mut self, force: bool) -> Vec<MediaObject> {
        let mut ready = Vec::new();
        loop {
            let Some(expected) = self.expected_sequence else {
                break;
            };
            if let Some(object) = self.pending.remove(&expected) {
                self.expected_sequence = Some(expected.saturating_add(1));
                ready.push(object);
                continue;
            }
            if !force && self.pending.len() < self.reorder_window {
                break;
            }
            let Some((&next, _)) = self.pending.first_key_value() else {
                break;
            };
            self.dropped_gap_objects = self
                .dropped_gap_objects
                .saturating_add(next.saturating_sub(expected));
            self.expected_sequence = Some(next);
        }
        ready
    }
}

/// Common wire fields for `subscriber.qoe.report`.  Optional platform-specific
/// measurements remain optional so a native player never fabricates browser
/// metrics it cannot observe.
#[derive(Debug, Clone, Default, Serialize)]
pub struct NativeSubscriberQoeReport {
    pub track: String,
    pub first_frame_ms: Option<u64>,
    pub receive_kbps: f64,
    pub decode_fps: f64,
    pub paint_fps: f64,
    pub latency_ms: Option<u64>,
    pub receive_latency_ms: Option<u64>,
    pub decode_latency_ms: Option<u64>,
    pub paint_latency_ms: Option<u64>,
    pub audio_playout_queue_ms: Option<u64>,
    pub audio_playout_latency_ms: Option<u64>,
    pub av_sync_skew_ms: Option<i64>,
    pub av_sync_corrections: Option<u64>,
    pub audio_jitter_underflow_frames: Option<u64>,
    pub audio_jitter_dropped_frames: Option<u64>,
    pub video_decode_gap_count: Option<u64>,
    pub video_decode_max_gap_ms: Option<u64>,
    pub decode_errors: u64,
    pub waiting_for_keyframe: bool,
    pub relay_track_dropped_delta: Option<u64>,
    pub relay_track_slow_subscribers: Option<u64>,
    pub relay_subscriber_queued_objects: Option<u64>,
    pub relay_subscriber_queued_bytes: Option<u64>,
    pub relay_subscriber_slow_strikes: Option<u64>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct NativePublisherTelemetryReport {
    pub track: String,
    pub video_delta_transport_mode: String,
    pub congestion_state: String,
    pub video_profile: String,
    pub send_kbps: f64,
    pub pending_objects: usize,
    pub pending_bytes: usize,
    pub max_pending_objects: usize,
    pub last_write_ms: Option<f64>,
    pub write_p50_ms: f64,
    pub write_p95_ms: f64,
    pub max_write_ms: f64,
    pub last_object_age_ms: Option<f64>,
    pub max_object_age_ms: f64,
    pub dropped_objects: u64,
    pub dropped_video_delta_objects: u64,
    pub drop_reason_writer_missing: u64,
    pub drop_reason_pending_limit: u64,
    pub drop_reason_object_age: u64,
    pub drop_reason_writer_slow: u64,
    pub datagram_preferred_objects: u64,
    pub datagram_fallback_objects: u64,
    pub stream_sent_objects: u64,
    pub qoe_reports_sent: u64,
    pub qoe_reports_received: u64,
    pub qoe_adaptation_requests_received: u64,
}

#[derive(Serialize)]
struct SubscriberQoeReportEvent<'a> {
    #[serde(rename = "type")]
    event_type: &'static str,
    session_id: &'a str,
    publisher_id: &'a str,
    #[serde(flatten)]
    report: &'a NativeSubscriberQoeReport,
}

#[derive(Serialize)]
struct PublisherTelemetryReportEvent<'a> {
    #[serde(rename = "type")]
    event_type: &'static str,
    session_id: &'a str,
    publisher_id: &'a str,
    #[serde(flatten)]
    report: &'a NativePublisherTelemetryReport,
}

#[derive(Serialize)]
struct KeyframeRequestEvent<'a> {
    #[serde(rename = "type")]
    event_type: &'static str,
    publisher_id: &'a str,
    track: &'a str,
    reason: &'a str,
    requested_by: &'a str,
}

/// Result of applying MoqCast's shared media policy to one encoded object.
/// Platform shells use this for metrics and encoder decisions, without
/// duplicating MOQT transport selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NativePublishOutcome {
    Sent {
        transport: NativeObjectTransport,
        wire_bytes: usize,
        congestion: MediaCongestionDecision,
    },
    DroppedVideoDelta {
        age_ms: u64,
        congestion: MediaCongestionDecision,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NativeObjectTransport {
    Datagram,
    Stream { datagram_fallback: bool },
}

/// Native QUIC metrics normalized for platform shells. Quinn 0.11 exposes
/// RTT, cwnd, congestion events and sent/lost packet counters. It does not
/// expose ACK goodput, pacing rate or PTO counters, so those are intentionally
/// absent from this SDK surface rather than reported as zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct NativeTransportMetrics {
    pub smoothed_rtt_ms: Option<u64>,
    pub min_rtt_ms: Option<u64>,
    pub queue_delay_ms: Option<u64>,
    pub packet_loss_per_mille: Option<u16>,
    pub congestion_window_bytes: Option<u64>,
    pub congestion_events: Option<u64>,
    /// Estimated bytes sent per second from Quinn UDP counters. This is a
    /// throughput observation, not a capacity estimate or ACK goodput.
    pub send_rate_kbps: Option<u32>,
    pub acknowledged_goodput_kbps: Option<u32>,
    pub at_send_capacity: Option<bool>,
    pub pto_count: Option<u32>,
}

impl NativeTransportMetrics {
    fn congestion_signals(self) -> MediaTransportSignals {
        MediaTransportSignals {
            smoothed_rtt_ms: self.smoothed_rtt_ms,
            packet_loss_per_mille: self.packet_loss_per_mille,
            estimated_send_rate_kbps: None,
            pto_count: self.pto_count.unwrap_or_default(),
        }
    }

    fn rate_signals(self) -> MediaRateTransportSignals {
        MediaRateTransportSignals {
            packet_loss_per_mille: self.packet_loss_per_mille,
            queue_delay_ms: self.queue_delay_ms,
            pto_count: self.pto_count,
            acknowledged_goodput_kbps: self.acknowledged_goodput_kbps,
            at_send_capacity: self.at_send_capacity,
            estimated_send_rate_kbps: self
                .at_send_capacity
                .is_some_and(|at_capacity| at_capacity)
                .then_some(self.send_rate_kbps)
                .flatten(),
            congestion_window_bytes: self.congestion_window_bytes,
            congestion_events: self.congestion_events,
            ..MediaRateTransportSignals::default()
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct NativeTransportFeedback {
    pub acknowledged_goodput_kbps: Option<u32>,
    pub at_send_capacity: Option<bool>,
    pub pto_count: Option<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct NativePendingMedia {
    pub objects: usize,
    pub bytes: usize,
    pub oldest_age_ms: u64,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type")]
enum PublisherControlEventWire {
    #[serde(rename = "video.keyframe.request")]
    KeyframeRequest(NativeKeyframeRequest),
    #[serde(rename = "publisher.adaptation.request")]
    AdaptationRequest(NativeAdaptationRequest),
    #[serde(other)]
    Other,
}

pub fn parse_publisher_control_event(text: &str) -> Result<Option<NativePublisherControlEvent>> {
    match serde_json::from_str::<PublisherControlEventWire>(text)
        .context("parse signaling publisher control event")?
    {
        PublisherControlEventWire::KeyframeRequest(event) => {
            Ok(Some(NativePublisherControlEvent::KeyframeRequest(event)))
        }
        PublisherControlEventWire::AdaptationRequest(event) => {
            Ok(Some(NativePublisherControlEvent::AdaptationRequest(event)))
        }
        PublisherControlEventWire::Other => Ok(None),
    }
}

pub struct NativePublisherSession {
    session: CreateSessionResponse,
    tracks: Vec<TrackCatalogEntry>,
    publisher: Publisher,
    signaling: SignalingSocket,
    tracks_published: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeSubscriberSessionConfig {
    pub tenant_id: String,
    pub room_id: String,
    pub user_id: String,
    pub publisher_id: String,
    pub video_profiles: Vec<NativeVideoProfile>,
    pub audio_profiles: Vec<NativeAudioProfile>,
}

pub struct NativeSubscriberSession {
    session: CreateSessionResponse,
    video: Subscriber,
    audio: Option<Subscriber>,
    signaling: SignalingSocket,
}

#[derive(Debug)]
pub enum ReceivedMediaObject {
    Video(MediaObject),
    Audio(MediaObject),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeVideoProfile {
    pub track: String,
    pub codec: String,
    pub width: u32,
    pub height: u32,
    pub fps: u32,
    pub bitrate_bps: u32,
}

impl NativeVideoProfile {
    pub fn codec_capability(&self) -> VideoCodecCapability {
        VideoCodecCapability {
            codec: normalize_codec_name(&self.codec),
            width: self.width,
            height: self.height,
            fps: self.fps,
            bitrate_bps: self.bitrate_bps,
        }
    }

    pub fn track_name(&self) -> TrackName {
        TrackName(self.track.clone())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeAudioProfile {
    pub track: String,
    pub codec: String,
    pub sample_rate: u32,
    pub channels: u8,
    pub bitrate_bps: Option<u32>,
}

impl NativeAudioProfile {
    pub fn codec_capability(&self) -> AudioCodecCapability {
        AudioCodecCapability {
            codec: normalize_codec_name(&self.codec),
            sample_rate: self.sample_rate,
            channels: self.channels,
        }
    }

    pub fn payload_config(&self) -> AudioPayloadConfig {
        AudioPayloadConfig {
            sample_rate: self.sample_rate,
            channels: self.channels,
        }
    }

    pub fn track_name(&self) -> TrackName {
        TrackName(self.track.clone())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AudioPayloadConfig {
    pub sample_rate: u32,
    pub channels: u8,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DecodedAudioPayload<'a> {
    pub config: AudioPayloadConfig,
    pub packet: &'a [u8],
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct TrackCatalogEntry {
    pub namespace: Namespace,
    pub track: String,
    pub kind: String,
    pub codec: String,
    pub width: Option<u32>,
    pub height: Option<u32>,
    pub fps: Option<u32>,
    pub bitrate_bps: Option<u32>,
}

#[derive(Serialize)]
struct TrackAnnouncementEvent<'a> {
    #[serde(rename = "type")]
    event_type: &'static str,
    track: &'a TrackCatalogEntry,
}

pub fn normalize_codec_name(codec: &str) -> String {
    codec.trim().to_ascii_lowercase()
}

pub fn ensure_supported_video_codec(codec: &str) -> Result<String> {
    let codec = normalize_codec_name(codec);
    match codec.as_str() {
        "vp8" | "h264" => Ok(codec),
        other => anyhow::bail!("unsupported video codec '{other}', expected vp8 or h264"),
    }
}

pub fn ensure_supported_audio_codec(codec: &str) -> Result<String> {
    let codec = normalize_codec_name(codec);
    match codec.as_str() {
        "opus" => Ok(codec),
        other => anyhow::bail!("unsupported audio codec '{other}', expected opus"),
    }
}

pub fn native_client_capabilities(
    video_profiles: &[NativeVideoProfile],
    audio_profiles: &[NativeAudioProfile],
) -> ClientCapabilities {
    let tracks = video_profiles
        .iter()
        .map(NativeVideoProfile::track_name)
        .chain(audio_profiles.iter().map(NativeAudioProfile::track_name))
        .collect();
    ClientCapabilities {
        transports: vec!["webtransport".to_string()],
        moq_draft: MOQ_DRAFT_VERSION.to_string(),
        object_formats: vec![ENCODED_FRAME_OBJECT_FORMAT.to_string()],
        media_protocols: vec![CURRENT_MEDIA_PROTOCOL],
        video_codecs: video_profiles
            .iter()
            .map(NativeVideoProfile::codec_capability)
            .collect(),
        audio_codecs: audio_profiles
            .iter()
            .map(NativeAudioProfile::codec_capability)
            .collect(),
        tracks,
    }
}

pub fn track_catalog_entries(
    namespace: &Namespace,
    video_profiles: &[NativeVideoProfile],
    audio_profiles: &[NativeAudioProfile],
) -> Vec<TrackCatalogEntry> {
    let video = video_profiles.iter().map(|profile| TrackCatalogEntry {
        namespace: namespace.clone(),
        track: profile.track.clone(),
        kind: "video".to_string(),
        codec: normalize_codec_name(&profile.codec),
        width: Some(profile.width),
        height: Some(profile.height),
        fps: Some(profile.fps),
        bitrate_bps: Some(profile.bitrate_bps),
    });
    let audio = audio_profiles.iter().map(|profile| TrackCatalogEntry {
        namespace: namespace.clone(),
        track: profile.track.clone(),
        kind: "audio".to_string(),
        codec: normalize_codec_name(&profile.codec),
        width: None,
        height: None,
        fps: None,
        bitrate_bps: profile.bitrate_bps,
    });
    video.chain(audio).collect()
}

pub fn encode_mca1_audio_payload(packet: &[u8], config: AudioPayloadConfig) -> Result<Vec<u8>> {
    let sample_rate =
        u16::try_from(config.sample_rate).context("audio sample_rate must fit into MCA1 header")?;
    if config.channels == 0 {
        anyhow::bail!("audio channels must be greater than zero");
    }
    let mut payload = Vec::with_capacity(MCA1_AUDIO_PAYLOAD_HEADER_LEN + packet.len());
    payload.extend_from_slice(b"MCA1");
    payload.extend_from_slice(&sample_rate.to_be_bytes());
    payload.push(config.channels);
    payload.push(0);
    payload.extend_from_slice(packet);
    Ok(payload)
}

pub fn decode_mca1_audio_payload(payload: &[u8]) -> Result<DecodedAudioPayload<'_>> {
    if payload.len() < MCA1_AUDIO_PAYLOAD_HEADER_LEN {
        anyhow::bail!("audio payload is shorter than its MCA1 header");
    }
    if payload[0..4] != *b"MCA1" {
        anyhow::bail!("unsupported audio payload magic");
    }
    let sample_rate = u16::from_be_bytes([payload[4], payload[5]]) as u32;
    let channels = payload[6];
    if sample_rate == 0 || channels == 0 || payload[7] != 0 {
        anyhow::bail!("invalid MCA1 audio configuration");
    }
    Ok(DecodedAudioPayload {
        config: AudioPayloadConfig {
            sample_rate,
            channels,
        },
        packet: &payload[MCA1_AUDIO_PAYLOAD_HEADER_LEN..],
    })
}

impl NativeClient {
    pub fn new(config: NativeClientConfig) -> Self {
        Self {
            http: reqwest::Client::new(),
            config,
        }
    }

    pub async fn create_session(&self, request: SessionRequest) -> Result<CreateSessionResponse> {
        let endpoint = self
            .config
            .signaling_url
            .join("v1/session")
            .context("invalid signaling URL")?;
        self.http
            .post(endpoint)
            .json(&request.into_wire())
            .send()
            .await
            .context("create signaling session request failed")?
            .error_for_status()
            .context("signaling rejected session request")?
            .json()
            .await
            .context("invalid signaling session response")
    }

    pub async fn start_publisher_session(
        &self,
        config: NativePublisherSessionConfig,
    ) -> Result<NativePublisherSession> {
        let session = self
            .create_session(SessionRequest {
                role: SessionRole::Publisher,
                tenant_id: config.tenant_id,
                room_id: config.room_id,
                user_id: config.user_id,
                target_publisher_id: None,
                capabilities: native_client_capabilities(
                    &config.video_profiles,
                    &config.audio_profiles,
                ),
            })
            .await?;
        let sender_controller = NativeSenderController::with_policy(
            config.sender_controller,
            session.congestion_policy,
        );
        for profile in &config.video_profiles {
            if !video_profile_is_allowed(&session, &profile.codec_capability()) {
                anyhow::bail!(
                    "signaling server does not allow configured video profile {} {}x{}@{}fps {}bps",
                    profile.codec,
                    profile.width,
                    profile.height,
                    profile.fps,
                    profile.bitrate_bps,
                );
            }
        }
        let mut publisher = self
            .connect_publisher_with_controller(&session, sender_controller)
            .await?;
        let nominal_bitrate_bps = config
            .video_profiles
            .iter()
            .map(|profile| profile.bitrate_bps)
            .max()
            .unwrap_or(1);
        publisher.set_media_rate_policy(MediaRatePolicy::for_nominal_bitrate(nominal_bitrate_bps));
        let mut signaling = self.connect_signaling(&session).await?;
        let tracks = track_catalog_entries(
            &session.namespace,
            &config.video_profiles,
            &config.audio_profiles,
        );
        signaling.announce_tracks(&tracks, true).await?;
        Ok(NativePublisherSession {
            session,
            tracks,
            publisher,
            signaling,
            tracks_published: true,
        })
    }

    pub async fn connect_publisher(&self, session: &CreateSessionResponse) -> Result<Publisher> {
        self.connect_publisher_with_controller(
            session,
            NativeSenderController::with_policy(
                NativeSenderControllerConfig::default(),
                session.congestion_policy,
            ),
        )
        .await
    }

    pub async fn connect_publisher_with_controller(
        &self,
        session: &CreateSessionResponse,
        controller: NativeSenderController,
    ) -> Result<Publisher> {
        ensure_supported_media_protocol(session)?;
        self.connect(session, false)
            .await?
            .into_publisher(session.namespace.clone(), controller)
            .await
    }

    /// Connects to the room event channel for track catalog and control events.
    pub async fn connect_signaling(
        &self,
        session: &CreateSessionResponse,
    ) -> Result<SignalingSocket> {
        ensure_supported_media_protocol(session)?;
        let mut url = self
            .config
            .signaling_url
            .join("v1/ws")
            .context("invalid signaling URL")?;
        match url.scheme() {
            "http" => url
                .set_scheme("ws")
                .map_err(|_| anyhow::anyhow!("set websocket scheme"))?,
            "https" => url
                .set_scheme("wss")
                .map_err(|_| anyhow::anyhow!("set secure websocket scheme"))?,
            _ => anyhow::bail!("signaling URL must use http or https"),
        }
        {
            let mut query = url.query_pairs_mut();
            query.append_pair("session_id", &session.session_id.to_string());
            query.append_pair("token", &session.token);
        }
        let (socket, _) = tokio_tungstenite::connect_async(url.as_str())
            .await
            .context("connect signaling websocket")?;
        Ok(SignalingSocket { socket })
    }

    pub async fn connect_subscriber(
        &self,
        session: &CreateSessionResponse,
        track: &str,
    ) -> Result<Subscriber> {
        ensure_supported_media_protocol(session)?;
        self.connect(session, true)
            .await?
            .into_subscriber(session.namespace.clone(), track)
            .await
    }

    pub async fn start_subscriber_session(
        &self,
        config: NativeSubscriberSessionConfig,
    ) -> Result<NativeSubscriberSession> {
        let session = self
            .create_session(SessionRequest {
                role: SessionRole::Subscriber,
                tenant_id: config.tenant_id,
                room_id: config.room_id,
                user_id: config.user_id,
                target_publisher_id: Some(config.publisher_id),
                capabilities: native_client_capabilities(
                    &config.video_profiles,
                    &config.audio_profiles,
                ),
            })
            .await?;
        let video_profile = config
            .video_profiles
            .first()
            .ok_or_else(|| anyhow::anyhow!("subscriber session requires a video profile"))?;
        if !video_profile_is_allowed(&session, &video_profile.codec_capability()) {
            anyhow::bail!(
                "signaling server does not allow requested video profile {} {}x{}@{}fps {}bps",
                video_profile.codec,
                video_profile.width,
                video_profile.height,
                video_profile.fps,
                video_profile.bitrate_bps,
            );
        }
        let video = self
            .connect_subscriber(&session, &video_profile.track)
            .await?;
        let audio = match config.audio_profiles.first() {
            Some(profile) => Some(self.connect_subscriber(&session, &profile.track).await?),
            None => None,
        };
        let signaling = self.connect_signaling(&session).await?;
        Ok(NativeSubscriberSession {
            session,
            video,
            audio,
            signaling,
        })
    }

    pub async fn close_session(&self, session: &CreateSessionResponse) -> Result<()> {
        let endpoint = self
            .config
            .signaling_url
            .join(&format!("v1/session/{}", session.session_id))
            .context("invalid signaling URL")?;
        self.http
            .delete(endpoint)
            .bearer_auth(&session.token)
            .send()
            .await
            .context("close signaling session request failed")?
            .error_for_status()
            .context("signaling rejected session close")?;
        Ok(())
    }

    async fn connect(
        &self,
        session: &CreateSessionResponse,
        subscriber: bool,
    ) -> Result<NativeConnection> {
        let mut media_url = Url::parse(&session.endpoint).context("invalid media endpoint")?;
        {
            let mut query = media_url.query_pairs_mut();
            query.append_pair("token", &session.token);
            if subscriber {
                query.append_pair("role", "subscriber");
            }
        }

        let config = if self.config.allow_insecure_certificate {
            ClientConfig::builder()
                .with_bind_default()
                .with_no_cert_validation()
                .build()
        } else {
            ClientConfig::builder()
                .with_bind_default()
                .with_native_certs()
                .build()
        };
        let endpoint = Endpoint::client(config).context("create WebTransport endpoint")?;
        let connection = endpoint
            .connect(media_url.as_str())
            .await
            .context("connect WebTransport media session")?;
        let control_streams = establish_moqt_session(&connection).await?;
        Ok(NativeConnection {
            connection,
            endpoint,
            control_streams,
        })
    }
}

impl NativePublisherSession {
    pub fn session(&self) -> &CreateSessionResponse {
        &self.session
    }

    pub fn publisher_id(&self) -> &str {
        &self.session.namespace.publisher_id.0
    }

    pub fn endpoint(&self) -> &str {
        &self.session.endpoint
    }

    pub async fn drain_signaling_once(&mut self) -> Result<Option<String>> {
        self.signaling.next_text().await
    }

    pub async fn next_control_event(&mut self) -> Result<Option<NativePublisherControlEvent>> {
        loop {
            let Some(text) = self.signaling.next_text().await? else {
                return Ok(None);
            };
            if let Some(event) = parse_publisher_control_event(&text)? {
                return Ok(Some(event));
            }
        }
    }

    pub async fn send(&mut self, object: &MediaObject) -> Result<()> {
        self.send_with_outcome(object).await.map(|_| ())
    }

    pub async fn send_with_outcome(
        &mut self,
        object: &MediaObject,
    ) -> Result<NativePublishOutcome> {
        self.publisher.send_with_outcome(object).await
    }

    pub fn congestion_decision(&self) -> MediaCongestionDecision {
        self.publisher.congestion_decision()
    }

    pub fn congestion_decision_for_state(
        &self,
        state: MediaCongestionState,
    ) -> MediaCongestionDecision {
        self.publisher.congestion_decision_for_state(state)
    }

    pub fn congestion_policy(&self) -> MediaCongestionPolicy {
        self.publisher.congestion_policy()
    }

    /// Returns the latest shared media rate recommendation, sampled as part of
    /// object publication. Shells decide whether to only record it (`shadow`)
    /// or apply it to an encoder (`enforced`).
    pub fn media_rate_estimate(&self) -> Option<&MediaRateEstimate> {
        self.publisher.media_rate_estimate()
    }

    pub fn set_current_video_bitrate_bps(&mut self, bitrate_bps: u32) {
        self.publisher.set_current_video_bitrate_bps(bitrate_bps);
    }

    pub fn set_pending_media(&mut self, pending: NativePendingMedia) {
        self.publisher.set_pending_media(pending);
    }

    pub fn pending_media(&self) -> NativePendingMedia {
        self.publisher.pending_media()
    }

    pub fn set_transport_feedback(&mut self, feedback: NativeTransportFeedback) {
        self.publisher.set_transport_feedback(feedback);
    }

    pub fn set_media_rate_control_mode(&mut self, mode: MediaRateControlMode) {
        self.publisher.set_media_rate_control_mode(mode);
    }

    pub fn set_media_rate_policy(&mut self, policy: MediaRatePolicy) {
        self.publisher.set_media_rate_policy(policy);
    }

    pub async fn finish(mut self) -> Result<()> {
        let publish_result = self.publisher.finish().await;
        let unannounce_result = self.unannounce_tracks().await;
        let close_result = self.signaling.close().await;
        publish_result?;
        unannounce_result?;
        close_result
    }

    pub async fn send_telemetry(&mut self, report: &NativePublisherTelemetryReport) -> Result<()> {
        let session_id = self.session.session_id.to_string();
        let publisher_id = self.publisher_id().to_string();
        self.signaling
            .send_json(&PublisherTelemetryReportEvent {
                event_type: "publisher.telemetry.report",
                session_id: &session_id,
                publisher_id: &publisher_id,
                report,
            })
            .await
    }

    async fn unannounce_tracks(&mut self) -> Result<()> {
        if !self.tracks_published {
            return Ok(());
        }
        self.signaling.announce_tracks(&self.tracks, false).await?;
        self.tracks_published = false;
        Ok(())
    }
}

impl NativeSubscriberSession {
    pub fn session(&self) -> &CreateSessionResponse {
        &self.session
    }

    pub fn publisher_id(&self) -> &str {
        &self.session.namespace.publisher_id.0
    }

    pub fn endpoint(&self) -> &str {
        &self.session.endpoint
    }

    pub fn has_audio(&self) -> bool {
        self.audio.is_some()
    }

    pub async fn next(&mut self) -> Result<Option<ReceivedMediaObject>> {
        match self.audio.as_mut() {
            Some(audio) => {
                tokio::select! {
                    object = self.video.next() => Ok(object.map(ReceivedMediaObject::Video)),
                    object = audio.next() => Ok(object.map(ReceivedMediaObject::Audio)),
                }
            }
            None => Ok(self.video.next().await.map(ReceivedMediaObject::Video)),
        }
    }

    pub async fn send_qoe_report(&mut self, report: &NativeSubscriberQoeReport) -> Result<()> {
        let session_id = self.session.session_id.to_string();
        let publisher_id = self.publisher_id().to_string();
        self.signaling
            .send_json(&SubscriberQoeReportEvent {
                event_type: "subscriber.qoe.report",
                session_id: &session_id,
                publisher_id: &publisher_id,
                report,
            })
            .await
    }

    pub async fn request_keyframe(&mut self, track: &str, reason: &str) -> Result<()> {
        let publisher_id = self.publisher_id().to_string();
        let requested_by = self.session.session_id.to_string();
        self.signaling
            .send_json(&KeyframeRequestEvent {
                event_type: "video.keyframe.request",
                publisher_id: &publisher_id,
                track,
                reason,
                requested_by: &requested_by,
            })
            .await
    }

    pub async fn next_signaling_event(&mut self) -> Result<Option<NativeSignalingEvent>> {
        loop {
            let Some(text) = self.signaling.next_text().await? else {
                return Ok(None);
            };
            if let Some(event) = parse_native_signaling_event(&text)? {
                return Ok(Some(event));
            }
        }
    }

    pub async fn finish(self) -> Result<()> {
        self.signaling.close().await
    }
}

fn ensure_supported_media_protocol(session: &CreateSessionResponse) -> Result<()> {
    let _ = session;
    Ok(())
}

pub struct SignalingSocket {
    socket: WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>,
}

impl SignalingSocket {
    pub async fn send_json<T: Serialize>(&mut self, event: &T) -> Result<()> {
        let event = serde_json::to_string(event).context("serialize signaling event")?;
        self.socket
            .send(WebSocketMessage::Text(event))
            .await
            .context("send signaling event")
    }

    pub async fn announce_track(
        &mut self,
        track: &TrackCatalogEntry,
        published: bool,
    ) -> Result<()> {
        self.send_json(&TrackAnnouncementEvent {
            event_type: if published {
                "track.published"
            } else {
                "track.unpublished"
            },
            track,
        })
        .await
    }

    pub async fn announce_tracks(
        &mut self,
        tracks: &[TrackCatalogEntry],
        published: bool,
    ) -> Result<()> {
        for track in tracks {
            self.announce_track(track, published).await?;
        }
        Ok(())
    }

    pub async fn close(mut self) -> Result<()> {
        self.socket
            .close(None)
            .await
            .context("close signaling websocket")
    }

    /// Drains room events even when a platform shell does not act on them yet.
    pub async fn next_text(&mut self) -> Result<Option<String>> {
        loop {
            let Some(message) = self.socket.next().await else {
                return Ok(None);
            };
            match message.context("receive signaling event")? {
                WebSocketMessage::Text(text) => return Ok(Some(text.to_string())),
                WebSocketMessage::Ping(payload) => {
                    self.socket
                        .send(WebSocketMessage::Pong(payload))
                        .await
                        .context("reply signaling websocket ping")?;
                }
                WebSocketMessage::Close(_) => return Ok(None),
                _ => {}
            }
        }
    }
}

struct NativeConnection {
    connection: Connection,
    // Keep the endpoint alive for the entire QUIC session.
    endpoint: Endpoint<EndpointClient>,
    // The control stream must remain open for the lifetime of the session.
    control_streams: MoqtControlStreams,
}

impl NativeConnection {
    async fn into_publisher(
        self,
        namespace: Namespace,
        controller: NativeSenderController,
    ) -> Result<Publisher> {
        let congestion_policy = controller.policy();
        Ok(Publisher {
            connection: self.connection,
            endpoint: self.endpoint,
            namespace,
            controller,
            aliases: std::collections::HashMap::new(),
            request_ids: moqt::RequestIdAllocator::client(),
            requests: std::collections::HashMap::new(),
            subgroup_streams: std::collections::HashMap::new(),
            congestion_tracker: MediaCongestionTracker::new(0),
            congestion_clock: Instant::now(),
            transport_baseline: None,
            transport_min_rtt_ms: None,
            transport_rate_baseline: None,
            transport_metrics_sample_at: None,
            latest_transport_metrics: NativeTransportMetrics::default(),
            transport_feedback: NativeTransportFeedback::default(),
            write_samples_ms: Vec::new(),
            media_rate_controller: MediaRateController::new(
                MediaRatePolicy::default(),
                congestion_policy,
            ),
            media_rate_control_mode: MediaRateControlMode::Shadow,
            current_video_bitrate_bps: MediaRatePolicy::default().max_bitrate_bps,
            pending_media: NativePendingMedia::default(),
            latest_media_rate_estimate: None,
            last_media_rate_observation_at: None,
            _control_streams: self.control_streams,
        })
    }

    async fn into_subscriber(self, namespace: Namespace, track: &str) -> Result<Subscriber> {
        let (mut request, mut response) = self.connection.open_bi().await?.await?;
        let mut request_ids = moqt::RequestIdAllocator::client();
        let subscribe_request_id = request_ids.next()?;
        let subscribe = moqt::Request {
            request_id: subscribe_request_id,
            namespace,
            track: TrackName(track.to_string()),
            track_alias: None,
            parameters: Vec::new(),
            track_properties: Vec::new(),
        };
        request
            .write_all(&moqt::encode_subscribe(&subscribe)?)
            .await?;
        request.finish().await?;
        let alias = moqt::decode_subscribe_ok(&read_control_message(&mut response).await?)?;
        let (tx, rx) = mpsc::channel(RECEIVE_CHANNEL_CAPACITY);
        let connection = self.connection.clone();
        let track = TrackName(track.to_string());
        let datagram_connection = self.connection.clone();
        let datagram_track = track.clone();
        let datagram_sender = tx.clone();
        let stream_track = track.clone();
        let stream_sender = tx.clone();
        tokio::spawn(
            async move { receive_media(connection, stream_track, alias, stream_sender).await },
        );
        tokio::spawn(async move {
            receive_datagrams(datagram_connection, datagram_track, alias, datagram_sender).await
        });
        let fetch_connection = self.connection.clone();
        let fetch_request_id = request_ids.next()?;
        tokio::spawn(async move {
            request_joining_fetch(fetch_connection, fetch_request_id, subscribe_request_id).await
        });
        Ok(Subscriber {
            receiver: rx,
            connection: self.connection,
            endpoint: self.endpoint,
            _control_streams: self.control_streams,
        })
    }
}

pub struct Publisher {
    connection: Connection,
    endpoint: Endpoint<EndpointClient>,
    namespace: Namespace,
    controller: NativeSenderController,
    aliases: std::collections::HashMap<TrackName, u64>,
    request_ids: moqt::RequestIdAllocator,
    requests: std::collections::HashMap<TrackName, wtransport::stream::SendStream>,
    subgroup_streams: std::collections::HashMap<TrackName, wtransport::stream::SendStream>,
    congestion_tracker: MediaCongestionTracker,
    congestion_clock: Instant,
    transport_baseline: Option<(u64, u64)>,
    transport_min_rtt_ms: Option<u64>,
    transport_rate_baseline: Option<(Instant, u64)>,
    transport_metrics_sample_at: Option<Instant>,
    latest_transport_metrics: NativeTransportMetrics,
    transport_feedback: NativeTransportFeedback,
    write_samples_ms: Vec<u64>,
    media_rate_controller: MediaRateController,
    media_rate_control_mode: MediaRateControlMode,
    current_video_bitrate_bps: u32,
    latest_media_rate_estimate: Option<MediaRateEstimate>,
    last_media_rate_observation_at: Option<Instant>,
    pending_media: NativePendingMedia,
    _control_streams: MoqtControlStreams,
}

impl Publisher {
    /// Returns normalized QUIC path metrics available from wtransport/quinn.
    /// Packet loss is calculated over the interval since the previous sample.
    pub fn transport_metrics(&mut self) -> NativeTransportMetrics {
        let now = Instant::now();
        if self
            .transport_metrics_sample_at
            .is_some_and(|sampled_at| now.duration_since(sampled_at) < Duration::from_secs(1))
        {
            return self.latest_transport_metrics;
        }
        let stats = self.connection.quic_connection().stats();
        let sent = stats.path.sent_packets;
        let lost = stats.path.lost_packets;
        let packet_loss_per_mille = packet_loss_per_mille(self.transport_baseline, sent, lost);
        self.transport_baseline = Some((sent, lost));
        let rtt_ms = stats.path.rtt.as_millis() as u64;
        self.transport_min_rtt_ms = Some(
            self.transport_min_rtt_ms
                .map_or(rtt_ms, |min| min.min(rtt_ms)),
        );
        let send_rate_kbps =
            self.transport_rate_baseline
                .and_then(|(previous_at, previous_bytes)| {
                    let elapsed_ms = now.duration_since(previous_at).as_millis() as u64;
                    let delta_bytes = stats.udp_tx.bytes.saturating_sub(previous_bytes);
                    (elapsed_ms > 0)
                        .then(|| ((delta_bytes.saturating_mul(8_000)) / elapsed_ms / 1_000) as u32)
                });
        self.transport_rate_baseline = Some((now, stats.udp_tx.bytes));
        let metrics = NativeTransportMetrics {
            smoothed_rtt_ms: Some(rtt_ms),
            min_rtt_ms: self.transport_min_rtt_ms,
            queue_delay_ms: self
                .transport_min_rtt_ms
                .map(|min| rtt_ms.saturating_sub(min)),
            packet_loss_per_mille,
            congestion_window_bytes: Some(stats.path.cwnd),
            congestion_events: Some(stats.path.congestion_events),
            send_rate_kbps,
            acknowledged_goodput_kbps: self.transport_feedback.acknowledged_goodput_kbps,
            at_send_capacity: self.transport_feedback.at_send_capacity,
            pto_count: self.transport_feedback.pto_count,
        };
        self.transport_metrics_sample_at = Some(now);
        self.latest_transport_metrics = metrics;
        metrics
    }

    /// Compatibility view used by the shared congestion tracker. PTO and a
    /// sender bandwidth estimate are unavailable from the current Quinn API.
    pub fn transport_signals(&mut self) -> MediaTransportSignals {
        self.transport_metrics().congestion_signals()
    }

    /// Supplies the active encoder bitrate before the next media observation.
    /// This keeps a native rate controller from probing above a shell's actual
    /// encoder target after an enforced adaptation.
    pub fn set_current_video_bitrate_bps(&mut self, bitrate_bps: u32) {
        self.current_video_bitrate_bps = bitrate_bps.max(1);
    }

    pub fn set_pending_media(&mut self, pending: NativePendingMedia) {
        self.pending_media = pending;
    }

    pub fn pending_media(&self) -> NativePendingMedia {
        self.pending_media
    }

    pub fn set_transport_feedback(&mut self, feedback: NativeTransportFeedback) {
        self.transport_feedback = feedback;
        self.transport_metrics_sample_at = None;
    }

    pub fn set_media_rate_control_mode(&mut self, mode: MediaRateControlMode) {
        self.media_rate_control_mode = mode;
        if mode == MediaRateControlMode::Off {
            self.latest_media_rate_estimate = None;
            self.last_media_rate_observation_at = None;
        }
    }

    pub fn set_media_rate_policy(&mut self, policy: MediaRatePolicy) {
        self.current_video_bitrate_bps = self
            .current_video_bitrate_bps
            .clamp(policy.min_bitrate_bps, policy.max_bitrate_bps);
        self.media_rate_controller = MediaRateController::new(policy, self.controller.policy());
        self.latest_media_rate_estimate = None;
        self.last_media_rate_observation_at = None;
    }

    pub fn media_rate_estimate(&self) -> Option<&MediaRateEstimate> {
        self.latest_media_rate_estimate.as_ref()
    }

    pub fn congestion_state(&self) -> MediaCongestionState {
        self.congestion_tracker.state()
    }

    pub fn congestion_decision(&self) -> MediaCongestionDecision {
        self.controller
            .policy()
            .decision_for_state(self.congestion_tracker.state())
    }

    pub fn congestion_decision_for_state(
        &self,
        state: MediaCongestionState,
    ) -> MediaCongestionDecision {
        self.controller.policy().decision_for_state(state)
    }

    pub fn congestion_policy(&self) -> MediaCongestionPolicy {
        self.controller.policy()
    }

    pub async fn send(&mut self, object: &MediaObject) -> Result<()> {
        self.send_with_outcome(object).await.map(|_| ())
    }

    pub async fn send_with_outcome(
        &mut self,
        object: &MediaObject,
    ) -> Result<NativePublishOutcome> {
        let track = object.header.track.clone();
        let alias = if let Some(alias) = self.aliases.get(&track) {
            *alias
        } else {
            let alias = self.aliases.len() as u64;
            self.publish_track(track.clone(), alias).await?;
            self.aliases.insert(track.clone(), alias);
            alias
        };
        let transport_metrics = self.transport_metrics();
        let transport_signals = transport_metrics.congestion_signals();
        let congestion_signals = MediaCongestionSignals {
            write_p95_ms: percentile_ms(&self.write_samples_ms, 0.95),
            pending_objects: self.pending_media.objects,
            oldest_object_age_ms: self
                .pending_media
                .oldest_age_ms
                .max(object_age_ms(object.header.timing.capture_timestamp_us)),
        };
        let update = self.controller.observe_congestion(
            &mut self.congestion_tracker,
            self.congestion_clock.elapsed().as_millis() as u64,
            congestion_signals,
            transport_signals,
        );
        let now = Instant::now();
        let rate_sample_due = self.media_rate_control_mode != MediaRateControlMode::Off
            && self
                .last_media_rate_observation_at
                .map_or(true, |previous| {
                    now.duration_since(previous) >= Duration::from_secs(1)
                });
        if rate_sample_due {
            self.last_media_rate_observation_at = Some(now);
            self.latest_media_rate_estimate =
                Some(self.media_rate_controller.observe(MediaRateObservation {
                    now_ms: self.congestion_clock.elapsed().as_millis() as u64,
                    current_bitrate_bps: self.current_video_bitrate_bps,
                    congestion: congestion_signals,
                    transport: transport_metrics.rate_signals(),
                }));
        }
        let age_ms = object_age_ms(object.header.timing.capture_timestamp_us);
        if object.header.priority == ObjectPriority::VideoDelta
            && update
                .decision
                .video_delta_max_age_ms
                .is_some_and(|max_age_ms| age_ms >= max_age_ms)
        {
            return Ok(NativePublishOutcome::DroppedVideoDelta {
                age_ms,
                congestion: update.decision,
            });
        }
        let max_datagram_size = self.connection.max_datagram_size().unwrap_or(0);
        let decision = self.controller.decide_with_media_decision(
            object.header.priority,
            object.header.payload_kind,
            object.payload.len(),
            max_datagram_size,
            update.decision,
        );
        let datagram = if decision.prefer_datagram {
            Some(moqt::encode_object_datagram(
                &object.to_object_datagram(alias)?,
            )?)
        } else {
            None
        };
        if let Some(datagram) = datagram.filter(|bytes| bytes.len() <= max_datagram_size) {
            let started = Instant::now();
            self.connection
                .send_datagram(&datagram)
                .context("send MOQT object datagram")?;
            self.record_write_sample(started.elapsed());
            return Ok(NativePublishOutcome::Sent {
                transport: NativeObjectTransport::Datagram,
                wire_bytes: datagram.len(),
                congestion: update.decision,
            });
        }
        let started = Instant::now();
        let bytes = moqt::encode_subgroup(&object.to_subgroup(alias)?)?;
        if !self.subgroup_streams.contains_key(&track) {
            let stream = self.connection.open_uni().await?.await?;
            self.subgroup_streams.insert(track.clone(), stream);
        }
        let stream = self
            .subgroup_streams
            .get_mut(&track)
            .expect("subgroup stream is inserted above");
        stream
            .write_all(&bytes)
            .await
            .context("write MOQT subgroup object")?;
        self.record_write_sample(started.elapsed());
        Ok(NativePublishOutcome::Sent {
            transport: NativeObjectTransport::Stream {
                datagram_fallback: decision.prefer_datagram,
            },
            wire_bytes: bytes.len(),
            congestion: update.decision,
        })
    }

    fn record_write_sample(&mut self, elapsed: std::time::Duration) {
        self.write_samples_ms.push(elapsed.as_millis() as u64);
        const WRITE_SAMPLE_WINDOW: usize = 64;
        if self.write_samples_ms.len() > WRITE_SAMPLE_WINDOW {
            self.write_samples_ms.remove(0);
        }
    }

    async fn publish_track(&mut self, track: TrackName, alias: u64) -> Result<()> {
        let (mut request, mut response) = self.connection.open_bi().await?.await?;
        request
            .write_all(&moqt::encode_publish(&moqt::Request {
                request_id: self.request_ids.next()?,
                namespace: self.namespace.clone(),
                track: track.clone(),
                track_alias: Some(alias),
                parameters: Vec::new(),
                track_properties: Vec::new(),
            })?)
            .await?;
        moqt::decode_publish_ok(&read_control_message(&mut response).await?)?;
        self.requests.insert(track, request);
        Ok(())
    }

    pub async fn finish(&mut self) -> Result<()> {
        for stream in self.subgroup_streams.values_mut() {
            stream
                .finish()
                .await
                .context("finish MOQT subgroup stream")?;
        }
        for (track, request) in &mut self.requests {
            let done = moqt::encode_publish_done(&moqt::PublishDone {
                status_code: moqt::PUBLISH_DONE_TRACK_ENDED,
                stream_count: u64::from(self.subgroup_streams.contains_key(track)),
                reason: "publisher finished".into(),
            })?;
            request.write_all(&done).await?;
            request.finish().await?;
        }
        self.requests.clear();
        self.subgroup_streams.clear();
        Ok(())
    }

    pub fn endpoint(&self) -> &Endpoint<EndpointClient> {
        &self.endpoint
    }
}

pub struct Subscriber {
    receiver: mpsc::Receiver<MediaObject>,
    connection: Connection,
    endpoint: Endpoint<EndpointClient>,
    _control_streams: MoqtControlStreams,
}

struct MoqtControlStreams {
    _send: wtransport::stream::SendStream,
    _receive: wtransport::stream::RecvStream,
}

async fn establish_moqt_session(connection: &Connection) -> Result<MoqtControlStreams> {
    let mut control = connection.open_uni().await?.await?;
    control
        .write_all(&moqt::encode_setup(&moqt::Setup {
            implementation: "moqcast-native/0.1".into(),
        })?)
        .await?;
    let mut peer_control = connection.accept_uni().await?;
    let _setup = moqt::decode_setup(&read_setup_message(&mut peer_control).await?)?;
    Ok(MoqtControlStreams {
        _send: control,
        _receive: peer_control,
    })
}

async fn read_setup_message(stream: &mut wtransport::stream::RecvStream) -> Result<Vec<u8>> {
    read_control_message(stream).await
}

async fn read_control_message(stream: &mut wtransport::stream::RecvStream) -> Result<Vec<u8>> {
    let mut first = [0_u8; 1];
    stream.read_exact(&mut first).await?;
    let varint_len = 1_usize << (first[0] >> 6);
    let mut message = first.to_vec();
    if varint_len > 1 {
        let mut rest = vec![0_u8; varint_len - 1];
        stream.read_exact(&mut rest).await?;
        message.extend_from_slice(&rest);
    }
    let mut length = [0_u8; 2];
    stream.read_exact(&mut length).await?;
    let body_len = u16::from_be_bytes(length) as usize;
    message.extend_from_slice(&length);
    let mut body = vec![0_u8; body_len];
    stream.read_exact(&mut body).await?;
    message.extend_from_slice(&body);
    Ok(message)
}

impl Subscriber {
    pub async fn next(&mut self) -> Option<MediaObject> {
        self.receiver.recv().await
    }

    pub fn connection(&self) -> &Connection {
        &self.connection
    }

    pub fn endpoint(&self) -> &Endpoint<EndpointClient> {
        &self.endpoint
    }
}

async fn receive_media(
    connection: Connection,
    track: TrackName,
    alias: u64,
    sender: mpsc::Sender<MediaObject>,
) {
    loop {
        let Ok(mut stream) = connection.accept_uni().await else {
            break;
        };
        let Ok(bytes) = read_all_stream(&mut stream).await else {
            continue;
        };
        if let Ok((_, objects)) = moqt::decode_fetch_stream(&bytes) {
            for subgroup in objects {
                let Ok(object) = MediaObject::from_subgroup(track.clone(), subgroup) else {
                    continue;
                };
                if sender.send(object).await.is_err() {
                    return;
                }
            }
        } else {
            let Ok(subgroup) = moqt::decode_subgroup(&bytes) else {
                continue;
            };
            if subgroup.track_alias != alias {
                continue;
            }
            let Ok(object) = MediaObject::from_subgroup(track.clone(), subgroup) else {
                continue;
            };
            if sender.send(object).await.is_err() {
                return;
            }
        }
    }
}

async fn receive_datagrams(
    connection: Connection,
    track: TrackName,
    alias: u64,
    sender: mpsc::Sender<MediaObject>,
) {
    loop {
        let Ok(datagram) = connection.receive_datagram().await else {
            break;
        };
        let Ok(object_datagram) = moqt::decode_object_datagram(&datagram.payload()) else {
            continue;
        };
        if object_datagram.track_alias != alias {
            continue;
        }
        let Ok(object) = MediaObject::from_object_datagram(track.clone(), object_datagram) else {
            continue;
        };
        if sender.send(object).await.is_err() {
            return;
        }
    }
}

async fn request_joining_fetch(connection: Connection, request_id: u64, joining_request_id: u64) {
    let Ok(opening) = connection.open_bi().await else {
        return;
    };
    let Ok((mut request, mut response)) = opening.await else {
        return;
    };
    let fetch = moqt::JoiningFetch {
        request_id,
        joining_request_id,
        joining_start_groups: 0,
    };
    if request
        .write_all(&moqt::encode_joining_fetch(&fetch).unwrap_or_default())
        .await
        .is_err()
    {
        return;
    }
    if request.finish().await.is_err() {
        return;
    }
    if moqt::decode_fetch_ok(&read_all_stream(&mut response).await.unwrap_or_default()).is_err() {
        return;
    }
}

async fn read_all_stream(stream: &mut wtransport::stream::RecvStream) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    let mut buffer = vec![0_u8; 16 * 1024];
    while let Some(read) = stream.read(&mut buffer).await? {
        output.extend_from_slice(&buffer[..read]);
        if output.len() > 16 * 1024 * 1024 {
            anyhow::bail!("MOQT stream is too large");
        }
    }
    Ok(output)
}

pub fn media_object(
    track: impl Into<String>,
    group_id: u64,
    object_id: u64,
    sequence: u64,
    timestamp_us: u64,
    duration_us: Option<u64>,
    priority: ObjectPriority,
    payload_kind: PayloadKind,
    payload: Vec<u8>,
) -> MediaObject {
    MediaObject {
        header: MediaObjectHeader {
            track: TrackName(track.into()),
            group_id,
            object_id,
            sequence,
            timing: MediaObjectTiming::legacy(timestamp_us),
            duration_us,
            priority,
            payload_kind,
        },
        payload,
    }
}

pub fn namespace_for(session: &CreateSessionResponse) -> Namespace {
    session.namespace.clone()
}

/// Checks a local encoder configuration against the profile policy returned
/// with a signaling session.
pub fn video_profile_is_allowed(
    session: &CreateSessionResponse,
    profile: &moqcast_core::VideoCodecCapability,
) -> bool {
    session.selected.allows_video_profile(profile)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_packet_loss_signal_uses_sampling_delta() {
        assert_eq!(packet_loss_per_mille(None, 100, 20), None);
        assert_eq!(packet_loss_per_mille(Some((100, 20)), 200, 30), Some(100));
        assert_eq!(packet_loss_per_mille(Some((200, 30)), 200, 30), None);
    }

    #[test]
    fn reconnect_policy_starts_with_web_interval_and_caps_growth() {
        let policy = NativeReconnectPolicy::default();
        assert_eq!(policy.delay_for_attempt(0), Duration::from_secs(1));
        assert_eq!(policy.delay_for_attempt(1), Duration::from_secs(2));
        assert_eq!(policy.delay_for_attempt(20), Duration::from_secs(10));
    }

    #[test]
    fn jitter_buffer_reorders_and_skips_a_bounded_missing_sequence() {
        let mut buffer = NativeMediaJitterBuffer::new(2);
        let object = |sequence| {
            media_object(
                "camera/main/video",
                0,
                sequence,
                sequence,
                1,
                Some(1),
                ObjectPriority::VideoDelta,
                PayloadKind::EncodedVideoChunk,
                vec![],
            )
        };
        assert_eq!(buffer.push(object(10)).len(), 1);
        assert!(buffer.push(object(12)).is_empty());
        let ready = buffer.push(object(11));
        assert_eq!(
            ready
                .iter()
                .map(|object| object.header.sequence)
                .collect::<Vec<_>>(),
            vec![11, 12]
        );
        assert!(buffer.push(object(14)).is_empty());
        let ready = buffer.push(object(15));
        assert_eq!(ready[0].header.sequence, 14);
        assert_eq!(buffer.stats().dropped_gap_objects, 1);
    }

    #[test]
    fn qoe_wire_event_has_required_signaling_identity() {
        let report = NativeSubscriberQoeReport {
            track: "camera/main/video".into(),
            receive_kbps: 12.5,
            decode_fps: 30.0,
            paint_fps: 30.0,
            ..Default::default()
        };
        let json = serde_json::to_value(SubscriberQoeReportEvent {
            event_type: "subscriber.qoe.report",
            session_id: "session",
            publisher_id: "publisher",
            report: &report,
        })
        .expect("serialize QoE report");
        assert_eq!(json["type"], "subscriber.qoe.report");
        assert_eq!(json["session_id"], "session");
        assert_eq!(json["publisher_id"], "publisher");
        assert_eq!(json["track"], "camera/main/video");
    }

    #[test]
    fn parses_track_catalog_events_for_native_shells() {
        let event = parse_native_signaling_event(
            r#"{"type":"track.published","track":{"namespace":{"tenant_id":"demo","room_id":"room","publisher_id":"camera"},"track":"camera/main/video","kind":"video","codec":"vp8","width":1280,"height":720,"fps":30,"bitrate_bps":1000000}}"#,
        )
        .expect("parse event");
        let Some(NativeSignalingEvent::TrackPublished(track)) = event else {
            panic!("expected published track event");
        };
        assert_eq!(track.namespace.publisher_id.0, "camera");
        assert_eq!(track.track, "camera/main/video");
    }
    use moqcast_core::{CURRENT_MEDIA_PROTOCOL, ENCODED_FRAME_OBJECT_FORMAT};

    #[test]
    fn subscriber_request_preserves_target_publisher() {
        let request = SessionRequest {
            role: SessionRole::Subscriber,
            tenant_id: "demo".to_string(),
            room_id: "room".to_string(),
            user_id: "viewer".to_string(),
            target_publisher_id: Some("camera-01".to_string()),
            capabilities: ClientCapabilities {
                transports: vec!["webtransport".to_string()],
                moq_draft: "draft-18".to_string(),
                object_formats: vec![ENCODED_FRAME_OBJECT_FORMAT.to_string()],
                media_protocols: vec![CURRENT_MEDIA_PROTOCOL],
                video_codecs: Vec::new(),
                audio_codecs: Vec::new(),
                tracks: Vec::new(),
            },
        }
        .into_wire();
        assert_eq!(
            request.target_publisher_id,
            Some(UserId("camera-01".to_string()))
        );
    }

    #[test]
    fn subscriber_session_config_builds_wire_request() {
        let config = NativeSubscriberSessionConfig {
            tenant_id: "demo".to_string(),
            room_id: "room".to_string(),
            user_id: "viewer".to_string(),
            publisher_id: "camera-01".to_string(),
            video_profiles: vec![NativeVideoProfile {
                track: "camera/main/video".to_string(),
                codec: "VP8".to_string(),
                width: 1280,
                height: 720,
                fps: 30,
                bitrate_bps: 1_000_000,
            }],
            audio_profiles: vec![NativeAudioProfile {
                track: "microphone/main/audio".to_string(),
                codec: "Opus".to_string(),
                sample_rate: 48_000,
                channels: 2,
                bitrate_bps: None,
            }],
        };

        let request = SessionRequest {
            role: SessionRole::Subscriber,
            tenant_id: config.tenant_id,
            room_id: config.room_id,
            user_id: config.user_id,
            target_publisher_id: Some(config.publisher_id),
            capabilities: native_client_capabilities(
                &config.video_profiles,
                &config.audio_profiles,
            ),
        }
        .into_wire();

        assert_eq!(
            request.target_publisher_id,
            Some(UserId("camera-01".into()))
        );
        assert_eq!(
            request.capabilities.tracks,
            vec![
                TrackName("camera/main/video".to_string()),
                TrackName("microphone/main/audio".to_string())
            ]
        );
        assert_eq!(request.capabilities.video_codecs[0].codec, "vp8");
        assert_eq!(request.capabilities.audio_codecs[0].codec, "opus");
    }

    #[test]
    fn moqt_selection_is_accepted_before_connecting() {
        let session = CreateSessionResponse {
            schema_version: moqcast_core::PROTOCOL_SCHEMA_VERSION,
            session_id: "00000000-0000-0000-0000-000000000000"
                .parse()
                .expect("valid UUID"),
            endpoint: "https://relay.example.test/moq".to_string(),
            namespace: Namespace {
                tenant_id: "demo".to_string(),
                room_id: RoomId("room".to_string()),
                publisher_id: UserId("publisher".to_string()),
            },
            token: "mcdev.role=publisher;tenant=demo;room=room;publisher=publisher;session=x"
                .to_string(),
            media_certificate_hash: None,
            congestion_policy: MediaCongestionPolicy::default(),
            selected: moqcast_core::SelectedCapabilities {
                transport: "webtransport".to_string(),
                moq_draft: "draft-18".to_string(),
                object_format: ENCODED_FRAME_OBJECT_FORMAT.to_string(),
                media_protocol: moqcast_core::MediaProtocolVersion::Moqt,
                video_codec: None,
                audio_codec: None,
                allowed_video_profiles: Vec::new(),
            },
        };

        assert!(ensure_supported_media_protocol(&session).is_ok());
    }

    #[test]
    fn native_capabilities_are_built_from_media_profiles() {
        let video = NativeVideoProfile {
            track: "camera/main/video".to_string(),
            codec: "VP8".to_string(),
            width: 1280,
            height: 720,
            fps: 30,
            bitrate_bps: 1_000_000,
        };
        let audio = NativeAudioProfile {
            track: "microphone/main/audio".to_string(),
            codec: "Opus".to_string(),
            sample_rate: 48_000,
            channels: 2,
            bitrate_bps: Some(48_000),
        };

        let capabilities = native_client_capabilities(&[video], &[audio]);

        assert_eq!(capabilities.moq_draft, moqcast_core::MOQ_DRAFT_VERSION);
        assert_eq!(
            capabilities.object_formats,
            vec![ENCODED_FRAME_OBJECT_FORMAT.to_string()]
        );
        assert_eq!(capabilities.media_protocols, vec![CURRENT_MEDIA_PROTOCOL]);
        assert_eq!(capabilities.video_codecs[0].codec, "vp8");
        assert_eq!(capabilities.audio_codecs[0].codec, "opus");
        assert_eq!(
            capabilities.tracks,
            vec![
                TrackName("camera/main/video".to_string()),
                TrackName("microphone/main/audio".to_string())
            ]
        );
    }

    #[test]
    fn track_catalog_entries_match_signaling_shape() {
        let namespace = Namespace {
            tenant_id: "demo".to_string(),
            room_id: RoomId("room".to_string()),
            publisher_id: UserId("publisher".to_string()),
        };
        let video = NativeVideoProfile {
            track: "camera/main/video".to_string(),
            codec: "h264".to_string(),
            width: 1920,
            height: 1080,
            fps: 30,
            bitrate_bps: 2_000_000,
        };
        let audio = NativeAudioProfile {
            track: "microphone/main/audio".to_string(),
            codec: "opus".to_string(),
            sample_rate: 48_000,
            channels: 2,
            bitrate_bps: Some(64_000),
        };

        let tracks = track_catalog_entries(&namespace, &[video], &[audio]);

        assert_eq!(tracks.len(), 2);
        assert_eq!(tracks[0].namespace, namespace);
        assert_eq!(tracks[0].kind, "video");
        assert_eq!(tracks[0].width, Some(1920));
        assert_eq!(tracks[1].kind, "audio");
        assert_eq!(tracks[1].bitrate_bps, Some(64_000));
    }

    #[test]
    fn mca1_audio_payload_round_trips() {
        let payload = encode_mca1_audio_payload(
            &[1, 2, 3],
            AudioPayloadConfig {
                sample_rate: 48_000,
                channels: 2,
            },
        )
        .expect("valid MCA1 payload");

        assert_eq!(
            payload,
            vec![b'M', b'C', b'A', b'1', 0xbb, 0x80, 2, 0, 1, 2, 3]
        );
        let decoded = decode_mca1_audio_payload(&payload).expect("decode MCA1");
        assert_eq!(
            decoded.config,
            AudioPayloadConfig {
                sample_rate: 48_000,
                channels: 2
            }
        );
        assert_eq!(decoded.packet, &[1, 2, 3]);
    }

    #[test]
    fn native_sender_controller_defaults_video_delta_to_stream_first() {
        let controller = NativeSenderController::new(NativeSenderControllerConfig::default());

        let decision = controller.decide(
            ObjectPriority::VideoDelta,
            PayloadKind::EncodedVideoChunk,
            400,
            1200,
        );

        assert!(!decision.prefer_datagram);
        assert!(!decision.fallback_to_stream);
    }

    #[test]
    fn native_sender_controller_can_enable_datagram_first_for_video_delta() {
        let controller = NativeSenderController::new(NativeSenderControllerConfig {
            video_delta_transport_mode: VideoDeltaTransportMode::DatagramFirst,
        });

        let decision = controller.decide(
            ObjectPriority::VideoDelta,
            PayloadKind::EncodedVideoChunk,
            400,
            1200,
        );

        assert!(decision.prefer_datagram);
        assert!(!decision.fallback_to_stream);
    }

    #[test]
    fn native_sender_controller_falls_back_when_datagram_is_too_large() {
        let controller = NativeSenderController::new(NativeSenderControllerConfig {
            video_delta_transport_mode: VideoDeltaTransportMode::DatagramFirst,
        });

        let decision = controller.decide(
            ObjectPriority::VideoDelta,
            PayloadKind::EncodedVideoChunk,
            2000,
            1200,
        );

        assert!(decision.prefer_datagram);
        assert!(decision.fallback_to_stream);
    }

    #[test]
    fn native_sender_controller_prefers_datagram_for_audio_batches() {
        let controller = NativeSenderController::new(NativeSenderControllerConfig::default());

        let decision = controller.decide(
            ObjectPriority::Audio,
            PayloadKind::EncodedAudioBatch,
            200,
            1200,
        );

        assert!(decision.prefer_datagram);
        assert!(!decision.fallback_to_stream);
    }

    #[test]
    fn native_sender_controller_keeps_keyframes_on_stream() {
        let controller = NativeSenderController::new(NativeSenderControllerConfig {
            video_delta_transport_mode: VideoDeltaTransportMode::DatagramFirst,
        });

        let decision = controller.decide(
            ObjectPriority::VideoKeyframe,
            PayloadKind::EncodedVideoChunk,
            400,
            1200,
        );

        assert!(!decision.prefer_datagram);
        assert!(!decision.fallback_to_stream);
    }

    #[test]
    fn native_sender_controller_exposes_the_shared_congestion_policy_decision() {
        let controller = NativeSenderController::new(NativeSenderControllerConfig::default());
        let decision = controller.decide_with_congestion(
            ObjectPriority::VideoDelta,
            PayloadKind::EncodedVideoChunk,
            400,
            1200,
            MediaCongestionSignals {
                write_p95_ms: 140,
                pending_objects: 0,
                oldest_object_age_ms: 0,
            },
        );

        assert_eq!(decision.congestion.state, MediaCongestionState::Congested);
        assert_eq!(decision.congestion.video_delta_max_age_ms, Some(120));
    }

    #[test]
    fn native_sender_controller_matches_web_datagram_priority_policy() {
        let stream_first = NativeSenderController::new(NativeSenderControllerConfig::default());
        let datagram_first = NativeSenderController::new(NativeSenderControllerConfig {
            video_delta_transport_mode: VideoDeltaTransportMode::DatagramFirst,
        });

        let audio = stream_first.decide(
            ObjectPriority::Audio,
            PayloadKind::EncodedAudioBatch,
            400,
            1_200,
        );
        let keyframe = datagram_first.decide(
            ObjectPriority::VideoKeyframe,
            PayloadKind::EncodedVideoChunk,
            400,
            1_200,
        );
        let delta = datagram_first.decide(
            ObjectPriority::VideoDelta,
            PayloadKind::EncodedVideoChunk,
            400,
            1_200,
        );

        assert!(audio.prefer_datagram);
        assert!(!keyframe.prefer_datagram);
        assert!(delta.prefer_datagram);
    }

    #[test]
    fn parses_publisher_adaptation_request_control_event() {
        let event = parse_publisher_control_event(
            r#"{"type":"publisher.adaptation.request","publisher_id":"camera-01","track":"camera/main/video","target_state":"congested","source":"subscriber_qoe","reason":"subscriber_qoe_aggregate_congested","sample_count":3,"bad_sample_count":2,"severe_sample_count":0,"max_score":62,"avg_score":48}"#,
        )
        .expect("parse control event")
        .expect("known control event");

        assert_eq!(
            event,
            NativePublisherControlEvent::AdaptationRequest(NativeAdaptationRequest {
                publisher_id: "camera-01".to_string(),
                track: "camera/main/video".to_string(),
                target_state: NativeCongestionState::Congested,
                source: Some("subscriber_qoe".to_string()),
                reason: "subscriber_qoe_aggregate_congested".to_string(),
                sample_count: 3,
                bad_sample_count: 2,
                severe_sample_count: 0,
                max_score: Some(62),
                avg_score: Some(48),
            })
        );
    }

    #[test]
    fn parses_keyframe_request_control_event() {
        let event = parse_publisher_control_event(
            r#"{"type":"video.keyframe.request","publisher_id":"camera-01","track":"camera/main/video","reason":"decoder_error","requested_by":"viewer-01"}"#,
        )
        .expect("parse control event")
        .expect("known control event");

        assert_eq!(
            event,
            NativePublisherControlEvent::KeyframeRequest(NativeKeyframeRequest {
                publisher_id: Some("camera-01".to_string()),
                track: "camera/main/video".to_string(),
                reason: Some("decoder_error".to_string()),
                requested_by: Some("viewer-01".to_string()),
            })
        );
    }

    #[test]
    fn ignores_non_control_signaling_events() {
        let event = parse_publisher_control_event(r#"{"type":"room.snapshot","tracks":[]}"#)
            .expect("parse non-control event");

        assert_eq!(event, None);
    }
}
