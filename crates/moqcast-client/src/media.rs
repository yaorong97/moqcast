//! Media descriptions, congestion policy adapters, and payload helpers.

use anyhow::{Context, Result};
use moqcast_core::{
    AudioCodecCapability, ClientCapabilities, CreateSessionResponse, MediaCongestionDecision,
    MediaCongestionPolicy, MediaCongestionSignals, MediaCongestionState, MediaCongestionTracker,
    MediaObjectHeader, MediaObjectTiming, MediaRateTransportSignals, MediaTransportSignals,
    Namespace, ObjectPriority, PayloadKind, TrackName, VideoCodecCapability,
    CURRENT_MEDIA_PROTOCOL, ENCODED_FRAME_OBJECT_FORMAT, MOQ_DRAFT_VERSION,
};
use moqcast_transport::MediaObject;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
pub const MCA1_AUDIO_PAYLOAD_HEADER_LEN: usize = 8;
pub(crate) fn object_age_ms(capture_timestamp_us: u64) -> u64 {
    if capture_timestamp_us == 0 {
        return 0;
    }
    let now_us = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_micros() as u64)
        .unwrap_or(capture_timestamp_us);
    now_us.saturating_sub(capture_timestamp_us) / 1_000
}

pub(crate) fn packet_loss_per_mille(
    previous: Option<(u64, u64)>,
    sent: u64,
    lost: u64,
) -> Option<u16> {
    previous.and_then(|(previous_sent, previous_lost)| {
        let sent_delta = sent.saturating_sub(previous_sent);
        let lost_delta = lost.saturating_sub(previous_lost);
        (sent_delta > 0).then(|| (lost_delta.saturating_mul(1_000) / sent_delta).min(1_000) as u16)
    })
}

pub(crate) fn percentile_ms(values: &[u64], quantile: f64) -> u64 {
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

    pub(crate) fn decide_with_media_decision(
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
    pub(crate) fn congestion_signals(self) -> MediaTransportSignals {
        MediaTransportSignals {
            smoothed_rtt_ms: self.smoothed_rtt_ms,
            packet_loss_per_mille: self.packet_loss_per_mille,
            estimated_send_rate_kbps: None,
            pto_count: self.pto_count.unwrap_or_default(),
        }
    }

    pub(crate) fn rate_signals(self) -> MediaRateTransportSignals {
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
    use moqcast_core::{
        MediaCongestionSignals, MediaCongestionState, Namespace, ObjectPriority, PayloadKind,
        RoomId, TrackName, UserId,
    };
    use std::time::Duration;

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
}
