#![recursion_limit = "256"]

//! Shared MoqCast domain types.

pub mod protocol;

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use hmac::{Hmac, Mac};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::time::{SystemTime, UNIX_EPOCH};
use thiserror::Error;
use uuid::Uuid;

pub const MOQ_DRAFT_VERSION: &str = "draft-18";
/// Capability value used by clients carrying encoded media objects.
pub const ENCODED_FRAME_OBJECT_FORMAT: &str = "encoded-frame-v3";
/// The only application media mapping this workspace currently supports.
pub const CURRENT_MEDIA_PROTOCOL_CAPABILITY: &str = "moqt";

/// Application media mapping selected during session negotiation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MediaProtocolVersion {
    Moqt,
}

impl MediaProtocolVersion {
    pub const fn capability(self) -> &'static str {
        match self {
            Self::Moqt => CURRENT_MEDIA_PROTOCOL_CAPABILITY,
        }
    }
}

pub const CURRENT_MEDIA_PROTOCOL: MediaProtocolVersion = MediaProtocolVersion::Moqt;
pub const PROTOCOL_SCHEMA_VERSION: u16 = 1;
pub const MAX_NAMESPACE_COMPONENT_LENGTH: usize = 256;

pub fn is_valid_namespace_component(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_NAMESPACE_COMPONENT_LENGTH
        && value.chars().all(|character| {
            character.is_ascii_alphanumeric() || matches!(character, '.' | '_' | '-' | ':' | '@')
        })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SessionRole {
    Publisher,
    Subscriber,
}

type HmacSha256 = Hmac<Sha256>;

/// Claims shared by Signaling (issuer) and Relay (verifier).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MediaTokenClaims {
    pub session_id: Uuid,
    pub role: SessionRole,
    pub tenant_id: String,
    pub room_id: String,
    pub publisher_id: String,
    pub exp: u64,
}

impl MediaTokenClaims {
    pub fn namespace(&self) -> Namespace {
        Namespace {
            tenant_id: self.tenant_id.clone(),
            room_id: RoomId(self.room_id.clone()),
            publisher_id: UserId(self.publisher_id.clone()),
        }
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum MediaTokenError {
    #[error("invalid token")]
    Invalid,
    #[error("invalid token signature")]
    InvalidSignature,
    #[error("expired token")]
    Expired,
    #[error("token serialization failed")]
    Serialization,
}

pub fn sign_media_token(
    claims: &MediaTokenClaims,
    secret: &str,
) -> Result<String, MediaTokenError> {
    let payload = serde_json::to_vec(claims).map_err(|_| MediaTokenError::Serialization)?;
    let payload = URL_SAFE_NO_PAD.encode(payload);
    let signature = sign_token_payload(payload.as_bytes(), secret.as_bytes());
    Ok(format!(
        "mct1.{payload}.{}",
        URL_SAFE_NO_PAD.encode(signature)
    ))
}

/// Verifies a production `mct1` HMAC token when `secret` is configured. In
/// local development without a secret it accepts only the explicit `mcdev`
/// token format, never unsigned production tokens.
pub fn verify_media_token(
    token: &str,
    secret: Option<&str>,
) -> Result<MediaTokenClaims, MediaTokenError> {
    match secret.filter(|secret| !secret.trim().is_empty()) {
        Some(secret) => verify_signed_media_token(token, secret),
        None => parse_dev_media_token(token),
    }
}

pub fn dev_media_token(session_id: Uuid, role: SessionRole, namespace: &Namespace) -> String {
    format!(
        "mcdev.role={};tenant={};room={};publisher={};session={}",
        match role {
            SessionRole::Publisher => "publisher",
            SessionRole::Subscriber => "subscriber",
        },
        namespace.tenant_id,
        namespace.room_id.0,
        namespace.publisher_id.0,
        session_id
    )
}

fn verify_signed_media_token(
    token: &str,
    secret: &str,
) -> Result<MediaTokenClaims, MediaTokenError> {
    let body = token
        .strip_prefix("mct1.")
        .ok_or(MediaTokenError::Invalid)?;
    let (payload, signature) = body.split_once('.').ok_or(MediaTokenError::Invalid)?;
    let actual = URL_SAFE_NO_PAD
        .decode(signature.as_bytes())
        .map_err(|_| MediaTokenError::Invalid)?;
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts any key length");
    mac.update(payload.as_bytes());
    if mac.verify_slice(&actual).is_err() {
        return Err(MediaTokenError::InvalidSignature);
    }
    let payload = URL_SAFE_NO_PAD
        .decode(payload.as_bytes())
        .map_err(|_| MediaTokenError::Invalid)?;
    let claims = serde_json::from_slice::<MediaTokenClaims>(&payload)
        .map_err(|_| MediaTokenError::Invalid)?;
    if !claims_have_valid_namespace(&claims) {
        return Err(MediaTokenError::Invalid);
    }
    if claims.exp <= unix_seconds() {
        return Err(MediaTokenError::Expired);
    }
    Ok(claims)
}

fn parse_dev_media_token(token: &str) -> Result<MediaTokenClaims, MediaTokenError> {
    let body = token
        .strip_prefix("mcdev.")
        .ok_or(MediaTokenError::Invalid)?;
    let fields = body
        .split(';')
        .filter_map(|part| part.split_once('='))
        .collect::<std::collections::HashMap<_, _>>();
    let role = match fields.get("role").copied() {
        Some("publisher") => SessionRole::Publisher,
        Some("subscriber") => SessionRole::Subscriber,
        _ => return Err(MediaTokenError::Invalid),
    };
    let session_id = fields
        .get("session")
        .and_then(|value| Uuid::parse_str(value).ok())
        .ok_or(MediaTokenError::Invalid)?;
    let tenant_id = fields
        .get("tenant")
        .ok_or(MediaTokenError::Invalid)?
        .to_string();
    let room_id = fields
        .get("room")
        .ok_or(MediaTokenError::Invalid)?
        .to_string();
    let publisher_id = fields
        .get("publisher")
        .ok_or(MediaTokenError::Invalid)?
        .to_string();
    if !is_valid_namespace_component(&tenant_id)
        || !is_valid_namespace_component(&room_id)
        || !is_valid_namespace_component(&publisher_id)
    {
        return Err(MediaTokenError::Invalid);
    }
    Ok(MediaTokenClaims {
        session_id,
        role,
        tenant_id,
        room_id,
        publisher_id,
        exp: u64::MAX,
    })
}

fn claims_have_valid_namespace(claims: &MediaTokenClaims) -> bool {
    is_valid_namespace_component(&claims.tenant_id)
        && is_valid_namespace_component(&claims.room_id)
        && is_valid_namespace_component(&claims.publisher_id)
}

fn sign_token_payload(payload: &[u8], secret: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(secret).expect("HMAC accepts any key length");
    mac.update(payload);
    mac.finalize().into_bytes().to_vec()
}

fn unix_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
pub struct RoomId(pub String);

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
pub struct UserId(pub String);

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
pub struct TrackName(pub String);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Namespace {
    pub tenant_id: String,
    pub room_id: RoomId,
    pub publisher_id: UserId,
}

impl Namespace {
    /// MoqCast's fixed structured namespace shape.
    pub fn as_moq_path(&self) -> String {
        format!(
            "tenant/{}/room/{}/publisher/{}",
            self.tenant_id, self.room_id.0, self.publisher_id.0
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrackDescriptor {
    pub name: TrackName,
    pub kind: TrackKind,
    pub codec: CodecDescriptor,
    pub layer: Option<TrackLayer>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TrackKind {
    Video,
    Audio,
    Data,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CodecDescriptor {
    pub codec: String,
    pub clock_rate: Option<u32>,
    pub channels: Option<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrackLayer {
    pub id: String,
    pub width: Option<u32>,
    pub height: Option<u32>,
    pub fps: Option<u32>,
    pub bitrate_bps: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MediaObjectHeader {
    pub track: TrackName,
    pub group_id: u64,
    pub object_id: u64,
    pub sequence: u64,
    /// Wall-clock timestamps used for end-to-end QoE. They are distinct from
    /// decoder presentation timestamps, which remain codec/payload specific.
    pub timing: MediaObjectTiming,
    pub duration_us: Option<u64>,
    pub priority: ObjectPriority,
    pub payload_kind: PayloadKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct MediaObjectTiming {
    /// Time at which the source frame or audio samples were captured.
    pub capture_timestamp_us: u64,
    /// Time at which encoding completed and the media object was assembled.
    pub encode_timestamp_us: u64,
    /// Time at which the object entered the transport send path.
    pub send_timestamp_us: u64,
    /// Time at which the Relay completed decoding the publisher object.
    pub relay_ingest_timestamp_us: u64,
    /// Time at which the Relay enqueued the object for subscriber fanout.
    pub relay_fanout_timestamp_us: u64,
}

impl MediaObjectTiming {
    /// Convenience constructor for callers which only have one wall-clock
    /// timestamp available for all media lifecycle stages.
    pub const fn legacy(timestamp_us: u64) -> Self {
        Self {
            capture_timestamp_us: timestamp_us,
            encode_timestamp_us: timestamp_us,
            send_timestamp_us: timestamp_us,
            relay_ingest_timestamp_us: 0,
            relay_fanout_timestamp_us: 0,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObjectPriority {
    Audio,
    VideoKeyframe,
    VideoDelta,
    Metadata,
}

/// Delivery policy derived solely from object semantics. Transports may fall
/// back to a reliable stream when a datagram cannot be sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObjectDelivery {
    ReliableStream,
    DatagramPreferred,
}

impl ObjectPriority {
    /// Audio and video keyframes are required for decoder recovery. Video
    /// deltas stay on reliable stream by default so public playback stays
    /// smooth under weak WAN links.
    pub const fn delivery(self) -> ObjectDelivery {
        match self {
            Self::VideoDelta => ObjectDelivery::ReliableStream,
            Self::Audio | Self::VideoKeyframe | Self::Metadata => ObjectDelivery::ReliableStream,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PayloadKind {
    EncodedVideoChunk,
    EncodedAudioBatch,
    MetadataJson,
}

/// Shared application-level congestion policy. QUIC remains responsible for
/// transport congestion control; this policy maps its observable symptoms to
/// media-aware actions that every MoqCast client can apply consistently.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct MediaCongestionPolicy {
    #[serde(flatten)]
    pub thresholds: CongestionThresholds,
    #[serde(flatten)]
    pub queue_limits: CongestionQueueLimits,
    #[serde(flatten)]
    pub profile_actions: CongestionProfileActions,
    #[serde(flatten)]
    pub timing: CongestionTiming,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct CongestionThresholds {
    pub write_sample_window: u32,
    pub guarded_write_p95_ms: u64,
    pub congested_write_p95_ms: u64,
    pub severe_write_p95_ms: u64,
    pub guarded_rtt_ms: u64,
    pub congested_rtt_ms: u64,
    pub severe_rtt_ms: u64,
    pub guarded_loss_per_mille: u16,
    pub congested_loss_per_mille: u16,
    pub severe_loss_per_mille: u16,
    pub severe_pto_count: u32,
    /// Queueing delay thresholds used by the media rate controller. These are
    /// separate from RTT thresholds because min-RTT subtraction is optional.
    pub guarded_queue_delay_ms: u64,
    pub congested_queue_delay_ms: u64,
    pub severe_queue_delay_ms: u64,
    pub rate_congested_pto_count: u32,
    pub rate_severe_pto_count: u32,
    pub send_rate_safety_margin_per_mille: u16,
    pub guarded_pending_objects: usize,
    pub congested_pending_objects: usize,
    pub severe_pending_objects: usize,
    pub guarded_object_age_ms: u64,
    pub congested_object_age_ms: u64,
    pub severe_object_age_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct CongestionQueueLimits {
    pub max_pending_objects: usize,
    pub guarded_pending_limit: usize,
    pub congested_pending_limit: usize,
    pub severe_pending_limit: usize,
    pub normal_delta_max_age_ms: u64,
    pub guarded_delta_max_age_ms: u64,
    pub congested_delta_max_age_ms: u64,
    pub severe_delta_max_age_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct CongestionProfileActions {
    pub guarded_video_profile_downshift_steps: u8,
    pub congested_video_profile_downshift_steps: u8,
    pub severe_video_profile_downshift_steps: u8,
    pub guarded_video_fps_scale_per_mille: u16,
    pub congested_video_fps_scale_per_mille: u16,
    pub severe_video_fps_scale_per_mille: u16,
    pub guarded_video_bitrate_scale_per_mille: u16,
    pub congested_video_bitrate_scale_per_mille: u16,
    pub severe_video_bitrate_scale_per_mille: u16,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct CongestionTiming {
    pub promote_hold_ms: u64,
    pub recovery_hold_ms: u64,
    pub profile_min_switch_interval_ms: u64,
    pub profile_downgrade_hold_ms: u64,
    pub profile_upgrade_hold_ms: u64,
}

impl Default for MediaCongestionPolicy {
    fn default() -> Self {
        Self {
            thresholds: CongestionThresholds {
                write_sample_window: 64,
                guarded_write_p95_ms: 60,
                congested_write_p95_ms: 120,
                severe_write_p95_ms: 250,
                guarded_rtt_ms: 250,
                congested_rtt_ms: 500,
                severe_rtt_ms: 1_000,
                guarded_loss_per_mille: 10,
                congested_loss_per_mille: 30,
                severe_loss_per_mille: 100,
                severe_pto_count: 3,
                guarded_queue_delay_ms: 50,
                congested_queue_delay_ms: 100,
                severe_queue_delay_ms: 200,
                rate_congested_pto_count: 1,
                rate_severe_pto_count: 2,
                send_rate_safety_margin_per_mille: 800,
                guarded_pending_objects: 4,
                congested_pending_objects: 6,
                severe_pending_objects: 8,
                guarded_object_age_ms: 300,
                congested_object_age_ms: 600,
                severe_object_age_ms: 1_000,
            },
            queue_limits: CongestionQueueLimits {
                max_pending_objects: 8,
                guarded_pending_limit: 6,
                congested_pending_limit: 4,
                severe_pending_limit: 1,
                normal_delta_max_age_ms: 250,
                guarded_delta_max_age_ms: 180,
                congested_delta_max_age_ms: 120,
                severe_delta_max_age_ms: 80,
            },
            profile_actions: CongestionProfileActions {
                guarded_video_profile_downshift_steps: 1,
                congested_video_profile_downshift_steps: 2,
                severe_video_profile_downshift_steps: 3,
                guarded_video_fps_scale_per_mille: 1_000,
                congested_video_fps_scale_per_mille: 800,
                severe_video_fps_scale_per_mille: 500,
                guarded_video_bitrate_scale_per_mille: 800,
                congested_video_bitrate_scale_per_mille: 600,
                severe_video_bitrate_scale_per_mille: 400,
            },
            timing: CongestionTiming {
                promote_hold_ms: 500,
                recovery_hold_ms: 15_000,
                profile_min_switch_interval_ms: 1_000,
                profile_downgrade_hold_ms: 500,
                profile_upgrade_hold_ms: 45_000,
            },
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MediaCongestionState {
    Normal,
    Guarded,
    Congested,
    Severe,
}

impl MediaCongestionState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::Guarded => "guarded",
            Self::Congested => "congested",
            Self::Severe => "severe",
        }
    }

    pub const fn rank(self) -> u8 {
        match self {
            Self::Normal => 0,
            Self::Guarded => 1,
            Self::Congested => 2,
            Self::Severe => 3,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MediaCongestionSignals {
    pub write_p95_ms: u64,
    pub pending_objects: usize,
    pub oldest_object_age_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MediaTransportSignals {
    pub smoothed_rtt_ms: Option<u64>,
    pub packet_loss_per_mille: Option<u16>,
    pub estimated_send_rate_kbps: Option<u32>,
    pub pto_count: u32,
}

/// How a media rate controller should be consumed by a platform shell.
///
/// `Shadow` produces a complete estimate without changing an encoder. This is
/// the default while a platform validates its transport metrics under netem.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MediaRateControlMode {
    Off,
    #[default]
    Shadow,
    Enforced,
}

impl MediaRateControlMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Shadow => "shadow",
            Self::Enforced => "enforced",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MediaRateConfidence {
    Low,
    Medium,
    High,
}

impl MediaRateConfidence {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Low => "low",
            Self::Medium => "medium",
            Self::High => "high",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MediaRateSource {
    QuicEstimate,
    AcknowledgedGoodput,
    RelayIngressGoodput,
    CurrentBitrate,
}

impl MediaRateSource {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::QuicEstimate => "quic_estimate",
            Self::AcknowledgedGoodput => "acknowledged_goodput",
            Self::RelayIngressGoodput => "relay_ingress_goodput",
            Self::CurrentBitrate => "current_bitrate",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MediaRateMeasurementSource {
    Quic,
    RelayIngress,
}

/// Platform-provided transport metrics for the shared media rate controller.
///
/// Every field is optional because WebTransport, Quinn and mobile transport
/// implementations expose different subsets. A missing metric is not a zero
/// metric and must never be fabricated by an adapter.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MediaRateTransportSignals {
    pub packet_loss_per_mille: Option<u16>,
    pub queue_delay_ms: Option<u64>,
    pub pto_count: Option<u32>,
    pub congestion_window_bytes: Option<u64>,
    pub congestion_events: Option<u64>,
    pub estimated_send_rate_kbps: Option<u32>,
    pub acknowledged_goodput_kbps: Option<u32>,
    pub at_send_capacity: Option<bool>,
    pub measurement_source: Option<MediaRateMeasurementSource>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MediaRateObservation {
    pub now_ms: u64,
    pub current_bitrate_bps: u32,
    pub congestion: MediaCongestionSignals,
    pub transport: MediaRateTransportSignals,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct MediaRatePolicy {
    pub min_bitrate_bps: u32,
    pub max_bitrate_bps: u32,
    pub transport_reserve_bps: u32,
    pub capacity_safety_margin: f64,
    pub ewma_alpha: f64,
    pub guarded_decrease_factor: f64,
    pub congested_decrease_factor: f64,
    pub severe_decrease_factor: f64,
    pub healthy_samples_before_increase: u32,
    pub increase_factor: f64,
    pub capacity_validity_ms: u64,
    pub guarded_queue_delay_ms: u64,
    pub congested_queue_delay_ms: u64,
    pub severe_queue_delay_ms: u64,
    pub congested_pto_count: u32,
    pub severe_pto_count: u32,
}

impl Default for MediaRatePolicy {
    fn default() -> Self {
        Self {
            min_bitrate_bps: 300_000,
            max_bitrate_bps: 1_200_000,
            transport_reserve_bps: 64_000,
            capacity_safety_margin: 0.8,
            ewma_alpha: 0.35,
            guarded_decrease_factor: 0.9,
            congested_decrease_factor: 0.78,
            severe_decrease_factor: 0.62,
            healthy_samples_before_increase: 10,
            increase_factor: 1.08,
            capacity_validity_ms: 10_000,
            guarded_queue_delay_ms: 50,
            congested_queue_delay_ms: 100,
            severe_queue_delay_ms: 200,
            congested_pto_count: 1,
            severe_pto_count: 2,
        }
    }
}

impl MediaRatePolicy {
    pub fn from_congestion_policy(congestion_policy: MediaCongestionPolicy) -> Self {
        let mut policy = Self::default();
        policy.guarded_queue_delay_ms = congestion_policy.thresholds.guarded_queue_delay_ms;
        policy.congested_queue_delay_ms = congestion_policy.thresholds.congested_queue_delay_ms;
        policy.severe_queue_delay_ms = congestion_policy.thresholds.severe_queue_delay_ms;
        policy.congested_pto_count = congestion_policy.thresholds.rate_congested_pto_count;
        policy.severe_pto_count = congestion_policy.thresholds.rate_severe_pto_count;
        policy
    }

    /// Uses the shared defaults while respecting a platform encoder's nominal
    /// ceiling. Native shells currently have one active encoder profile, so
    /// they must not probe above its configured bitrate.
    pub fn for_nominal_bitrate(max_bitrate_bps: u32) -> Self {
        let mut policy = Self::default();
        policy.max_bitrate_bps = max_bitrate_bps.max(1);
        policy.min_bitrate_bps = policy.min_bitrate_bps.min(policy.max_bitrate_bps);
        policy
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MediaRateEstimate {
    pub observed_at_ms: u64,
    pub target_bitrate_bps: u32,
    pub capacity_bps: Option<u32>,
    pub state: MediaCongestionState,
    pub confidence: MediaRateConfidence,
    pub source: MediaRateSource,
    pub reasons: Vec<String>,
}

/// Stateful, media-aware bitrate estimator shared by native SDK consumers.
/// It is deliberately separate from QUIC congestion control: it only outputs
/// an encoder target and never modifies QUIC's cwnd, pacing or loss recovery.
#[derive(Debug, Clone)]
pub struct MediaRateController {
    policy: MediaRatePolicy,
    congestion_policy: MediaCongestionPolicy,
    smoothed_capacity_bps: Option<f64>,
    capacity_observed_at_ms: Option<u64>,
    recovering_from_capacity: bool,
    target_bitrate_bps: Option<u32>,
    healthy_samples: u32,
}

impl MediaRateController {
    pub fn new(policy: MediaRatePolicy, congestion_policy: MediaCongestionPolicy) -> Self {
        let mut policy = policy;
        policy.guarded_queue_delay_ms = congestion_policy.thresholds.guarded_queue_delay_ms;
        policy.congested_queue_delay_ms = congestion_policy.thresholds.congested_queue_delay_ms;
        policy.severe_queue_delay_ms = congestion_policy.thresholds.severe_queue_delay_ms;
        policy.congested_pto_count = congestion_policy.thresholds.rate_congested_pto_count;
        policy.severe_pto_count = congestion_policy.thresholds.rate_severe_pto_count;
        Self {
            policy,
            congestion_policy,
            smoothed_capacity_bps: None,
            capacity_observed_at_ms: None,
            recovering_from_capacity: false,
            target_bitrate_bps: None,
            healthy_samples: 0,
        }
    }

    pub fn reset(&mut self) {
        self.smoothed_capacity_bps = None;
        self.capacity_observed_at_ms = None;
        self.recovering_from_capacity = false;
        self.target_bitrate_bps = None;
        self.healthy_samples = 0;
    }

    pub fn policy(&self) -> MediaRatePolicy {
        self.policy
    }

    pub fn observe(&mut self, observation: MediaRateObservation) -> MediaRateEstimate {
        let (state, mut reasons) = self.classify_pressure(observation);
        let transport = observation.transport;
        let mut capacity_bps = None;
        let mut confidence = MediaRateConfidence::Low;
        let mut source = MediaRateSource::CurrentBitrate;

        if transport.at_send_capacity == Some(true)
            && transport.estimated_send_rate_kbps.unwrap_or_default() > 0
        {
            capacity_bps = transport
                .estimated_send_rate_kbps
                .map(|value| value as f64 * 1_000.0);
            if transport.measurement_source == Some(MediaRateMeasurementSource::RelayIngress) {
                confidence = MediaRateConfidence::Medium;
                source = MediaRateSource::RelayIngressGoodput;
            } else {
                confidence = MediaRateConfidence::High;
                source = MediaRateSource::QuicEstimate;
            }
        } else if state != MediaCongestionState::Normal
            && transport.acknowledged_goodput_kbps.unwrap_or_default() > 0
        {
            capacity_bps = transport
                .acknowledged_goodput_kbps
                .map(|value| value as f64 * 1_000.0);
            confidence = MediaRateConfidence::Medium;
            source =
                if transport.measurement_source == Some(MediaRateMeasurementSource::RelayIngress) {
                    MediaRateSource::RelayIngressGoodput
                } else {
                    MediaRateSource::AcknowledgedGoodput
                };
        }

        if let Some(capacity_bps) = capacity_bps {
            self.capacity_observed_at_ms = Some(observation.now_ms);
            self.recovering_from_capacity = true;
            self.smoothed_capacity_bps = Some(match self.smoothed_capacity_bps {
                None => capacity_bps,
                Some(previous) if capacity_bps < previous => capacity_bps,
                Some(previous) => {
                    self.policy.ewma_alpha * capacity_bps
                        + (1.0 - self.policy.ewma_alpha) * previous
                }
            });
        } else if self.capacity_observed_at_ms.is_some_and(|observed_at| {
            observation.now_ms.saturating_sub(observed_at) >= self.policy.capacity_validity_ms
        }) {
            self.smoothed_capacity_bps = None;
            self.capacity_observed_at_ms = None;
            reasons.push("capacity_estimate_expired".to_string());
        }

        let capacity_budget = self.smoothed_capacity_bps.map(|capacity| {
            ((capacity * self.policy.capacity_safety_margin
                - self.policy.transport_reserve_bps as f64)
                .max(self.policy.min_bitrate_bps as f64)) as u32
        });
        let mut target = self
            .target_bitrate_bps
            .unwrap_or(observation.current_bitrate_bps) as f64;

        if state != MediaCongestionState::Normal {
            self.healthy_samples = 0;
            let decrease_factor = match state {
                MediaCongestionState::Guarded => self.policy.guarded_decrease_factor,
                MediaCongestionState::Congested => self.policy.congested_decrease_factor,
                MediaCongestionState::Severe => self.policy.severe_decrease_factor,
                MediaCongestionState::Normal => unreachable!("handled above"),
            };
            target = target.min(observation.current_bitrate_bps as f64 * decrease_factor);
            if let Some(budget) = capacity_budget {
                target = target.min(budget as f64);
            }
        } else {
            self.healthy_samples = self.healthy_samples.saturating_add(1);
            if capacity_budget.is_some_and(|budget| observation.current_bitrate_bps > budget) {
                target = capacity_budget.expect("checked above") as f64;
                reasons.push("quic_capacity_below_current_profile".to_string());
            } else if self.healthy_samples >= self.policy.healthy_samples_before_increase {
                let probe = target.max(observation.current_bitrate_bps as f64)
                    * self.policy.increase_factor;
                target = capacity_budget.map_or_else(
                    || {
                        if self.recovering_from_capacity {
                            probe
                        } else {
                            observation.current_bitrate_bps as f64
                        }
                    },
                    |budget| probe.min(budget as f64),
                );
                self.healthy_samples = 0;
                if target > observation.current_bitrate_bps as f64 {
                    reasons.push("healthy_capacity_probe".to_string());
                }
            } else {
                target = target.max(observation.current_bitrate_bps as f64);
            }
        }

        let target_bitrate_bps = target.round().clamp(
            self.policy.min_bitrate_bps as f64,
            self.policy.max_bitrate_bps as f64,
        ) as u32;
        if self.recovering_from_capacity
            && target_bitrate_bps >= self.policy.max_bitrate_bps
            && observation.current_bitrate_bps >= self.policy.max_bitrate_bps
        {
            self.recovering_from_capacity = false;
        }
        self.target_bitrate_bps = Some(target_bitrate_bps);

        MediaRateEstimate {
            observed_at_ms: observation.now_ms,
            target_bitrate_bps,
            capacity_bps: self.smoothed_capacity_bps.map(|value| value.round() as u32),
            state,
            confidence,
            source,
            reasons: if reasons.is_empty() {
                vec!["no_congestion_signal".to_string()]
            } else {
                reasons
            },
        }
    }

    fn classify_pressure(
        &self,
        observation: MediaRateObservation,
    ) -> (MediaCongestionState, Vec<String>) {
        let mut state = MediaCongestionState::Normal;
        let mut reasons = Vec::new();
        let mut promote = |next: MediaCongestionState, reason: String| {
            if next.rank() > state.rank() {
                state = next;
            }
            reasons.push(reason);
        };
        let thresholds = self.congestion_policy.thresholds;
        let transport = observation.transport;
        if let Some(loss) = transport.packet_loss_per_mille {
            if loss >= thresholds.severe_loss_per_mille {
                promote(MediaCongestionState::Severe, format!("loss={loss}permille"));
            } else if loss >= thresholds.congested_loss_per_mille {
                promote(
                    MediaCongestionState::Congested,
                    format!("loss={loss}permille"),
                );
            } else if loss >= thresholds.guarded_loss_per_mille {
                promote(
                    MediaCongestionState::Guarded,
                    format!("loss={loss}permille"),
                );
            }
        }
        if let Some(delay) = transport.queue_delay_ms {
            if delay >= self.policy.severe_queue_delay_ms {
                promote(
                    MediaCongestionState::Severe,
                    format!("queue_delay={delay}ms"),
                );
            } else if delay >= self.policy.congested_queue_delay_ms {
                promote(
                    MediaCongestionState::Congested,
                    format!("queue_delay={delay}ms"),
                );
            } else if delay >= self.policy.guarded_queue_delay_ms {
                promote(
                    MediaCongestionState::Guarded,
                    format!("queue_delay={delay}ms"),
                );
            }
        }
        if let Some(pto_count) = transport.pto_count {
            if pto_count >= self.policy.severe_pto_count {
                promote(MediaCongestionState::Severe, format!("pto={pto_count}"));
            } else if pto_count >= self.policy.congested_pto_count {
                promote(MediaCongestionState::Congested, format!("pto={pto_count}"));
            }
        }
        let congestion = observation.congestion;
        if congestion.pending_objects >= thresholds.severe_pending_objects {
            promote(
                MediaCongestionState::Severe,
                format!("pending={}", congestion.pending_objects),
            );
        } else if congestion.pending_objects >= thresholds.congested_pending_objects {
            promote(
                MediaCongestionState::Congested,
                format!("pending={}", congestion.pending_objects),
            );
        } else if congestion.pending_objects >= thresholds.guarded_pending_objects {
            promote(
                MediaCongestionState::Guarded,
                format!("pending={}", congestion.pending_objects),
            );
        }
        if congestion.write_p95_ms >= thresholds.severe_write_p95_ms {
            promote(
                MediaCongestionState::Severe,
                format!("write_p95={}ms", congestion.write_p95_ms),
            );
        } else if congestion.write_p95_ms >= thresholds.congested_write_p95_ms {
            promote(
                MediaCongestionState::Congested,
                format!("write_p95={}ms", congestion.write_p95_ms),
            );
        } else if congestion.write_p95_ms >= thresholds.guarded_write_p95_ms {
            promote(
                MediaCongestionState::Guarded,
                format!("write_p95={}ms", congestion.write_p95_ms),
            );
        }
        if congestion.oldest_object_age_ms >= thresholds.severe_object_age_ms {
            promote(
                MediaCongestionState::Severe,
                format!("object_age={}ms", congestion.oldest_object_age_ms),
            );
        } else if congestion.oldest_object_age_ms >= thresholds.congested_object_age_ms {
            promote(
                MediaCongestionState::Congested,
                format!("object_age={}ms", congestion.oldest_object_age_ms),
            );
        } else if congestion.oldest_object_age_ms >= thresholds.guarded_object_age_ms {
            promote(
                MediaCongestionState::Guarded,
                format!("object_age={}ms", congestion.oldest_object_age_ms),
            );
        }
        (state, reasons)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MediaCongestionDecision {
    pub state: MediaCongestionState,
    pub pending_limit: usize,
    /// `None` means a video delta does not expire solely because of age.
    pub video_delta_max_age_ms: Option<u64>,
    /// Relative to the application's nominal video profile.
    pub video_profile_downshift_steps: u8,
    pub video_fps_scale_per_mille: u16,
    /// Relative to the application's nominal video bitrate.
    pub video_bitrate_scale_per_mille: u16,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MediaCongestionUpdate {
    pub previous_state: MediaCongestionState,
    pub desired_state: MediaCongestionState,
    pub decision: MediaCongestionDecision,
    pub changed: bool,
    pub dwell_ms: u64,
    pub candidate_age_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MediaCongestionTracker {
    state: MediaCongestionState,
    state_since_ms: u64,
    candidate_state: Option<MediaCongestionState>,
    candidate_since_ms: u64,
}

impl MediaCongestionTracker {
    pub const fn new(now_ms: u64) -> Self {
        Self {
            state: MediaCongestionState::Normal,
            state_since_ms: now_ms,
            candidate_state: None,
            candidate_since_ms: now_ms,
        }
    }

    pub const fn state(&self) -> MediaCongestionState {
        self.state
    }

    pub const fn state_since_ms(&self) -> u64 {
        self.state_since_ms
    }

    pub fn observe(
        &mut self,
        policy: &MediaCongestionPolicy,
        now_ms: u64,
        signals: MediaCongestionSignals,
        transport: MediaTransportSignals,
    ) -> MediaCongestionUpdate {
        let previous_state = self.state;
        let desired_state = policy.decide_with_transport(signals, transport).state;
        let dwell_ms = now_ms.saturating_sub(self.state_since_ms);
        let mut candidate_age_ms = 0;

        if desired_state == self.state {
            self.candidate_state = None;
        } else {
            if self.candidate_state != Some(desired_state) {
                self.candidate_state = Some(desired_state);
                self.candidate_since_ms = now_ms;
            }
            candidate_age_ms = now_ms.saturating_sub(self.candidate_since_ms);
            let required_hold_ms = if desired_state.rank() < self.state.rank() {
                policy.timing.recovery_hold_ms
            } else {
                policy.timing.promote_hold_ms
            };
            if candidate_age_ms >= required_hold_ms {
                self.state = desired_state;
                self.state_since_ms = now_ms;
                self.candidate_state = None;
            }
        }

        MediaCongestionUpdate {
            previous_state,
            desired_state,
            decision: policy.decision_for_state(self.state),
            changed: self.state != previous_state,
            dwell_ms,
            candidate_age_ms,
        }
    }
}

impl MediaCongestionPolicy {
    pub fn decide(&self, signals: MediaCongestionSignals) -> MediaCongestionDecision {
        self.decide_with_transport(signals, MediaTransportSignals::default())
    }

    pub fn decide_with_transport(
        &self,
        signals: MediaCongestionSignals,
        transport: MediaTransportSignals,
    ) -> MediaCongestionDecision {
        let queue_state = if signals.write_p95_ms >= self.thresholds.severe_write_p95_ms
            || signals.pending_objects >= self.thresholds.severe_pending_objects
            || signals.oldest_object_age_ms >= self.thresholds.severe_object_age_ms
        {
            MediaCongestionState::Severe
        } else if signals.write_p95_ms >= self.thresholds.congested_write_p95_ms
            || signals.pending_objects >= self.thresholds.congested_pending_objects
            || signals.oldest_object_age_ms >= self.thresholds.congested_object_age_ms
        {
            MediaCongestionState::Congested
        } else if signals.write_p95_ms >= self.thresholds.guarded_write_p95_ms
            || signals.pending_objects >= self.thresholds.guarded_pending_objects
            || signals.oldest_object_age_ms >= self.thresholds.guarded_object_age_ms
        {
            MediaCongestionState::Guarded
        } else {
            MediaCongestionState::Normal
        };
        let transport_state = if transport.pto_count >= self.thresholds.severe_pto_count
            || transport
                .smoothed_rtt_ms
                .is_some_and(|value| value >= self.thresholds.severe_rtt_ms)
            || transport
                .packet_loss_per_mille
                .is_some_and(|value| value >= self.thresholds.severe_loss_per_mille)
        {
            MediaCongestionState::Severe
        } else if transport
            .smoothed_rtt_ms
            .is_some_and(|value| value >= self.thresholds.congested_rtt_ms)
            || transport
                .packet_loss_per_mille
                .is_some_and(|value| value >= self.thresholds.congested_loss_per_mille)
        {
            MediaCongestionState::Congested
        } else if transport
            .smoothed_rtt_ms
            .is_some_and(|value| value >= self.thresholds.guarded_rtt_ms)
            || transport
                .packet_loss_per_mille
                .is_some_and(|value| value >= self.thresholds.guarded_loss_per_mille)
        {
            MediaCongestionState::Guarded
        } else {
            MediaCongestionState::Normal
        };
        let state = if queue_state.rank() >= transport_state.rank() {
            queue_state
        } else {
            transport_state
        };
        self.decision_for_state(state)
    }

    pub fn decision_for_state(&self, state: MediaCongestionState) -> MediaCongestionDecision {
        let (
            pending_limit,
            video_delta_max_age_ms,
            video_profile_downshift_steps,
            video_fps_scale_per_mille,
            video_bitrate_scale_per_mille,
        ) = match state {
            MediaCongestionState::Normal => (
                self.queue_limits.max_pending_objects,
                Some(self.queue_limits.normal_delta_max_age_ms),
                0,
                1_000,
                1_000,
            ),
            MediaCongestionState::Guarded => (
                self.queue_limits.guarded_pending_limit,
                Some(self.queue_limits.guarded_delta_max_age_ms),
                self.profile_actions.guarded_video_profile_downshift_steps,
                self.profile_actions.guarded_video_fps_scale_per_mille,
                self.profile_actions.guarded_video_bitrate_scale_per_mille,
            ),
            MediaCongestionState::Congested => (
                self.queue_limits.congested_pending_limit,
                Some(self.queue_limits.congested_delta_max_age_ms),
                self.profile_actions.congested_video_profile_downshift_steps,
                self.profile_actions.congested_video_fps_scale_per_mille,
                self.profile_actions.congested_video_bitrate_scale_per_mille,
            ),
            MediaCongestionState::Severe => (
                self.queue_limits.severe_pending_limit,
                Some(self.queue_limits.severe_delta_max_age_ms),
                self.profile_actions.severe_video_profile_downshift_steps,
                self.profile_actions.severe_video_fps_scale_per_mille,
                self.profile_actions.severe_video_bitrate_scale_per_mille,
            ),
        };
        MediaCongestionDecision {
            state,
            pending_limit,
            video_delta_max_age_ms,
            video_profile_downshift_steps,
            video_fps_scale_per_mille,
            video_bitrate_scale_per_mille,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct CreateSessionRequest {
    pub schema_version: u16,
    pub role: SessionRole,
    pub tenant_id: String,
    pub room_id: RoomId,
    pub user_id: UserId,
    /// Subscriber sessions bind their media token to the publisher they want to watch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_publisher_id: Option<UserId>,
    pub capabilities: ClientCapabilities,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ClientCapabilities {
    pub transports: Vec<String>,
    pub moq_draft: String,
    pub object_formats: Vec<String>,
    /// Ordered application media mappings supported by the client.
    #[serde(default)]
    pub media_protocols: Vec<MediaProtocolVersion>,
    pub video_codecs: Vec<VideoCodecCapability>,
    pub audio_codecs: Vec<AudioCodecCapability>,
    pub tracks: Vec<TrackName>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct VideoCodecCapability {
    pub codec: String,
    pub width: u32,
    pub height: u32,
    pub fps: u32,
    pub bitrate_bps: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AudioCodecCapability {
    pub codec: String,
    pub sample_rate: u32,
    pub channels: u8,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct CreateSessionResponse {
    pub schema_version: u16,
    pub session_id: Uuid,
    pub endpoint: String,
    pub namespace: Namespace,
    pub token: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub media_certificate_hash: Option<Vec<u8>>,
    pub congestion_policy: MediaCongestionPolicy,
    pub selected: SelectedCapabilities,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SelectedCapabilities {
    pub transport: String,
    pub moq_draft: String,
    pub object_format: String,
    #[serde(default = "default_media_protocol")]
    pub media_protocol: MediaProtocolVersion,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub video_codec: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub audio_codec: Option<String>,
    /// The video encoder profiles accepted by the control plane for this
    /// session. Publishers must not exceed these values.
    #[serde(default)]
    pub allowed_video_profiles: Vec<VideoCodecCapability>,
}

const fn default_media_protocol() -> MediaProtocolVersion {
    CURRENT_MEDIA_PROTOCOL
}

impl SelectedCapabilities {
    /// Returns whether a requested encoder profile is permitted by the
    /// session. Codec names are intentionally compared case-insensitively;
    /// codec strings come from platform APIs and commonly vary in casing.
    pub fn allows_video_profile(&self, profile: &VideoCodecCapability) -> bool {
        self.allowed_video_profiles.iter().any(|allowed| {
            allowed.codec.eq_ignore_ascii_case(&profile.codec)
                && profile.width <= allowed.width
                && profile.height <= allowed.height
                && profile.fps <= allowed.fps
                && profile.bitrate_bps <= allowed.bitrate_bps
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, Deserialize)]
    struct SharedRateFixture {
        name: String,
        observations: Vec<SharedRateObservation>,
        expected: Vec<SharedRateExpected>,
    }

    #[derive(Debug, Deserialize)]
    struct SharedRateObservation {
        now_ms: u64,
        current_bitrate_bps: u32,
        pending_objects: usize,
        write_p95_ms: u64,
        oldest_object_age_ms: u64,
        #[serde(default)]
        transport: SharedRateTransport,
    }

    #[derive(Debug, Default, Deserialize)]
    struct SharedRateTransport {
        packet_loss_per_mille: Option<u16>,
        queue_delay_ms: Option<u64>,
        pto_count: Option<u32>,
        estimated_send_rate_kbps: Option<u32>,
        acknowledged_goodput_kbps: Option<u32>,
        at_send_capacity: Option<bool>,
    }

    #[derive(Debug, Deserialize)]
    struct SharedRateExpected {
        state: String,
        target_bitrate_bps: u32,
        source: String,
        confidence: String,
    }

    #[test]
    fn default_congestion_policy_keeps_its_flat_wire_contract() {
        let expected = MediaCongestionPolicy::default();
        let encoded = serde_json::to_value(expected).expect("serialize default congestion policy");

        assert_eq!(
            encoded,
            serde_json::json!({
                "write_sample_window": 64,
                "max_pending_objects": 8,
                "guarded_write_p95_ms": 60,
                "congested_write_p95_ms": 120,
                "severe_write_p95_ms": 250,
                "guarded_rtt_ms": 250,
                "congested_rtt_ms": 500,
                "severe_rtt_ms": 1_000,
                "guarded_loss_per_mille": 10,
                "congested_loss_per_mille": 30,
                "severe_loss_per_mille": 100,
                "severe_pto_count": 3,
                "guarded_queue_delay_ms": 50,
                "congested_queue_delay_ms": 100,
                "severe_queue_delay_ms": 200,
                "rate_congested_pto_count": 1,
                "rate_severe_pto_count": 2,
                "send_rate_safety_margin_per_mille": 800,
                "guarded_pending_objects": 4,
                "congested_pending_objects": 6,
                "severe_pending_objects": 8,
                "guarded_pending_limit": 6,
                "congested_pending_limit": 4,
                "severe_pending_limit": 1,
                "guarded_object_age_ms": 300,
                "congested_object_age_ms": 600,
                "severe_object_age_ms": 1_000,
                "normal_delta_max_age_ms": 250,
                "guarded_delta_max_age_ms": 180,
                "congested_delta_max_age_ms": 120,
                "severe_delta_max_age_ms": 80,
                "guarded_video_profile_downshift_steps": 1,
                "congested_video_profile_downshift_steps": 2,
                "severe_video_profile_downshift_steps": 3,
                "guarded_video_fps_scale_per_mille": 1_000,
                "congested_video_fps_scale_per_mille": 800,
                "severe_video_fps_scale_per_mille": 500,
                "guarded_video_bitrate_scale_per_mille": 800,
                "congested_video_bitrate_scale_per_mille": 600,
                "severe_video_bitrate_scale_per_mille": 400,
                "promote_hold_ms": 500,
                "recovery_hold_ms": 15_000,
                "profile_min_switch_interval_ms": 1_000,
                "profile_downgrade_hold_ms": 500,
                "profile_upgrade_hold_ms": 45_000,
            })
        );
        assert_eq!(
            serde_json::from_value::<MediaCongestionPolicy>(encoded)
                .expect("deserialize flat congestion policy"),
            expected
        );
    }

    #[test]
    fn shared_media_rate_fixtures_match_native_controller() {
        let fixtures: Vec<SharedRateFixture> = serde_json::from_str(include_str!(
            "../../../tests/fixtures/media-rate-controller.json"
        ))
        .expect("parse shared media rate fixtures");
        for fixture in fixtures {
            let mut controller = MediaRateController::new(
                MediaRatePolicy::default(),
                MediaCongestionPolicy::default(),
            );
            assert_eq!(
                fixture.observations.len(),
                fixture.expected.len(),
                "{}",
                fixture.name
            );
            for (observation, expected) in fixture.observations.iter().zip(&fixture.expected) {
                let estimate = controller.observe(MediaRateObservation {
                    now_ms: observation.now_ms,
                    current_bitrate_bps: observation.current_bitrate_bps,
                    congestion: MediaCongestionSignals {
                        write_p95_ms: observation.write_p95_ms,
                        pending_objects: observation.pending_objects,
                        oldest_object_age_ms: observation.oldest_object_age_ms,
                    },
                    transport: MediaRateTransportSignals {
                        packet_loss_per_mille: observation.transport.packet_loss_per_mille,
                        queue_delay_ms: observation.transport.queue_delay_ms,
                        pto_count: observation.transport.pto_count,
                        estimated_send_rate_kbps: observation.transport.estimated_send_rate_kbps,
                        acknowledged_goodput_kbps: observation.transport.acknowledged_goodput_kbps,
                        at_send_capacity: observation.transport.at_send_capacity,
                        ..MediaRateTransportSignals::default()
                    },
                });
                assert_eq!(estimate.state.as_str(), expected.state, "{}", fixture.name);
                assert_eq!(
                    estimate.target_bitrate_bps, expected.target_bitrate_bps,
                    "{}",
                    fixture.name
                );
                assert_eq!(
                    estimate.source.as_str(),
                    expected.source,
                    "{}",
                    fixture.name
                );
                assert_eq!(
                    estimate.confidence.as_str(),
                    expected.confidence,
                    "{}",
                    fixture.name
                );
            }
        }
    }

    #[test]
    fn selected_capabilities_enforce_video_profile_ceiling() {
        let selected = SelectedCapabilities {
            transport: "webtransport".to_string(),
            moq_draft: MOQ_DRAFT_VERSION.to_string(),
            object_format: "encoded-frame-v3".to_string(),
            media_protocol: CURRENT_MEDIA_PROTOCOL,
            video_codec: Some("vp8".to_string()),
            audio_codec: Some("opus".to_string()),
            allowed_video_profiles: vec![VideoCodecCapability {
                codec: "VP8".to_string(),
                width: 1280,
                height: 720,
                fps: 24,
                bitrate_bps: 700_000,
            }],
        };

        assert!(selected.allows_video_profile(&VideoCodecCapability {
            codec: "vp8".to_string(),
            width: 1280,
            height: 720,
            fps: 24,
            bitrate_bps: 700_000,
        }));
        assert!(!selected.allows_video_profile(&VideoCodecCapability {
            codec: "vp8".to_string(),
            width: 1280,
            height: 720,
            fps: 30,
            bitrate_bps: 700_000,
        }));
    }

    fn token_claims(exp: u64) -> MediaTokenClaims {
        MediaTokenClaims {
            session_id: Uuid::new_v4(),
            role: SessionRole::Publisher,
            tenant_id: "demo".to_string(),
            room_id: "live_123".to_string(),
            publisher_id: "web_pub".to_string(),
            exp,
        }
    }

    #[test]
    fn signed_media_token_verifies_only_with_its_secret() {
        let claims = token_claims(u64::MAX);
        let token = sign_media_token(&claims, "shared-secret").expect("sign token");

        assert_eq!(
            verify_media_token(&token, Some("shared-secret")).expect("verify token"),
            claims
        );
        assert_eq!(
            verify_media_token(&token, Some("wrong-secret")).expect_err("reject wrong secret"),
            MediaTokenError::InvalidSignature
        );
    }

    #[test]
    fn signed_media_token_rejects_expired_claims() {
        let token = sign_media_token(&token_claims(0), "shared-secret").expect("sign token");
        assert_eq!(
            verify_media_token(&token, Some("shared-secret")).expect_err("reject expiry"),
            MediaTokenError::Expired
        );
    }

    #[test]
    fn media_tokens_reject_namespace_delimiters() {
        let mut claims = token_claims(u64::MAX);
        claims.room_id = "room/other".to_string();
        let token = sign_media_token(&claims, "shared-secret").expect("sign token");
        assert_eq!(
            verify_media_token(&token, Some("shared-secret"))
                .expect_err("reject ambiguous namespace"),
            MediaTokenError::Invalid
        );

        let token = format!(
            "mcdev.role=publisher;tenant=demo;room=room/other;publisher=web_pub;session={}",
            Uuid::new_v4()
        );
        assert_eq!(
            verify_media_token(&token, None).expect_err("reject ambiguous dev token"),
            MediaTokenError::Invalid
        );
    }

    #[test]
    fn object_priority_selects_the_documented_delivery_policy() {
        assert_eq!(
            ObjectPriority::VideoDelta.delivery(),
            ObjectDelivery::ReliableStream
        );
        assert_eq!(
            ObjectPriority::VideoKeyframe.delivery(),
            ObjectDelivery::ReliableStream
        );
        assert_eq!(
            ObjectPriority::Audio.delivery(),
            ObjectDelivery::ReliableStream
        );
    }

    #[test]
    fn current_media_protocol_exposes_its_capability_name() {
        assert_eq!(CURRENT_MEDIA_PROTOCOL, MediaProtocolVersion::Moqt);
        assert_eq!(
            CURRENT_MEDIA_PROTOCOL.capability(),
            CURRENT_MEDIA_PROTOCOL_CAPABILITY
        );
    }

    #[test]
    fn namespace_uses_the_fixed_structured_shape() {
        let namespace = Namespace {
            tenant_id: "demo".to_string(),
            room_id: RoomId("live_123".to_string()),
            publisher_id: UserId("web_pub".to_string()),
        };
        assert_eq!(
            namespace.as_moq_path(),
            "tenant/demo/room/live_123/publisher/web_pub"
        );
    }

    #[test]
    fn development_mode_accepts_only_explicit_dev_tokens() {
        let namespace = Namespace {
            tenant_id: "demo".to_string(),
            room_id: RoomId("live_123".to_string()),
            publisher_id: UserId("web_pub".to_string()),
        };
        let token = dev_media_token(Uuid::new_v4(), SessionRole::Subscriber, &namespace);
        assert!(verify_media_token(&token, None).is_ok());
        assert_eq!(
            verify_media_token("mct1.unsigned.signature", None)
                .expect_err("reject unsigned production token"),
            MediaTokenError::Invalid
        );
    }

    #[test]
    fn congestion_policy_prioritizes_latency_over_video_delta_delivery() {
        let policy = MediaCongestionPolicy::default();
        let normal = policy.decide(MediaCongestionSignals {
            write_p95_ms: 0,
            pending_objects: 0,
            oldest_object_age_ms: 0,
        });
        assert_eq!(normal.state, MediaCongestionState::Normal);
        assert_eq!(normal.video_delta_max_age_ms, Some(250));

        let severe = policy.decide(MediaCongestionSignals {
            write_p95_ms: 0,
            pending_objects: 8,
            oldest_object_age_ms: 0,
        });
        assert_eq!(severe.state, MediaCongestionState::Severe);
        assert_eq!(severe.pending_limit, 1);
        assert_eq!(severe.video_delta_max_age_ms, Some(80));
        assert_eq!(severe.video_profile_downshift_steps, 3);
    }

    #[test]
    fn congestion_policy_uses_transport_pressure_before_queue_growth() {
        let policy = MediaCongestionPolicy::default();
        let decision = policy.decide_with_transport(
            MediaCongestionSignals {
                write_p95_ms: 0,
                pending_objects: 0,
                oldest_object_age_ms: 0,
            },
            MediaTransportSignals {
                smoothed_rtt_ms: Some(600),
                packet_loss_per_mille: Some(0),
                estimated_send_rate_kbps: Some(300),
                pto_count: 0,
            },
        );
        assert_eq!(decision.state, MediaCongestionState::Congested);

        let severe = policy.decide_with_transport(
            MediaCongestionSignals {
                write_p95_ms: 0,
                pending_objects: 0,
                oldest_object_age_ms: 0,
            },
            MediaTransportSignals {
                pto_count: policy.thresholds.severe_pto_count,
                ..MediaTransportSignals::default()
            },
        );
        assert_eq!(severe.state, MediaCongestionState::Severe);
    }

    #[test]
    fn congestion_tracker_applies_shared_promotion_and_recovery_holds() {
        let mut policy = MediaCongestionPolicy::default();
        policy.timing.promote_hold_ms = 100;
        policy.timing.recovery_hold_ms = 200;
        let congested_signals = MediaCongestionSignals {
            write_p95_ms: policy.thresholds.congested_write_p95_ms,
            pending_objects: 0,
            oldest_object_age_ms: 0,
        };
        let healthy_signals = MediaCongestionSignals {
            write_p95_ms: 0,
            pending_objects: 0,
            oldest_object_age_ms: 0,
        };
        let mut tracker = MediaCongestionTracker::new(0);

        let first = tracker.observe(
            &policy,
            0,
            congested_signals,
            MediaTransportSignals::default(),
        );
        assert_eq!(first.desired_state, MediaCongestionState::Congested);
        assert_eq!(first.decision.state, MediaCongestionState::Normal);
        assert!(!first.changed);

        let promoted = tracker.observe(
            &policy,
            100,
            congested_signals,
            MediaTransportSignals::default(),
        );
        assert_eq!(promoted.decision.state, MediaCongestionState::Congested);
        assert!(promoted.changed);

        let recovery_started = tracker.observe(
            &policy,
            100,
            healthy_signals,
            MediaTransportSignals::default(),
        );
        assert_eq!(
            recovery_started.decision.state,
            MediaCongestionState::Congested
        );

        let recovering = tracker.observe(
            &policy,
            299,
            healthy_signals,
            MediaTransportSignals::default(),
        );
        assert_eq!(recovering.decision.state, MediaCongestionState::Congested);
        assert!(!recovering.changed);

        let recovered = tracker.observe(
            &policy,
            300,
            healthy_signals,
            MediaTransportSignals::default(),
        );
        assert_eq!(recovered.decision.state, MediaCongestionState::Normal);
        assert!(recovered.changed);
    }

    #[test]
    fn media_rate_controller_uses_capacity_only_when_the_sender_is_limited() {
        let mut controller =
            MediaRateController::new(MediaRatePolicy::default(), MediaCongestionPolicy::default());
        let application_limited = controller.observe(MediaRateObservation {
            now_ms: 1_000,
            current_bitrate_bps: 1_000_000,
            congestion: MediaCongestionSignals {
                write_p95_ms: 0,
                pending_objects: 0,
                oldest_object_age_ms: 0,
            },
            transport: MediaRateTransportSignals {
                acknowledged_goodput_kbps: Some(120),
                at_send_capacity: Some(false),
                ..MediaRateTransportSignals::default()
            },
        });
        assert_eq!(application_limited.target_bitrate_bps, 1_000_000);
        assert_eq!(application_limited.source, MediaRateSource::CurrentBitrate);
        assert_eq!(application_limited.confidence, MediaRateConfidence::Low);

        let relay_capacity = controller.observe(MediaRateObservation {
            now_ms: 2_000,
            current_bitrate_bps: 1_000_000,
            congestion: MediaCongestionSignals {
                write_p95_ms: 0,
                pending_objects: 0,
                oldest_object_age_ms: 0,
            },
            transport: MediaRateTransportSignals {
                estimated_send_rate_kbps: Some(650),
                at_send_capacity: Some(true),
                measurement_source: Some(MediaRateMeasurementSource::RelayIngress),
                ..MediaRateTransportSignals::default()
            },
        });
        assert_eq!(relay_capacity.target_bitrate_bps, 456_000);
        assert_eq!(relay_capacity.capacity_bps, Some(650_000));
        assert_eq!(relay_capacity.source, MediaRateSource::RelayIngressGoodput);
        assert_eq!(relay_capacity.confidence, MediaRateConfidence::Medium);
    }

    #[test]
    fn media_rate_controller_uses_goodput_during_visible_pressure_and_expires_capacity() {
        let policy = MediaRatePolicy {
            healthy_samples_before_increase: 1,
            capacity_validity_ms: 1_000,
            ..MediaRatePolicy::default()
        };
        let mut controller = MediaRateController::new(policy, MediaCongestionPolicy::default());
        let congested = controller.observe(MediaRateObservation {
            now_ms: 1_000,
            current_bitrate_bps: 1_000_000,
            congestion: MediaCongestionSignals {
                write_p95_ms: 0,
                pending_objects: 0,
                oldest_object_age_ms: 0,
            },
            transport: MediaRateTransportSignals {
                packet_loss_per_mille: Some(40),
                queue_delay_ms: Some(120),
                acknowledged_goodput_kbps: Some(500),
                at_send_capacity: Some(false),
                ..MediaRateTransportSignals::default()
            },
        });
        assert_eq!(congested.state, MediaCongestionState::Congested);
        assert_eq!(congested.target_bitrate_bps, 336_000);
        assert_eq!(congested.source, MediaRateSource::AcknowledgedGoodput);

        let expired = controller.observe(MediaRateObservation {
            now_ms: 2_000,
            current_bitrate_bps: 400_000,
            congestion: MediaCongestionSignals {
                write_p95_ms: 0,
                pending_objects: 0,
                oldest_object_age_ms: 0,
            },
            transport: MediaRateTransportSignals::default(),
        });
        assert_eq!(expired.capacity_bps, None);
        assert_eq!(expired.target_bitrate_bps, 432_000);
        assert!(expired
            .reasons
            .iter()
            .any(|reason| reason == "capacity_estimate_expired"));
    }
}
