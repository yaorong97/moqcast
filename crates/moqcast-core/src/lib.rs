//! Shared MoqCast domain types.

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::time::{SystemTime, UNIX_EPOCH};
use thiserror::Error;
use uuid::Uuid;

pub const MOQ_DRAFT_VERSION: &str = "draft-18";
/// Capability value used by clients carrying encoded media objects.
pub const ENCODED_FRAME_OBJECT_FORMAT: &str = "encoded-frame";
/// The only application media mapping this workspace currently supports.
pub const CURRENT_MEDIA_PROTOCOL_CAPABILITY: &str = "moqt";

/// Application media mapping selected during session negotiation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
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
    if tenant_id.is_empty() || room_id.is_empty() || publisher_id.is_empty() {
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

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RoomId(pub String);

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct UserId(pub String);

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TrackName(pub String);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
}

impl MediaObjectTiming {
    /// Convenience constructor for callers which only have one wall-clock
    /// timestamp available for all media lifecycle stages.
    pub const fn legacy(timestamp_us: u64) -> Self {
        Self {
            capture_timestamp_us: timestamp_us,
            encode_timestamp_us: timestamp_us,
            send_timestamp_us: timestamp_us,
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateSessionRequest {
    pub role: SessionRole,
    pub tenant_id: String,
    pub room_id: RoomId,
    pub user_id: UserId,
    /// Subscriber sessions bind their media token to the publisher they want to watch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_publisher_id: Option<UserId>,
    pub capabilities: ClientCapabilities,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VideoCodecCapability {
    pub codec: String,
    pub width: u32,
    pub height: u32,
    pub fps: u32,
    pub bitrate_bps: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AudioCodecCapability {
    pub codec: String,
    pub sample_rate: u32,
    pub channels: u8,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateSessionResponse {
    pub session_id: Uuid,
    pub endpoint: String,
    pub namespace: Namespace,
    pub token: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub media_certificate_hash: Option<Vec<u8>>,
    pub selected: SelectedCapabilities,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SelectedCapabilities {
    pub transport: String,
    pub moq_draft: String,
    pub object_format: String,
    #[serde(default = "default_media_protocol")]
    pub media_protocol: MediaProtocolVersion,
    pub video_codec: Option<String>,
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

    #[test]
    fn selected_capabilities_enforce_video_profile_ceiling() {
        let selected = SelectedCapabilities {
            transport: "webtransport".to_string(),
            moq_draft: MOQ_DRAFT_VERSION.to_string(),
            object_format: "encoded-frame".to_string(),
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
}
