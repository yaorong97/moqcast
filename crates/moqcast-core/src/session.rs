use crate::{
    MediaCongestionPolicy, MediaProtocolVersion, Namespace, RoomId, SessionRole, TrackName, UserId,
    CURRENT_MEDIA_PROTOCOL,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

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
    /// Single-use credential for the signaling WebSocket. Unlike the media
    /// token, it is never accepted by the Relay or session deletion endpoint.
    pub signaling_ticket: String,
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
