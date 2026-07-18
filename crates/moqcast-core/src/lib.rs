//! Shared MoqCast domain types.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub const MOQ_DRAFT_VERSION: &str = "draft-18";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionRole {
    Publisher,
    Subscriber,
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
    pub timestamp_us: u64,
    pub duration_us: Option<u64>,
    pub priority: ObjectPriority,
    pub payload_kind: PayloadKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObjectPriority {
    Audio,
    VideoKeyframe,
    VideoDelta,
    Metadata,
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
    pub capabilities: ClientCapabilities,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClientCapabilities {
    pub transports: Vec<String>,
    pub moq_draft: String,
    pub object_formats: Vec<String>,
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
    pub media_certificate_hash: Option<Vec<u8>>,
    pub selected: SelectedCapabilities,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SelectedCapabilities {
    pub transport: String,
    pub moq_draft: String,
    pub object_format: String,
    pub video_codec: Option<String>,
    pub audio_codec: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrackCatalogEntry {
    pub namespace: Namespace,
    pub track: TrackName,
    pub kind: TrackKind,
    pub codec: String,
    pub width: Option<u32>,
    pub height: Option<u32>,
    pub fps: Option<u32>,
    pub bitrate_bps: Option<u32>,
}
