use crate::TrackName;
use serde::{Deserialize, Serialize};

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
    /// MOQT Location. Object IDs are scoped to their Group, so receive order is
    /// `(group_id, object_id)`; MOQT carries no track-wide sequence number.
    pub group_id: u64,
    pub object_id: u64,
    /// Wall-clock timestamps used for end-to-end QoE. They are distinct from
    /// decoder presentation timestamps, which remain codec/payload specific.
    pub timing: MediaObjectTiming,
    pub duration_us: Option<u64>,
    pub priority: ObjectPriority,
    pub payload_kind: PayloadKind,
}

impl MediaObjectHeader {
    pub const fn location(&self) -> (u64, u64) {
        (self.group_id, self.object_id)
    }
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
