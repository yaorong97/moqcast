use crate::SessionRole;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Eq, Hash, JsonSchema, PartialEq, Serialize)]
pub struct ProtocolNamespace {
    pub tenant_id: String,
    pub room_id: String,
    pub publisher_id: String,
}

#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct TrackCatalogEntry {
    pub namespace: ProtocolNamespace,
    pub track: String,
    pub kind: String,
    pub codec: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub width: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub height: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fps: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bitrate_bps: Option<u32>,
}

#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct TrackEvent {
    pub track: TrackCatalogEntry,
}

#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct TrackBatchEvent {
    pub tracks: Vec<TrackCatalogEntry>,
}

#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct CatalogTrackEvent {
    /// Room catalog revision after this mutation was committed.
    pub revision: u64,
    pub track: TrackCatalogEntry,
}

#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct RoomSnapshot {
    /// Monotonically increasing room catalog version. Clients retain this
    /// value to distinguish a full resynchronization from incremental events.
    pub revision: u64,
    pub tracks: Vec<TrackCatalogEntry>,
}

#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct SessionClosed {
    pub session_id: String,
    pub role: SessionRole,
}

#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct VideoKeyframeRequest {
    pub track: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher_id: Option<String>,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested_by: Option<String>,
}
