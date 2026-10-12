use super::{
    AdaptationRequest, CatalogTrackEvent, PublisherTelemetryReport, RoomSnapshot, SessionClosed,
    SubscriberQoeReport, TrackBatchEvent, TrackEvent, VideoKeyframeRequest,
};
use crate::PROTOCOL_SCHEMA_VERSION;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
#[serde(tag = "type", content = "payload")]
pub enum ClientSignalingEvent {
    #[serde(rename = "track.published")]
    TrackPublished(TrackEvent),
    #[serde(rename = "track.unpublished")]
    TrackUnpublished(TrackEvent),
    #[serde(rename = "tracks.published")]
    TracksPublished(TrackBatchEvent),
    #[serde(rename = "tracks.unpublished")]
    TracksUnpublished(TrackBatchEvent),
    #[serde(rename = "video.keyframe.request")]
    VideoKeyframeRequest(VideoKeyframeRequest),
    #[serde(rename = "subscriber.qoe.report")]
    SubscriberQoeReport(Box<SubscriberQoeReport>),
    #[serde(rename = "publisher.telemetry.report")]
    PublisherTelemetryReport(Box<PublisherTelemetryReport>),
}

#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct ClientSignalingMessage {
    pub schema_version: u16,
    #[serde(flatten)]
    pub event: ClientSignalingEvent,
}

impl ClientSignalingMessage {
    pub fn new(event: ClientSignalingEvent) -> Self {
        Self {
            schema_version: PROTOCOL_SCHEMA_VERSION,
            event,
        }
    }
}

#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
#[serde(tag = "type", content = "payload")]
pub enum ServerSignalingEvent {
    #[serde(rename = "room.snapshot")]
    RoomSnapshot(RoomSnapshot),
    #[serde(rename = "track.published")]
    TrackPublished(CatalogTrackEvent),
    #[serde(rename = "track.unpublished")]
    TrackUnpublished(CatalogTrackEvent),
    #[serde(rename = "session.closed")]
    SessionClosed(SessionClosed),
    #[serde(rename = "video.keyframe.request")]
    VideoKeyframeRequest(VideoKeyframeRequest),
    #[serde(rename = "publisher.adaptation.request")]
    PublisherAdaptationRequest(AdaptationRequest),
}

#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct ServerSignalingMessage {
    pub schema_version: u16,
    #[serde(flatten)]
    pub event: ServerSignalingEvent,
}

impl ServerSignalingMessage {
    pub fn new(event: ServerSignalingEvent) -> Self {
        Self {
            schema_version: PROTOCOL_SCHEMA_VERSION,
            event,
        }
    }
}
