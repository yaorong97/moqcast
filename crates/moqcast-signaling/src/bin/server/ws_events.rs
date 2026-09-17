use super::room_registry::RoomKey;
use moqcast_core::SessionRole;
use serde::Deserialize;
use uuid::Uuid;

pub(super) use moqcast_core::protocol::{
    AdaptationRequest, ClientSignalingEvent as SignalingClientEvent, ClientSignalingMessage,
    PublisherTelemetryReport, RoomSnapshot, ServerSignalingEvent, ServerSignalingMessage,
    SessionClosed, SubscriberQoeReport, TrackCatalogEntry, TrackEvent, VideoKeyframeRequest,
};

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
    pub(super) connection_id: Uuid,
    pub(super) room: RoomKey,
    pub(super) role: SessionRole,
    pub(super) publisher_id: String,
    pub(super) session_id: Uuid,
}
