//! WebSocket wire types, codecs and authenticated connection context.

use crate::catalog::room_registry::RoomKey;
use moqcast_core::SessionRole;
use serde::Deserialize;
use uuid::Uuid;

pub(crate) use moqcast_core::protocol::{
    AdaptationRequest, CatalogTrackEvent, ClientSignalingEvent as SignalingClientEvent,
    ClientSignalingMessage, PublisherTelemetryReport, RoomSnapshot, ServerSignalingEvent,
    ServerSignalingMessage, SessionClosed, SubscriberQoeReport, TrackBatchEvent, TrackCatalogEntry,
    TrackEvent, VideoKeyframeRequest,
};

#[derive(Clone, Debug)]
pub(crate) struct SignalingEnvelope {
    pub(crate) room: RoomKey,
    pub(crate) target_publisher_id: Option<String>,
    pub(crate) text: String,
}

#[derive(Debug, Deserialize)]
pub(crate) struct WsQuery {
    pub(crate) session_id: Option<String>,
    pub(crate) ticket: Option<String>,
}

#[derive(Clone, Debug)]
pub(crate) struct AuthenticatedConnection {
    pub(crate) connection_id: Uuid,
    pub(crate) room: RoomKey,
    pub(crate) role: SessionRole,
    pub(crate) publisher_id: String,
    pub(crate) session_id: Uuid,
}

impl SignalingEnvelope {
    pub(crate) fn is_visible_to(&self, connection: &AuthenticatedConnection) -> bool {
        match self.target_publisher_id.as_deref() {
            Some(target) => {
                connection.role == SessionRole::Publisher && connection.publisher_id == target
            }
            None => true,
        }
    }
}

pub(crate) fn parse_client_event(text: &str) -> Option<SignalingClientEvent> {
    let message = serde_json::from_str::<ClientSignalingMessage>(text).ok()?;
    (message.schema_version == moqcast_core::PROTOCOL_SCHEMA_VERSION).then_some(message.event)
}

pub(crate) fn server_event_json(event: ServerSignalingEvent) -> Option<String> {
    serde_json::to_string(&ServerSignalingMessage::new(event))
        .map_err(|error| tracing::error!(%error, "failed to serialize server signaling event"))
        .ok()
}

pub(crate) fn adaptation_json(adaptation: AdaptationRequest) -> Option<String> {
    server_event_json(ServerSignalingEvent::PublisherAdaptationRequest(adaptation))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::publisher_telemetry_event;

    #[test]
    fn subscriber_qoe_report_accepts_legacy_optional_fields_and_unknown_extensions() {
        let event = serde_json::json!({
            "schema_version": 1,
            "type": "subscriber.qoe.report",
            "payload": {
                "track": "camera/main/video",
                "receive_kbps": 1_250.5,
                "decode_fps": 30.0,
                "paint_fps": 29.5,
                "decode_errors": 0,
                "waiting_for_keyframe": false,
                "future_qoe_metric": 42,
            }
        });

        let parsed = serde_json::from_value::<SignalingClientEvent>(event)
            .expect("parse legacy subscriber QoE report");
        let SignalingClientEvent::SubscriberQoeReport(report) = parsed else {
            panic!("expected subscriber QoE report");
        };

        assert_eq!(report.context.track, "camera/main/video");
        assert_eq!(report.video.receive_kbps, 1_250.5);
        assert_eq!(report.context.session_id, None);
        assert_eq!(report.video.first_frame_ms, None);
        assert_eq!(report.audio.audio_playout_queue_ms, None);
        assert_eq!(report.relay.relay_subscriber_queued_bytes, None);
    }

    #[test]
    fn publisher_telemetry_accepts_legacy_optional_fields_and_unknown_extensions() {
        let parsed = publisher_telemetry_event();
        let SignalingClientEvent::PublisherTelemetryReport(report) = parsed else {
            panic!("expected publisher telemetry report");
        };

        assert_eq!(report.identity.track, "camera/main/video");
        assert_eq!(report.identity.session_id, None);
        assert_eq!(report.congestion.congestion_candidate_state, None);
        assert_eq!(report.transport.media_transport_rtt_ms, None);
        assert_eq!(report.send.drop_reason_severe_congestion, 0);
        assert_eq!(report.send.drop_reason_dependency, 0);
    }
}

#[cfg(test)]
mod visibility_tests {
    use super::*;
    use crate::tests::room;

    #[test]
    fn targeted_envelope_is_visible_only_to_target_publisher() {
        let envelope = SignalingEnvelope {
            room: room("live_123"),
            target_publisher_id: Some("publisher-1".to_string()),
            text: "{}".to_string(),
        };
        let target = AuthenticatedConnection {
            connection_id: Uuid::new_v4(),
            room: room("live_123"),
            role: SessionRole::Publisher,
            publisher_id: "publisher-1".to_string(),
            session_id: Uuid::new_v4(),
        };
        let other_publisher = AuthenticatedConnection {
            publisher_id: "publisher-2".to_string(),
            ..target.clone()
        };
        let subscriber = AuthenticatedConnection {
            role: SessionRole::Subscriber,
            publisher_id: "publisher-1".to_string(),
            ..target.clone()
        };

        assert!(envelope.is_visible_to(&target));
        assert!(!envelope.is_visible_to(&other_publisher));
        assert!(!envelope.is_visible_to(&subscriber));
    }
}
