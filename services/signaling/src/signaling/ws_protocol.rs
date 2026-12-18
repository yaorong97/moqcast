//! JSON codec for signaling messages sent over WebSocket.

use moqcast_core::protocol::{
    ClientSignalingEvent, ClientSignalingMessage, ServerSignalingEvent, ServerSignalingMessage,
};

pub(crate) fn parse_client_event(text: &str) -> Option<ClientSignalingEvent> {
    let message = serde_json::from_str::<ClientSignalingMessage>(text).ok()?;
    (message.schema_version == moqcast_core::PROTOCOL_SCHEMA_VERSION).then_some(message.event)
}

pub(crate) fn server_event_json(event: ServerSignalingEvent) -> Option<String> {
    serde_json::to_string(&ServerSignalingMessage::new(event))
        .map_err(|error| tracing::error!(%error, "failed to serialize server signaling event"))
        .ok()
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

        let parsed = serde_json::from_value::<ClientSignalingEvent>(event)
            .expect("parse legacy subscriber QoE report");
        let ClientSignalingEvent::SubscriberQoeReport(report) = parsed else {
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
        let ClientSignalingEvent::PublisherTelemetryReport(report) = parsed else {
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
