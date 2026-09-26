use super::{
    qoe_controller::QoeController,
    room_registry::{RoomKey, RoomRegistry},
    state::AppState,
    telemetry::{log_publisher_telemetry, log_subscriber_qoe},
    ws_events::{
        adaptation_json, congestion_state, AdaptationRequest, ConnectionInfo,
        PublisherTelemetryReport, SignalingClientEvent, SignalingEnvelope, SubscriberQoeReport,
        TrackCatalogEntry, TrackEvent, VideoKeyframeRequest,
    },
};
use moqcast_core::SessionRole;
use std::sync::Mutex;
use tracing::info;

#[derive(Default)]
pub(super) enum EventForwarding {
    #[default]
    None,
    Room,
    Publisher(String),
}

#[derive(Default)]
pub(super) struct DispatchOutcome {
    pub(super) forwarding: EventForwarding,
    pub(super) registry_changed: bool,
    pub(super) subscriber_qoe: Option<SubscriberQoeReport>,
    pub(super) publisher_telemetry: Option<PublisherTelemetryReport>,
    pub(super) adaptation: Option<AdaptationRequest>,
}

/// Applies the side effects of one authenticated client event. WebSocket transport only
/// supplies the raw message and keeps ownership of socket I/O.
pub(super) fn handle_client_event(
    state: &AppState,
    connection: &ConnectionInfo,
    raw_event: String,
    event: &SignalingClientEvent,
) {
    let outcome = dispatch_client_event(event, connection, &state.rooms, &state.qoe_controller);
    if let Some(report) = outcome.subscriber_qoe.as_ref() {
        log_subscriber_qoe(report);
    }
    if let Some(telemetry) = outcome.publisher_telemetry.as_ref() {
        log_publisher_telemetry(telemetry);
    }
    if outcome.registry_changed {
        state.persist_room_registry();
    }
    let target_publisher_id = match outcome.forwarding {
        EventForwarding::None => None,
        EventForwarding::Room => Some(None),
        EventForwarding::Publisher(publisher_id) => Some(Some(publisher_id)),
    };
    if let Some(target_publisher_id) = target_publisher_id {
        let _ = state.events.send(SignalingEnvelope {
            room: connection.room.clone(),
            target_publisher_id,
            text: raw_event,
        });
    }
    if let Some(adaptation) = outcome.adaptation {
        let _ = state.events.send(SignalingEnvelope {
            room: connection.room.clone(),
            target_publisher_id: Some(adaptation.publisher_id.clone()),
            text: adaptation_json(adaptation),
        });
    }
}

pub(super) fn dispatch_client_event(
    event: &SignalingClientEvent,
    connection: &ConnectionInfo,
    rooms: &Mutex<RoomRegistry>,
    qoe_controller: &Mutex<QoeController>,
) -> DispatchOutcome {
    match event {
        SignalingClientEvent::TrackPublished(_) | SignalingClientEvent::TrackUnpublished(_) => {
            let registry_changed = observe_room_event_value(event, connection, rooms);
            DispatchOutcome {
                forwarding: if registry_changed {
                    EventForwarding::Room
                } else {
                    EventForwarding::None
                },
                registry_changed,
                ..DispatchOutcome::default()
            }
        }
        SignalingClientEvent::VideoKeyframeRequest(_) => {
            let forwarding = target_publisher_for_event_value(event, connection, rooms)
                .map_or(EventForwarding::None, EventForwarding::Publisher);
            DispatchOutcome {
                forwarding,
                ..DispatchOutcome::default()
            }
        }
        SignalingClientEvent::SubscriberQoeReport(_) => {
            let Some(report) = subscriber_qoe_for_event_value(event, connection, rooms) else {
                return DispatchOutcome::default();
            };
            let adaptation =
                adaptation_request_for_report(report.clone(), connection, qoe_controller);
            DispatchOutcome {
                subscriber_qoe: Some(report),
                adaptation,
                ..DispatchOutcome::default()
            }
        }
        SignalingClientEvent::PublisherTelemetryReport(_) => DispatchOutcome {
            publisher_telemetry: publisher_telemetry_for_event_value(event, connection, rooms),
            ..DispatchOutcome::default()
        },
    }
}

fn observe_room_event_value(
    event: &SignalingClientEvent,
    connection: &ConnectionInfo,
    rooms: &Mutex<RoomRegistry>,
) -> bool {
    if connection.role != SessionRole::Publisher {
        return false;
    }
    let Ok(mut registry) = rooms.lock() else {
        return false;
    };
    match event {
        SignalingClientEvent::TrackPublished(TrackEvent { track }) => {
            if !track_matches_publisher(track, &connection.room, &connection.publisher_id) {
                return false;
            }
            registry.publish_track(&connection.room, track.clone());
            true
        }
        SignalingClientEvent::TrackUnpublished(TrackEvent { track }) => {
            if !track_matches_publisher(track, &connection.room, &connection.publisher_id) {
                return false;
            }
            registry.unpublish_track(&connection.room, track);
            true
        }
        _ => false,
    }
}

fn track_matches_publisher(track: &TrackCatalogEntry, room: &RoomKey, publisher_id: &str) -> bool {
    track.namespace.tenant_id == room.tenant_id
        && track.namespace.room_id == room.room_id
        && track.namespace.publisher_id == publisher_id
}

fn target_publisher_for_event_value(
    event: &SignalingClientEvent,
    connection: &ConnectionInfo,
    rooms: &Mutex<RoomRegistry>,
) -> Option<String> {
    match event {
        SignalingClientEvent::VideoKeyframeRequest(VideoKeyframeRequest {
            track,
            publisher_id,
            ..
        }) if connection.role == SessionRole::Subscriber => {
            let expected_publisher_id = &connection.publisher_id;
            let requested_publisher_id = publisher_id
                .clone()
                .or_else(|| publisher_for_track(rooms, &connection.room, track));
            if requested_publisher_id.as_deref() == Some(expected_publisher_id) {
                info!(
                    event = "video.keyframe.request",
                    session_id = %connection.session_id,
                    publisher_id = expected_publisher_id,
                    track = %track,
                    requested_by = "subscriber",
                    "keyframe request accepted"
                );
                Some(expected_publisher_id.clone())
            } else {
                None
            }
        }
        _ => None,
    }
}

fn adaptation_request_for_report(
    report: SubscriberQoeReport,
    connection: &ConnectionInfo,
    qoe_controller: &Mutex<QoeController>,
) -> Option<AdaptationRequest> {
    let suggestion = qoe_controller
        .lock()
        .ok()?
        .observe_report(connection.room.clone(), report)?;
    info!(
        event = "publisher.adaptation.request",
        session_id = %connection.session_id,
        publisher_id = suggestion.publisher_id,
        track = %suggestion.track,
        target_state = suggestion.target_state,
        source = suggestion.source,
        reason = suggestion.reason,
        sample_count = suggestion.sample_count,
        bad_sample_count = suggestion.bad_sample_count,
        severe_sample_count = suggestion.severe_sample_count,
        max_score = suggestion.max_score,
        avg_score = suggestion.avg_score,
        "publisher adaptation requested"
    );
    Some(AdaptationRequest {
        publisher_id: suggestion.publisher_id,
        track: suggestion.track,
        target_state: congestion_state(suggestion.target_state),
        source: suggestion.source.to_string(),
        reason: suggestion.reason.to_string(),
        sample_count: suggestion.sample_count as u64,
        bad_sample_count: suggestion.bad_sample_count as u64,
        severe_sample_count: suggestion.severe_sample_count as u64,
        max_score: suggestion.max_score,
        avg_score: suggestion.avg_score,
    })
}

fn subscriber_qoe_for_event_value(
    event: &SignalingClientEvent,
    connection: &ConnectionInfo,
    rooms: &Mutex<RoomRegistry>,
) -> Option<SubscriberQoeReport> {
    if connection.role != SessionRole::Subscriber {
        return None;
    }
    let SignalingClientEvent::SubscriberQoeReport(report) = event else {
        return None;
    };
    if !report_matches_connection(
        &report.context.track,
        report.context.publisher_id.as_deref(),
        connection,
        rooms,
    ) {
        return None;
    }
    let mut report = (**report).clone();
    report.context.publisher_id = Some(connection.publisher_id.clone());
    report.context.session_id = Some(connection.session_id.to_string());
    Some(report)
}

fn publisher_telemetry_for_event_value(
    event: &SignalingClientEvent,
    connection: &ConnectionInfo,
    rooms: &Mutex<RoomRegistry>,
) -> Option<PublisherTelemetryReport> {
    if connection.role != SessionRole::Publisher {
        return None;
    }
    let SignalingClientEvent::PublisherTelemetryReport(telemetry) = event else {
        return None;
    };
    if !report_matches_connection(
        &telemetry.identity.track,
        telemetry.identity.publisher_id.as_deref(),
        connection,
        rooms,
    ) {
        return None;
    }
    let mut telemetry = (**telemetry).clone();
    telemetry.identity.publisher_id = Some(connection.publisher_id.clone());
    telemetry.identity.session_id = Some(connection.session_id.to_string());
    Some(telemetry)
}

fn report_matches_connection(
    track: &str,
    reported_publisher_id: Option<&str>,
    connection: &ConnectionInfo,
    rooms: &Mutex<RoomRegistry>,
) -> bool {
    reported_publisher_id.is_none_or(|publisher_id| publisher_id == connection.publisher_id)
        && publisher_for_track(rooms, &connection.room, track)
            .is_none_or(|publisher_id| publisher_id == connection.publisher_id)
}

fn publisher_for_track(rooms: &Mutex<RoomRegistry>, room: &RoomKey, track: &str) -> Option<String> {
    rooms.lock().ok()?.publisher_for_track(room, track)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::{
        client_event_json, connection, publisher_telemetry_event, report, room, track,
    };
    use crate::ws_events::parse_client_event;

    #[test]
    fn client_event_parser_rejects_invalid_protocol_envelopes() {
        let wire = client_event_json(SignalingClientEvent::SubscriberQoeReport(Box::new(report(
            "untrusted-session",
            "camera/main/video",
        ))));
        assert!(parse_client_event(&wire).is_some());
        let mut value: serde_json::Value = serde_json::from_str(&wire).expect("valid JSON");
        value["schema_version"] = serde_json::json!(moqcast_core::PROTOCOL_SCHEMA_VERSION + 1);
        assert!(parse_client_event(&value.to_string()).is_none());
        value
            .as_object_mut()
            .expect("envelope object")
            .remove("schema_version");
        assert!(parse_client_event(&value.to_string()).is_none());
        value["schema_version"] = serde_json::json!(moqcast_core::PROTOCOL_SCHEMA_VERSION);
        value["type"] = serde_json::json!("unknown.event");
        assert!(parse_client_event(&value.to_string()).is_none());
        assert!(parse_client_event("not json").is_none());
    }

    #[test]
    fn publisher_catalog_events_are_dispatched_to_the_room() {
        let registry = Mutex::new(RoomRegistry::default());
        let controller = Mutex::new(QoeController::default());
        let publisher = connection("publisher", "publisher-1");
        let entry = track("publisher-1", "camera/main/video");
        for event in [
            SignalingClientEvent::TrackPublished(moqcast_core::protocol::TrackEvent {
                track: entry.clone(),
            }),
            SignalingClientEvent::TrackUnpublished(moqcast_core::protocol::TrackEvent {
                track: entry.clone(),
            }),
        ] {
            let published = matches!(&event, SignalingClientEvent::TrackPublished(_));
            let wire = client_event_json(event);
            let outcome = dispatch_client_event(
                &parse_client_event(&wire).expect("valid catalog event"),
                &publisher,
                &registry,
                &controller,
            );
            assert!(outcome.registry_changed);
            assert!(matches!(outcome.forwarding, EventForwarding::Room));
            assert!(outcome.subscriber_qoe.is_none());
            assert!(outcome.publisher_telemetry.is_none());
            assert!(outcome.adaptation.is_none());
            assert_eq!(
                registry
                    .lock()
                    .expect("registry lock")
                    .snapshot(&publisher.room),
                published.then(|| vec![entry.clone()]),
            );
        }
        assert!(registry
            .lock()
            .expect("registry lock")
            .snapshot(&publisher.room)
            .is_none());
    }

    #[test]
    fn publisher_catalog_events_cannot_cross_room_or_tenant_boundaries() {
        let registry = Mutex::new(RoomRegistry::default());
        let publisher = connection("publisher", "publisher-1");
        for is_other_tenant in [false, true] {
            let mut entry = track("publisher-1", "camera/main/video");
            if is_other_tenant {
                entry.namespace.tenant_id = "other-tenant".to_string();
            } else {
                entry.namespace.room_id = "other-room".to_string();
            }
            let outcome = dispatch_client_event(
                &SignalingClientEvent::TrackPublished(moqcast_core::protocol::TrackEvent {
                    track: entry,
                }),
                &publisher,
                &registry,
                &Mutex::new(QoeController::default()),
            );
            assert!(!outcome.registry_changed);
            assert!(matches!(outcome.forwarding, EventForwarding::None));
        }
        assert!(registry.lock().expect("registry lock").rooms.is_empty());
    }

    #[test]
    fn keyframe_requests_route_to_the_bound_publisher() {
        let mut rooms = RoomRegistry::default();
        rooms.publish_track(&room("live_123"), track("publisher-1", "camera/main/video"));
        let registry = Mutex::new(rooms);
        for publisher_id in [None, Some("publisher-1".to_string())] {
            let event = SignalingClientEvent::VideoKeyframeRequest(
                moqcast_core::protocol::VideoKeyframeRequest {
                    track: "camera/main/video".to_string(),
                    publisher_id,
                    reason: "decode_gap".to_string(),
                    requested_by: None,
                },
            );
            let outcome = dispatch_client_event(
                &event,
                &connection("subscriber", "publisher-1"),
                &registry,
                &Mutex::new(QoeController::default()),
            );
            assert!(
                matches!(outcome.forwarding, EventForwarding::Publisher(ref id) if id == "publisher-1")
            );
            assert!(!outcome.registry_changed);
            let denied = dispatch_client_event(
                &event,
                &connection("publisher", "publisher-1"),
                &registry,
                &Mutex::new(QoeController::default()),
            );
            assert!(matches!(denied.forwarding, EventForwarding::None));
        }
    }

    #[test]
    fn qoe_dispatch_normalizes_identity_before_logging_and_adaptation() {
        let subscriber = connection("subscriber", "publisher-1");
        let mut qoe = report("spoofed-session", "camera/main/video");
        qoe.context.publisher_id = None;
        qoe.video.decode_errors = 3;
        let wire = client_event_json(SignalingClientEvent::SubscriberQoeReport(Box::new(qoe)));
        let controller = Mutex::new(QoeController::default());
        let outcome = dispatch_client_event(
            &parse_client_event(&wire).expect("valid QoE event"),
            &subscriber,
            &Mutex::new(RoomRegistry::default()),
            &controller,
        );
        let normalized = outcome.subscriber_qoe.expect("accepted QoE report");
        assert_eq!(
            normalized.context.session_id,
            Some(subscriber.session_id.to_string())
        );
        assert_eq!(
            normalized.context.publisher_id.as_deref(),
            Some("publisher-1")
        );
        let adaptation = outcome
            .adaptation
            .expect("hard decode errors trigger adaptation");
        assert_eq!(adaptation.publisher_id, "publisher-1");
        assert_eq!(
            adaptation.target_state,
            moqcast_core::MediaCongestionState::Severe
        );
        assert!(matches!(outcome.forwarding, EventForwarding::None));
        let controller = controller.lock().expect("controller lock");
        let window = controller.tracks.values().next().expect("QoE window");
        assert!(window
            .samples
            .contains_key(&subscriber.session_id.to_string()));
        assert!(!window.samples.contains_key("spoofed-session"));
    }

    #[test]
    fn qoe_dispatch_rejects_wrong_role_and_catalog_publisher() {
        let event = SignalingClientEvent::SubscriberQoeReport(Box::new(report(
            "subscriber",
            "camera/main/video",
        )));
        for wrong_role in [false, true] {
            let mut rooms = RoomRegistry::default();
            if !wrong_role {
                rooms.publish_track(&room("live_123"), track("publisher-2", "camera/main/video"));
            }
            let controller = Mutex::new(QoeController::default());
            let outcome = dispatch_client_event(
                &event,
                &connection(
                    if wrong_role {
                        "publisher"
                    } else {
                        "subscriber"
                    },
                    "publisher-1",
                ),
                &Mutex::new(rooms),
                &controller,
            );
            assert!(outcome.subscriber_qoe.is_none());
            assert!(outcome.adaptation.is_none());
            assert!(controller
                .lock()
                .expect("controller lock")
                .tracks
                .is_empty());
        }
    }

    #[test]
    fn publisher_telemetry_dispatch_normalizes_identity_and_checks_authority() {
        let publisher = connection("publisher", "publisher-1");
        let wire = client_event_json(publisher_telemetry_event());
        let event = parse_client_event(&wire).expect("valid telemetry event");
        let registry = Mutex::new(RoomRegistry::default());
        let controller = Mutex::new(QoeController::default());
        let outcome = dispatch_client_event(&event, &publisher, &registry, &controller);
        let telemetry = outcome.publisher_telemetry.expect("accepted telemetry");
        assert_eq!(
            telemetry.identity.publisher_id.as_deref(),
            Some("publisher-1")
        );
        assert_eq!(
            telemetry.identity.session_id,
            Some(publisher.session_id.to_string())
        );
        assert!(matches!(outcome.forwarding, EventForwarding::None));
        let denied = dispatch_client_event(
            &event,
            &connection("subscriber", "publisher-1"),
            &registry,
            &controller,
        );
        assert!(denied.publisher_telemetry.is_none());
        let mut mismatched = telemetry.clone();
        mismatched.identity.publisher_id = Some("publisher-2".to_string());
        let denied = dispatch_client_event(
            &SignalingClientEvent::PublisherTelemetryReport(Box::new(mismatched)),
            &publisher,
            &registry,
            &controller,
        );
        assert!(denied.publisher_telemetry.is_none());
        registry
            .lock()
            .expect("registry lock")
            .publish_track(&publisher.room, track("publisher-2", "camera/main/video"));
        let denied = dispatch_client_event(&event, &publisher, &registry, &controller);
        assert!(denied.publisher_telemetry.is_none());
    }

    #[test]
    fn subscriber_cannot_change_track_catalog() {
        let registry = Mutex::new(RoomRegistry::default());
        let event = client_event_json(SignalingClientEvent::TrackPublished(
            moqcast_core::protocol::TrackEvent {
                track: track("publisher-1", "camera/main/video"),
            },
        ));

        let outcome = dispatch_client_event(
            &parse_client_event(&event).expect("valid track event"),
            &connection("subscriber", "publisher-1"),
            &registry,
            &Mutex::new(QoeController::default()),
        );
        assert!(!outcome.registry_changed);
        assert!(matches!(outcome.forwarding, EventForwarding::None));
        assert!(registry
            .lock()
            .expect("registry lock")
            .snapshot(&room("live_123"))
            .is_none());
    }

    #[test]
    fn publisher_cannot_publish_another_publishers_track() {
        let registry = Mutex::new(RoomRegistry::default());
        let event = client_event_json(SignalingClientEvent::TrackPublished(
            moqcast_core::protocol::TrackEvent {
                track: track("publisher-2", "camera/main/video"),
            },
        ));

        let outcome = dispatch_client_event(
            &parse_client_event(&event).expect("valid track event"),
            &connection("publisher", "publisher-1"),
            &registry,
            &Mutex::new(QoeController::default()),
        );
        assert!(!outcome.registry_changed);
        assert!(matches!(outcome.forwarding, EventForwarding::None));
        assert!(registry
            .lock()
            .expect("registry lock")
            .snapshot(&room("live_123"))
            .is_none());
    }

    #[test]
    fn subscriber_keyframe_request_must_target_its_bound_publisher() {
        let event = serde_json::json!({
            "schema_version": moqcast_core::PROTOCOL_SCHEMA_VERSION,
            "type": "video.keyframe.request",
            "payload": {
                "track": "camera/main/video",
                "publisher_id": "publisher-2",
                "reason": "decode_gap",
            },
        })
        .to_string();

        let outcome = dispatch_client_event(
            &parse_client_event(&event).expect("valid keyframe event"),
            &connection("subscriber", "publisher-1"),
            &Mutex::new(RoomRegistry::default()),
            &Mutex::new(QoeController::default()),
        );
        assert!(matches!(outcome.forwarding, EventForwarding::None));
    }

    #[test]
    fn subscriber_qoe_report_must_target_its_bound_publisher() {
        let mut mismatched = report("subscriber-1", "camera/main/video");
        mismatched.context.publisher_id = Some("publisher-2".to_string());
        let event = client_event_json(SignalingClientEvent::SubscriberQoeReport(Box::new(
            mismatched,
        )));

        let controller = Mutex::new(QoeController::default());
        let outcome = dispatch_client_event(
            &parse_client_event(&event).expect("valid QoE event"),
            &connection("subscriber", "publisher-1"),
            &Mutex::new(RoomRegistry::default()),
            &controller,
        );
        assert!(outcome.subscriber_qoe.is_none());
        assert!(outcome.adaptation.is_none());
        assert!(controller
            .lock()
            .expect("controller lock")
            .tracks
            .is_empty());
    }
}
