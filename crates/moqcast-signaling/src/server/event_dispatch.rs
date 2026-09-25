use super::{
    qoe_controller::QoeController,
    room_registry::{RoomKey, RoomRegistry},
    ws_events::{
        AdaptationRequest, ClientSignalingMessage, ConnectionInfo, PublisherTelemetryReport,
        ServerSignalingEvent, ServerSignalingMessage, SignalingClientEvent, SignalingEnvelope,
        SubscriberQoeReport, TrackCatalogEntry, TrackEvent, VideoKeyframeRequest,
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

impl SignalingEnvelope {
    pub(super) fn is_visible_to(&self, connection: &ConnectionInfo) -> bool {
        match self.target_publisher_id.as_deref() {
            Some(target) => {
                connection.role == SessionRole::Publisher && connection.publisher_id == target
            }
            None => true,
        }
    }
}

pub(super) fn parse_client_event(text: &str) -> Option<SignalingClientEvent> {
    let message = serde_json::from_str::<ClientSignalingMessage>(text).ok()?;
    (message.schema_version == moqcast_core::PROTOCOL_SCHEMA_VERSION).then_some(message.event)
}

pub(super) fn server_event_json(event: ServerSignalingEvent) -> String {
    serde_json::to_string(&ServerSignalingMessage::new(event))
        .expect("server signaling event must serialize")
}

pub(super) fn adaptation_json(adaptation: AdaptationRequest) -> String {
    server_event_json(ServerSignalingEvent::PublisherAdaptationRequest(adaptation))
}

pub(super) fn congestion_state(value: &str) -> moqcast_core::MediaCongestionState {
    match value {
        "severe" => moqcast_core::MediaCongestionState::Severe,
        "congested" => moqcast_core::MediaCongestionState::Congested,
        "guarded" => moqcast_core::MediaCongestionState::Guarded,
        _ => moqcast_core::MediaCongestionState::Normal,
    }
}
