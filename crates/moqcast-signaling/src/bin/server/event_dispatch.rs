use super::{
    qoe_controller::QoeController,
    room_registry::{RoomKey, RoomRegistry},
    ws_events::{
        AdaptationRequest, ClientSignalingMessage, ConnectionInfo, PublisherTelemetryReport,
        ServerSignalingEvent, ServerSignalingMessage, SignalingClientEvent, SignalingEnvelope,
        SubscriberQoeReport, TrackCatalogEntry, TrackEvent, VideoKeyframeRequest,
    },
};
use std::sync::Mutex;
use tracing::info;

pub(super) fn observe_room_event(
    text: &str,
    connection: &ConnectionInfo,
    rooms: &Mutex<RoomRegistry>,
) -> bool {
    let Some(event) = parse_client_event(text) else {
        return false;
    };
    if connection.role.as_deref() != Some("publisher") {
        return false;
    }
    let Some(publisher_id) = connection.publisher_id.as_deref() else {
        return false;
    };
    let Ok(mut registry) = rooms.lock() else {
        return false;
    };
    match event {
        SignalingClientEvent::TrackPublished(TrackEvent { track }) => {
            if !track_matches_publisher(&track, &connection.room, publisher_id) {
                return false;
            }
            registry.publish_track(&connection.room, track);
            true
        }
        SignalingClientEvent::TrackUnpublished(TrackEvent { track }) => {
            if !track_matches_publisher(&track, &connection.room, publisher_id) {
                return false;
            }
            registry.unpublish_track(&connection.room, &track);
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

pub(super) fn target_publisher_for_event(
    text: &str,
    connection: &ConnectionInfo,
    rooms: &Mutex<RoomRegistry>,
) -> Option<String> {
    let event = parse_client_event(text)?;
    match event {
        SignalingClientEvent::VideoKeyframeRequest(VideoKeyframeRequest {
            track,
            publisher_id,
            ..
        }) if connection.role.as_deref() == Some("subscriber") => {
            let expected_publisher_id = connection.publisher_id.as_deref()?;
            let requested_publisher_id =
                publisher_id.or_else(|| publisher_for_track(rooms, &connection.room, &track));
            if requested_publisher_id.as_deref() == Some(expected_publisher_id) {
                info!(
                    event = "video.keyframe.request",
                    session_id = connection.session_id.as_deref().unwrap_or(""),
                    publisher_id = expected_publisher_id,
                    track = %track,
                    requested_by = connection.role.as_deref().unwrap_or("unknown"),
                    "keyframe request accepted"
                );
                Some(expected_publisher_id.to_string())
            } else {
                None
            }
        }
        _ => None,
    }
}

pub(super) fn adaptation_request_for(
    text: &str,
    connection: &ConnectionInfo,
    rooms: &Mutex<RoomRegistry>,
    qoe_controller: &Mutex<QoeController>,
) -> Option<AdaptationRequest> {
    let event = parse_client_event(text)?;
    if connection.role.as_deref() != Some("subscriber") {
        return None;
    }
    let SignalingClientEvent::SubscriberQoeReport(report) = event else {
        return None;
    };
    let mut report = *report;
    let expected_publisher_id = connection.publisher_id.as_deref()?;
    if let Some(reported_publisher_id) = report.context.publisher_id.as_deref() {
        if reported_publisher_id != expected_publisher_id {
            return None;
        }
    }
    if let Some(catalog_publisher_id) =
        publisher_for_track(rooms, &connection.room, &report.context.track)
    {
        if catalog_publisher_id != expected_publisher_id {
            return None;
        }
    }
    report.context.publisher_id = Some(expected_publisher_id.to_string());
    report.context.session_id = connection.session_id.clone();
    let suggestion = qoe_controller
        .lock()
        .ok()?
        .observe_report(connection.room.clone(), report)?;
    info!(
        event = "publisher.adaptation.request",
        session_id = connection.session_id.as_deref().unwrap_or(""),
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

pub(super) fn subscriber_qoe_for_event(
    text: &str,
    connection: &ConnectionInfo,
    rooms: &Mutex<RoomRegistry>,
) -> Option<SubscriberQoeReport> {
    let event = parse_client_event(text)?;
    if connection.role.as_deref() != Some("subscriber") {
        return None;
    }
    let SignalingClientEvent::SubscriberQoeReport(report) = event else {
        return None;
    };
    let mut report = *report;
    let expected_publisher_id = connection.publisher_id.as_deref()?;
    if let Some(reported_publisher_id) = report.context.publisher_id.as_deref() {
        if reported_publisher_id != expected_publisher_id {
            return None;
        }
    }
    if let Some(catalog_publisher_id) =
        publisher_for_track(rooms, &connection.room, &report.context.track)
    {
        if catalog_publisher_id != expected_publisher_id {
            return None;
        }
    }
    report.context.publisher_id = Some(expected_publisher_id.to_string());
    report.context.session_id = connection.session_id.clone();
    Some(report)
}

pub(super) fn publisher_telemetry_for_event(
    text: &str,
    connection: &ConnectionInfo,
    rooms: &Mutex<RoomRegistry>,
) -> Option<PublisherTelemetryReport> {
    let event = parse_client_event(text)?;
    if connection.role.as_deref() != Some("publisher") {
        return None;
    }
    let SignalingClientEvent::PublisherTelemetryReport(telemetry) = event else {
        return None;
    };
    let mut telemetry = *telemetry;
    let expected_publisher_id = connection.publisher_id.as_deref()?;
    if let Some(reported_publisher_id) = telemetry.identity.publisher_id.as_deref() {
        if reported_publisher_id != expected_publisher_id {
            return None;
        }
    }
    if let Some(catalog_publisher_id) =
        publisher_for_track(rooms, &connection.room, &telemetry.identity.track)
    {
        if catalog_publisher_id != expected_publisher_id {
            return None;
        }
    }
    telemetry.identity.publisher_id = Some(expected_publisher_id.to_string());
    telemetry.identity.session_id = connection.session_id.clone();
    Some(telemetry)
}

fn publisher_for_track(rooms: &Mutex<RoomRegistry>, room: &RoomKey, track: &str) -> Option<String> {
    rooms.lock().ok()?.publisher_for_track(room, track)
}

impl SignalingEnvelope {
    pub(super) fn is_visible_to(&self, connection: &ConnectionInfo) -> bool {
        match self.target_publisher_id.as_deref() {
            Some(target) => {
                connection.role.as_deref() == Some("publisher")
                    && connection.publisher_id.as_deref() == Some(target)
            }
            None => true,
        }
    }
}

fn parse_client_event(text: &str) -> Option<SignalingClientEvent> {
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
