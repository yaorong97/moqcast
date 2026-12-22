use crate::{
    adaptation::adaptation_request::publish_adaptation_request,
    adaptation::qoe_controller::QoeController,
    catalog::catalog_service::CatalogService,
    events::RoomEvent,
    room::RoomKey,
    signaling::telemetry::{log_publisher_telemetry, log_subscriber_qoe},
    signaling::ws_connection::AuthenticatedConnection,
    state::AppState,
};
use moqcast_core::{
    protocol::{
        ClientSignalingEvent as SignalingClientEvent, PublisherTelemetryReport,
        ServerSignalingEvent, SubscriberQoeReport, TrackBatchEvent, TrackCatalogEntry, TrackEvent,
        VideoKeyframeRequest,
    },
    SessionRole,
};
use std::sync::Mutex;
use tracing::info;

#[derive(Default)]
pub(crate) enum EventForwarding {
    #[default]
    None,
    Publisher(String),
}

#[derive(Default)]
pub(crate) struct DispatchOutcome {
    pub(crate) forwarding: EventForwarding,
    pub(crate) subscriber_qoe: Option<SubscriberQoeReport>,
    pub(crate) publisher_telemetry: Option<PublisherTelemetryReport>,
    pub(crate) adaptation_suggestion: Option<crate::adaptation::qoe_controller::QoeSuggestion>,
    pub(crate) forwarding_event: Option<ServerSignalingEvent>,
}

/// Applies one parsed client event without holding any locks across socket I/O.
pub(crate) fn handle_client_event(
    state: &AppState,
    connection: &AuthenticatedConnection,
    event: &SignalingClientEvent,
) {
    let dispatch =
        || dispatch_client_event(event, connection, &state.catalog, &state.qoe_controller);
    let outcome = if connection.role == SessionRole::Publisher {
        // The socket's earlier check can race with DELETE or idle eviction.
        // Keep the session read lock through the synchronous catalog commit.
        // Cleanup takes the session write lock before removing owned tracks.
        let Ok(sessions) = state.sessions.read() else {
            return;
        };
        if !sessions.is_current_connection(&connection.session_id, connection.connection_id) {
            return;
        }
        dispatch()
    } else {
        dispatch()
    };
    if let Some(report) = outcome.subscriber_qoe.as_ref() {
        log_subscriber_qoe(report);
    }
    if let Some(telemetry) = outcome.publisher_telemetry.as_ref() {
        log_publisher_telemetry(telemetry);
    }
    let target_publisher_id = match outcome.forwarding {
        EventForwarding::None => None,
        EventForwarding::Publisher(publisher_id) => Some(Some(publisher_id)),
    };
    if let (Some(target_publisher_id), Some(event)) =
        (target_publisher_id, outcome.forwarding_event)
    {
        let _ = state.events.send(RoomEvent {
            room: connection.room.clone(),
            target_publisher_id,
            event,
        });
    }
    if let Some(suggestion) = outcome.adaptation_suggestion {
        publish_adaptation_request(&state.events, suggestion);
    }
}

fn dispatch_client_event(
    event: &SignalingClientEvent,
    connection: &AuthenticatedConnection,
    catalog: &CatalogService,
    qoe_controller: &Mutex<QoeController>,
) -> DispatchOutcome {
    match event {
        SignalingClientEvent::TrackPublished(_)
        | SignalingClientEvent::TrackUnpublished(_)
        | SignalingClientEvent::TracksPublished(_)
        | SignalingClientEvent::TracksUnpublished(_) => {
            apply_track_event(event, connection, catalog);
            DispatchOutcome::default()
        }
        SignalingClientEvent::VideoKeyframeRequest(_) => {
            let forwarding = target_publisher_for_keyframe_request(event, connection, catalog)
                .map_or(EventForwarding::None, EventForwarding::Publisher);
            let forwarding_event = match (&forwarding, event) {
                (
                    EventForwarding::Publisher(publisher_id),
                    SignalingClientEvent::VideoKeyframeRequest(request),
                ) => Some(ServerSignalingEvent::VideoKeyframeRequest(
                    VideoKeyframeRequest {
                        track: request.track.clone(),
                        publisher_id: Some(publisher_id.clone()),
                        reason: request.reason.clone(),
                        requested_by: Some(connection.session_id.to_string()),
                    },
                )),
                _ => None,
            };
            DispatchOutcome {
                forwarding,
                forwarding_event,
                ..DispatchOutcome::default()
            }
        }
        SignalingClientEvent::SubscriberQoeReport(_) => {
            let Some(report) = validated_subscriber_qoe(event, connection, catalog) else {
                return DispatchOutcome::default();
            };
            let adaptation_suggestion =
                adaptation_suggestion_for_report(report.clone(), connection, qoe_controller);
            DispatchOutcome {
                subscriber_qoe: Some(report),
                adaptation_suggestion,
                ..DispatchOutcome::default()
            }
        }
        SignalingClientEvent::PublisherTelemetryReport(_) => DispatchOutcome {
            publisher_telemetry: validated_publisher_telemetry(event, connection, catalog),
            ..DispatchOutcome::default()
        },
    }
}

fn apply_track_event(
    event: &SignalingClientEvent,
    connection: &AuthenticatedConnection,
    catalog: &CatalogService,
) -> bool {
    if connection.role != SessionRole::Publisher {
        return false;
    }
    match event {
        SignalingClientEvent::TrackPublished(TrackEvent { track }) => {
            if !track_matches_publisher(track, &connection.room, &connection.publisher_id) {
                return false;
            }
            catalog.publish_track(&connection.room, connection.session_id, track.clone())
        }
        SignalingClientEvent::TrackUnpublished(TrackEvent { track }) => {
            if !track_matches_publisher(track, &connection.room, &connection.publisher_id) {
                return false;
            }
            catalog.unpublish_track(&connection.room, connection.session_id, track)
        }
        SignalingClientEvent::TracksPublished(TrackBatchEvent { tracks }) => {
            if tracks.iter().any(|track| {
                !track_matches_publisher(track, &connection.room, &connection.publisher_id)
            }) {
                return false;
            }
            catalog.publish_tracks(&connection.room, connection.session_id, tracks)
        }
        SignalingClientEvent::TracksUnpublished(TrackBatchEvent { tracks }) => {
            if tracks.iter().any(|track| {
                !track_matches_publisher(track, &connection.room, &connection.publisher_id)
            }) {
                return false;
            }
            catalog.unpublish_tracks(&connection.room, connection.session_id, tracks)
        }
        _ => false,
    }
}

fn track_matches_publisher(track: &TrackCatalogEntry, room: &RoomKey, publisher_id: &str) -> bool {
    track.namespace.tenant_id == room.tenant_id
        && track.namespace.room_id == room.room_id
        && track.namespace.publisher_id == publisher_id
}

fn target_publisher_for_keyframe_request(
    event: &SignalingClientEvent,
    connection: &AuthenticatedConnection,
    catalog: &CatalogService,
) -> Option<String> {
    match event {
        SignalingClientEvent::VideoKeyframeRequest(VideoKeyframeRequest {
            track,
            publisher_id,
            ..
        }) if connection.role == SessionRole::Subscriber => {
            let expected_publisher_id = &connection.publisher_id;
            // The request either names a target publisher explicitly
            // or — by convention — targets the publisher the
            // subscriber is bound to. When neither is the bound
            // publisher, reject without touching the catalog. (The
            // previous code only checked publisher identity and used
            // a `find_map` on `(room, track)` as a backstop, but
            // multiple publishers can share a track name in the same
            // room, so the backstop returned whichever publisher the
            // HashMap iterated first — almost always not the bound
            // publisher — and rejected the request for a real
            // publisher.)
            let requested_publisher_id = publisher_id
                .clone()
                .unwrap_or_else(|| connection.publisher_id.clone());
            if requested_publisher_id != *expected_publisher_id {
                return None;
            }
            // The request targets the right publisher. Confirm that
            // publisher actually publishes this track before we
            // forward the request — otherwise we would amplify a
            // stale or misnamed client request into a fanout for a
            // track the publisher has not registered.
            if !catalog.allow_keyframe_request(&connection.room, expected_publisher_id, track) {
                return None;
            }
            info!(
                event = "video.keyframe.request",
                session_id = %connection.session_id,
                publisher_id = expected_publisher_id,
                track = %track,
                requested_by = "subscriber",
                "keyframe request accepted"
            );
            Some(expected_publisher_id.clone())
        }
        _ => None,
    }
}

fn adaptation_suggestion_for_report(
    report: SubscriberQoeReport,
    connection: &AuthenticatedConnection,
    qoe_controller: &Mutex<QoeController>,
) -> Option<crate::adaptation::qoe_controller::QoeSuggestion> {
    let suggestion = qoe_controller
        .lock()
        .ok()?
        .observe_report(connection.room.clone(), report)?;
    info!(
        event = "publisher.adaptation.request",
        session_id = %connection.session_id,
        publisher_id = suggestion.publisher_id,
        track = %suggestion.track,
        target_state = suggestion.target_state.as_str(),
        source = suggestion.source,
        reason = suggestion.reason,
        sample_count = suggestion.sample_count,
        bad_sample_count = suggestion.bad_sample_count,
        severe_sample_count = suggestion.severe_sample_count,
        max_score = suggestion.max_score,
        avg_score = suggestion.avg_score,
        "publisher adaptation requested"
    );
    Some(suggestion)
}

fn validated_subscriber_qoe(
    event: &SignalingClientEvent,
    connection: &AuthenticatedConnection,
    catalog: &CatalogService,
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
        catalog,
    ) {
        return None;
    }
    let mut report = (**report).clone();
    report.context.publisher_id = Some(connection.publisher_id.clone());
    report.context.session_id = Some(connection.session_id.to_string());
    Some(report)
}

fn validated_publisher_telemetry(
    event: &SignalingClientEvent,
    connection: &AuthenticatedConnection,
    catalog: &CatalogService,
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
        catalog,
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
    connection: &AuthenticatedConnection,
    catalog: &CatalogService,
) -> bool {
    // The report's `publisher_id` (when supplied) must match the
    // publisher the subscriber is bound to. Track ownership in the
    // catalog is then verified against the *bound* publisher, not
    // whichever publisher a `find_map` on `(room, track)` happens to
    // surface first — multiple publishers in the same room can share
    // a track name and the old lookup returned a non-deterministic
    // answer, which caused the QoE controller to drop reports for
    // perfectly valid publisher/track pairs.
    reported_publisher_id.is_none_or(|publisher_id| publisher_id == connection.publisher_id)
        && catalog.publisher_publishes_track(&connection.room, &connection.publisher_id, track)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::signaling::ws_protocol::parse_client_event;
    use crate::tests::{
        client_event_json, connection, publisher_telemetry_event, report, room, track,
    };
    use crate::{
        catalog::catalog_service::CatalogService, catalog::room_registry::RoomRegistry,
        events::RoomEventHub,
    };
    use std::sync::Arc;
    use uuid::Uuid;

    fn catalog(registry: RoomRegistry) -> CatalogService {
        CatalogService::new(registry, Arc::new(RoomEventHub::new(16)), None)
    }

    fn catalog_with_track(publisher_id: &str) -> CatalogService {
        let catalog = catalog(RoomRegistry::default());
        assert!(catalog.publish_track(
            &room("live_123"),
            Uuid::new_v4(),
            track(publisher_id, "camera/main/video"),
        ));
        catalog
    }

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
        let registry = catalog(RoomRegistry::default());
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
            assert!(matches!(outcome.forwarding, EventForwarding::None));
            assert!(outcome.subscriber_qoe.is_none());
            assert!(outcome.publisher_telemetry.is_none());
            assert!(outcome.adaptation_suggestion.is_none());
            assert_eq!(
                registry
                    .snapshot_with_revision(&publisher.room)
                    .map(|(_, tracks)| tracks),
                Some(if published {
                    vec![entry.clone()]
                } else {
                    Vec::new()
                }),
            );
        }
        assert!(registry
            .snapshot_with_revision(&publisher.room)
            .is_some_and(|(_, tracks)| tracks.is_empty()));
    }

    #[test]
    fn publisher_catalog_events_cannot_cross_room_or_tenant_boundaries() {
        let registry = catalog(RoomRegistry::default());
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
            assert!(matches!(outcome.forwarding, EventForwarding::None));
        }
        assert_eq!(registry.registry_snapshot().unwrap().track_count(), 0);
    }

    #[test]
    fn keyframe_requests_route_to_the_bound_publisher() {
        for publisher_id in [None, Some("publisher-1".to_string())] {
            let registry = catalog_with_track("publisher-1");
            let event = SignalingClientEvent::VideoKeyframeRequest(
                moqcast_core::protocol::VideoKeyframeRequest {
                    track: "camera/main/video".to_string(),
                    publisher_id,
                    reason: "decode_gap".to_string(),
                    requested_by: None,
                },
            );
            // Reject the wrong role before any accepted request can start the
            // cooldown. A rejected request must not consume that cooldown.
            let denied = dispatch_client_event(
                &event,
                &connection("publisher", "publisher-1"),
                &registry,
                &Mutex::new(QoeController::default()),
            );
            assert!(matches!(denied.forwarding, EventForwarding::None));
            assert!(denied.forwarding_event.is_none());
            let outcome = dispatch_client_event(
                &event,
                &connection("subscriber", "publisher-1"),
                &registry,
                &Mutex::new(QoeController::default()),
            );
            assert!(
                matches!(outcome.forwarding, EventForwarding::Publisher(ref id) if id == "publisher-1")
            );
        }
    }

    #[test]
    fn qoe_dispatch_normalizes_identity_before_logging_and_adaptation() {
        let subscriber = connection("subscriber", "publisher-1");
        let registry = catalog(RoomRegistry::default());
        // Register the track on the bound publisher so the catalog
        // ownership check (which now scopes the lookup to the bound
        // publisher, not "any publisher in the room") accepts the
        // QoE report. Before the fix, the empty catalog would have
        // returned `None` from the lookup and the report would have
        // been accepted on the permissive fallback — a stale track
        // name would have escaped detection.
        registry.publish_track(
            &subscriber.room,
            subscriber.session_id,
            track("publisher-1", "camera/main/video"),
        );
        let mut qoe = report("spoofed-session", "camera/main/video");
        qoe.context.publisher_id = None;
        qoe.video.decode_errors = 3;
        let wire = client_event_json(SignalingClientEvent::SubscriberQoeReport(Box::new(qoe)));
        let controller = Mutex::new(QoeController::default());
        let outcome = dispatch_client_event(
            &parse_client_event(&wire).expect("valid QoE event"),
            &subscriber,
            &registry,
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
            .adaptation_suggestion
            .expect("hard decode errors trigger adaptation");
        assert_eq!(adaptation.publisher_id, "publisher-1");
        assert_eq!(
            adaptation.target_state,
            moqcast_core::MediaCongestionState::Severe
        );
        assert_eq!(adaptation.sample_count, 1);
        assert!(matches!(outcome.forwarding, EventForwarding::None));

        // A different claimed identity on the same connection must update the
        // same subscriber sample, rather than creating a second viewer.
        let controller = Mutex::new(QoeController::default());
        for (index, claimed_session) in ["spoofed-session", "another-spoofed-session"]
            .iter()
            .enumerate()
        {
            let mut qoe = report(claimed_session, "camera/main/video");
            qoe.video.latency_ms = Some(1400);
            let outcome = dispatch_client_event(
                &SignalingClientEvent::SubscriberQoeReport(Box::new(qoe)),
                &subscriber,
                &registry,
                &controller,
            );
            if index == 0 {
                assert!(outcome.adaptation_suggestion.is_none());
            } else {
                assert_eq!(
                    outcome
                        .adaptation_suggestion
                        .expect("consecutive bad reports trigger")
                        .sample_count,
                    1
                );
            }
        }
    }

    #[test]
    fn qoe_dispatch_rejects_wrong_role_and_catalog_publisher() {
        let event = SignalingClientEvent::SubscriberQoeReport(Box::new(report(
            "subscriber",
            "camera/main/video",
        )));
        for wrong_role in [false, true] {
            let registry = catalog_with_track(if wrong_role {
                "publisher-1"
            } else {
                "publisher-2"
            });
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
                &registry,
                &controller,
            );
            assert!(outcome.subscriber_qoe.is_none());
            assert!(outcome.adaptation_suggestion.is_none());
        }
    }

    #[test]
    fn publisher_telemetry_dispatch_normalizes_identity_and_checks_authority() {
        let publisher = connection("publisher", "publisher-1");
        let wire = client_event_json(publisher_telemetry_event());
        let event = parse_client_event(&wire).expect("valid telemetry event");
        let registry = catalog(RoomRegistry::default());
        // Register the track on the bound publisher so the catalog
        // ownership check accepts the telemetry. Pre-fix the
        // permissive "no entry = accept" fallback would have
        // accepted telemetry for tracks the publisher never
        // registered.
        registry.publish_track(
            &publisher.room,
            publisher.session_id,
            track("publisher-1", "camera/main/video"),
        );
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
        // Track ownership: publisher-1 doesn't own `screen/main/video`
        // (only publisher-2 does), so telemetry for that track is
        // denied by the scoped lookup. The pre-fix `find_map` on
        // `(room, track)` would have returned publisher-2 and
        // denied for the wrong reason — the lookup was not scoped
        // to the bound publisher.
        registry.publish_track(
            &publisher.room,
            publisher.session_id,
            track("publisher-2", "screen/main/video"),
        );
        let other_track_event = {
            let mut telemetry = (**match &event {
                SignalingClientEvent::PublisherTelemetryReport(t) => t,
                _ => unreachable!("event is a telemetry report"),
            })
            .clone();
            telemetry.identity.track = "screen/main/video".to_string();
            SignalingClientEvent::PublisherTelemetryReport(Box::new(telemetry))
        };
        let denied = dispatch_client_event(&other_track_event, &publisher, &registry, &controller);
        assert!(denied.publisher_telemetry.is_none());
    }

    #[test]
    fn subscriber_cannot_change_track_catalog() {
        let registry = catalog(RoomRegistry::default());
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
        assert!(matches!(outcome.forwarding, EventForwarding::None));
        assert!(registry.snapshot_with_revision(&room("live_123")).is_none());
    }

    #[test]
    fn publisher_cannot_publish_another_publishers_track() {
        let registry = catalog(RoomRegistry::default());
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
        assert!(matches!(outcome.forwarding, EventForwarding::None));
        assert!(registry.snapshot_with_revision(&room("live_123")).is_none());
    }

    #[test]
    fn subscriber_keyframe_request_must_target_its_bound_publisher() {
        let registry = catalog_with_track("publisher-1");
        assert!(registry.publish_track(
            &room("live_123"),
            Uuid::new_v4(),
            track("publisher-2", "camera/main/video"),
        ));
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
            &registry,
            &Mutex::new(QoeController::default()),
        );
        assert!(matches!(outcome.forwarding, EventForwarding::None));
        assert!(outcome.forwarding_event.is_none());
    }

    #[test]
    fn subscriber_qoe_report_must_target_its_bound_publisher() {
        let registry = catalog_with_track("publisher-1");
        let mut mismatched = report("subscriber-1", "camera/main/video");
        mismatched.context.publisher_id = Some("publisher-2".to_string());
        let event = client_event_json(SignalingClientEvent::SubscriberQoeReport(Box::new(
            mismatched,
        )));

        let controller = Mutex::new(QoeController::default());
        let outcome = dispatch_client_event(
            &parse_client_event(&event).expect("valid QoE event"),
            &connection("subscriber", "publisher-1"),
            &registry,
            &controller,
        );
        assert!(outcome.subscriber_qoe.is_none());
        assert!(outcome.adaptation_suggestion.is_none());
    }
}
