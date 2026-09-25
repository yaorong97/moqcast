use super::{
    admin_api::build_admin_overview,
    auth::{
        apply_trusted_identity, claims_match_session_record, trusted_identity_header,
        TrustedIdentity,
    },
    build_router,
    event_dispatch::{dispatch_client_event, parse_client_event, EventForwarding},
    event_hub::RoomEventHub,
    lifecycle::run_state_janitor,
    observability::{metrics, readyz},
    qoe_controller::{QoeController, QoePressure, QOE_SAMPLE_TTL},
    relay_stats_client::{
        relay_track_pressure, relay_transport_state, room_for_relay_namespace,
        RelayPressureSnapshot, RelayStatsSnapshot, RelayStatsWindow, RelaySubscriberStatsSnapshot,
        RelayTrackPressureSample, RelayTrackStatsSnapshot,
    },
    room_registry::{RegistryPersistence, RegistrySnapshot, RegistryStore, RoomKey, RoomRegistry},
    session_api::{validate_session_request, MAX_VIDEO_WIDTH},
    session_registry::{SessionRecord, SessionRegistry},
    state::AppState,
    ws_events::{
        ConnectionInfo, SignalingClientEvent, SignalingEnvelope, SubscriberQoeReport,
        TrackCatalogEntry,
    },
};
use axum::{
    body::{to_bytes, Body},
    extract::State,
    http::{
        header::{AUTHORIZATION, CONTENT_TYPE},
        HeaderMap, HeaderValue, Method, Request, StatusCode,
    },
};
use futures_util::{SinkExt, StreamExt};
use moqcast_core::protocol::{
    AudioQoe, ClientSignalingEvent, ClientSignalingMessage, ProtocolNamespace as NamespaceValue,
    RelayPressure, ReportContext, TrackEvent, VideoQoe,
};
use moqcast_core::{
    CreateSessionRequest, CreateSessionResponse, MediaTokenClaims, SessionRole,
    ENCODED_FRAME_OBJECT_FORMAT, MOQ_DRAFT_VERSION,
};
use moqcast_signaling::{SessionService, VideoProfilePolicy};
use std::{
    fs,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message as TungsteniteMessage;
use tower::ServiceExt;
use uuid::Uuid;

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

fn publisher_telemetry_event() -> SignalingClientEvent {
    let event = serde_json::json!({
        "schema_version": 1,
        "type": "publisher.telemetry.report",
        "payload": {
            "track": "camera/main/video",
            "video_delta_transport_mode": "reliable_stream",
            "congestion_state": "normal",
            "video_profile": "720p30",
            "send_kbps": 1_500.0,
            "pending_objects": 1,
            "pending_bytes": 1_024,
            "max_pending_objects": 8,
            "write_p50_ms": 2.0,
            "write_p95_ms": 5.0,
            "max_write_ms": 8.0,
            "max_object_age_ms": 12.0,
            "dropped_objects": 0,
            "dropped_video_delta_objects": 0,
            "decoder_queue_drops": 0,
            "keyframe_requests_sent": 0,
            "drop_reason_writer_missing": 0,
            "drop_reason_pending_limit": 0,
            "drop_reason_object_age": 0,
            "drop_reason_writer_slow": 0,
            "drop_reason_severe_congestion": 0,
            "drop_reason_dependency": 0,
            "drop_reason_encoder_queue": 0,
            "drop_reason_decoder_queue": 0,
            "datagram_preferred_objects": 0,
            "datagram_fallback_objects": 0,
            "stream_sent_objects": 120,
            "qoe_reports_sent": 4,
            "qoe_reports_received": 3,
            "qoe_adaptation_requests_received": 1,
            "future_transport_metric": 42,
        }
    });

    serde_json::from_value::<SignalingClientEvent>(event)
        .expect("parse legacy publisher telemetry report")
}

fn room(room_id: &str) -> RoomKey {
    RoomKey {
        tenant_id: "demo".to_string(),
        room_id: room_id.to_string(),
    }
}

fn report(session_id: &str, track: &str) -> SubscriberQoeReport {
    SubscriberQoeReport {
        context: ReportContext {
            session_id: Some(session_id.to_string()),
            publisher_id: Some("publisher-1".to_string()),
            track: track.to_string(),
        },
        video: VideoQoe {
            first_frame_ms: None,
            receive_kbps: 1000.0,
            decode_fps: 30.0,
            paint_fps: 30.0,
            latency_ms: Some(120),
            receive_latency_ms: None,
            receive_to_decode_ms: None,
            decode_latency_ms: None,
            paint_latency_ms: None,
            decode_to_paint_ms: None,
            video_decode_gap_count: None,
            video_decode_max_gap_ms: None,
            decode_errors: 0,
            waiting_for_keyframe: false,
        },
        audio: AudioQoe {
            audio_playout_queue_ms: None,
            audio_playout_latency_ms: None,
            av_sync_skew_ms: None,
            av_sync_corrections: None,
            audio_jitter_underflow_frames: None,
            audio_jitter_dropped_frames: None,
        },
        relay: RelayPressure {
            relay_track_dropped_delta: None,
            relay_track_slow_subscribers: None,
            relay_subscriber_queued_objects: None,
            relay_subscriber_queued_bytes: None,
            relay_subscriber_slow_strikes: None,
        },
    }
}

fn track(publisher_id: &str, track: &str) -> TrackCatalogEntry {
    TrackCatalogEntry {
        namespace: NamespaceValue {
            tenant_id: "demo".to_string(),
            room_id: "live_123".to_string(),
            publisher_id: publisher_id.to_string(),
        },
        track: track.to_string(),
        kind: "video".to_string(),
        codec: "vp8".to_string(),
        width: Some(1280),
        height: Some(720),
        fps: Some(30),
        bitrate_bps: Some(1_000_000),
    }
}

fn session_record(session_id: Uuid, role: SessionRole, publisher_id: &str) -> SessionRecord {
    SessionRecord {
        session_id,
        room: room("live_123"),
        role,
        publisher_id: publisher_id.to_string(),
        active_connection_id: None,
        expires_at: Instant::now() + Duration::from_secs(3_600),
    }
}

fn relay_track() -> RelayTrackStatsSnapshot {
    RelayTrackStatsSnapshot {
        namespace: "tenant/demo/room/live_123/publisher/publisher-1".to_string(),
        track: "camera/main/video".to_string(),
        ingested_objects: 0,
        ingested_bytes: 0,
        fanout_objects: 0,
        fanout_bytes: 0,
        slow_subscribers: 0,
        ingested_datagram_objects: 0,
        ingested_datagram_bytes: 0,
        fanout_datagram_objects: 0,
        fanout_datagram_send_failures: 0,
        fanout_stream_objects: 0,
        queued_fanout_objects: 0,
        subscriber_queue_dropped_delta: 0,
        subscriber_queue_dropped_non_delta: 0,
    }
}

fn relay_pressure_after_zero_baseline(relay: &RelayStatsSnapshot) -> RelayPressureSnapshot {
    let baseline = RelayStatsSnapshot {
        track_stats: relay
            .track_stats
            .iter()
            .map(|track| RelayTrackStatsSnapshot {
                namespace: track.namespace.clone(),
                track: track.track.clone(),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    let mut window = RelayStatsWindow::default();
    window.observe(&baseline);
    window.observe(relay)
}

#[test]
fn healthy_qoe_does_not_trigger_adaptation() {
    let mut controller = QoeController::default();

    assert!(controller
        .observe_report(
            room("live_123"),
            report("subscriber-1", "camera/main/video")
        )
        .is_none());
}

#[test]
fn congested_majority_triggers_adaptation() {
    let mut controller = QoeController::default();
    let mut first = report("subscriber-1", "camera/main/video");
    first.video.paint_fps = 8.0;
    let mut congested = report("subscriber-2", "camera/main/video");
    congested.video.paint_fps = 8.0;

    assert!(controller.observe_report(room("live_123"), first).is_none());
    let suggestion = controller
        .observe_report(room("live_123"), congested)
        .expect("confirmed active subscribers are congested");

    assert_eq!(suggestion.target_state, "congested");
    assert_eq!(suggestion.source, "subscriber_qoe");
    assert_eq!(suggestion.reason, "paint_fps_low");
    assert_eq!(suggestion.sample_count, 2);
    assert_eq!(suggestion.bad_sample_count, 2);
    assert_eq!(suggestion.severe_sample_count, 0);
}

#[test]
fn hard_decode_error_triggers_severe_immediately() {
    let mut controller = QoeController::default();
    let mut severe = report("subscriber-1", "camera/main/video");
    severe.video.decode_errors = 3;

    let suggestion = controller
        .observe_report(room("live_123"), severe)
        .expect("decode errors should trigger immediately");

    assert_eq!(suggestion.target_state, "severe");
    assert_eq!(suggestion.source, "subscriber_qoe");
    assert_eq!(suggestion.reason, "decode_errors");
    assert_eq!(suggestion.sample_count, 1);
    assert_eq!(suggestion.bad_sample_count, 1);
    assert_eq!(suggestion.severe_sample_count, 1);
}

#[test]
fn single_latency_severe_sample_does_not_trigger_immediately() {
    let mut controller = QoeController::default();
    let mut severe = report("subscriber-1", "camera/main/video");
    severe.video.paint_latency_ms = Some(1_500);

    assert!(controller
        .observe_report(room("live_123"), severe)
        .is_none());
}

#[test]
fn consecutive_latency_severe_reports_from_one_subscriber_trigger_adaptation() {
    let mut controller = QoeController::default();
    let mut first = report("subscriber-1", "camera/main/video");
    first.video.paint_latency_ms = Some(1_500);
    let mut second = report("subscriber-1", "camera/main/video");
    second.video.paint_latency_ms = Some(1_500);

    assert!(controller.observe_report(room("live_123"), first).is_none());
    let suggestion = controller
        .observe_report(room("live_123"), second)
        .expect("repeated severe latency from one subscriber should trigger adaptation");

    assert_eq!(suggestion.target_state, "severe");
    assert_eq!(suggestion.reason, "media_latency_severe");
    assert_eq!(suggestion.sample_count, 1);
}

#[test]
fn consecutive_congested_reports_from_one_subscriber_trigger_adaptation() {
    let mut controller = QoeController::default();
    let mut first = report("subscriber-1", "camera/main/video");
    first.video.paint_fps = 8.0;
    let mut second = report("subscriber-1", "camera/main/video");
    second.video.paint_fps = 8.0;

    assert!(controller.observe_report(room("live_123"), first).is_none());
    let suggestion = controller
        .observe_report(room("live_123"), second)
        .expect("repeated congestion from one subscriber should trigger adaptation");

    assert_eq!(suggestion.target_state, "congested");
    assert_eq!(suggestion.reason, "paint_fps_low");
    assert_eq!(suggestion.sample_count, 1);
}

#[test]
fn one_bad_subscriber_does_not_override_a_healthy_peer() {
    let mut controller = QoeController::default();
    assert!(controller
        .observe_report(
            room("live_123"),
            report("subscriber-2", "camera/main/video")
        )
        .is_none());

    let mut first = report("subscriber-1", "camera/main/video");
    first.video.paint_fps = 8.0;
    let mut second = report("subscriber-1", "camera/main/video");
    second.video.paint_fps = 8.0;

    assert!(controller.observe_report(room("live_123"), first).is_none());
    assert!(controller
        .observe_report(room("live_123"), second)
        .is_none());
}

#[test]
fn healthy_report_resets_single_subscriber_pressure_streak() {
    let mut controller = QoeController::default();
    let mut severe = report("subscriber-1", "camera/main/video");
    severe.video.paint_latency_ms = Some(1_500);

    assert!(controller
        .observe_report(room("live_123"), severe)
        .is_none());
    assert!(controller
        .observe_report(
            room("live_123"),
            report("subscriber-1", "camera/main/video")
        )
        .is_none());

    let mut severe_again = report("subscriber-1", "camera/main/video");
    severe_again.video.paint_latency_ms = Some(1_500);
    assert!(controller
        .observe_report(room("live_123"), severe_again)
        .is_none());
}

#[test]
fn stage_latency_is_compatible_with_legacy_latency_and_can_trigger_adaptation() {
    let mut controller = QoeController::default();
    let mut first = report("subscriber-1", "camera/main/video");
    first.video.latency_ms = None;
    first.video.paint_latency_ms = Some(1_500);
    let mut second = report("subscriber-2", "camera/main/video");
    second.video.latency_ms = None;
    second.video.paint_latency_ms = Some(1_500);

    assert!(controller.observe_report(room("live_123"), first).is_none());
    let suggestion = controller
        .observe_report(room("live_123"), second)
        .expect("confirmed stage latency should trigger severe adaptation");

    assert_eq!(suggestion.target_state, "severe");
}

#[test]
fn audio_jitter_underflow_triggers_congested_adaptation() {
    let mut controller = QoeController::default();
    let mut first = report("subscriber-1", "camera/main/video");
    first.audio.audio_jitter_underflow_frames = Some(960);
    let mut second = report("subscriber-2", "camera/main/video");
    second.audio.audio_jitter_underflow_frames = Some(960);

    assert!(controller.observe_report(room("live_123"), first).is_none());
    let suggestion = controller
        .observe_report(room("live_123"), second)
        .expect("confirmed audio underflow should trigger adaptation");

    assert_eq!(suggestion.target_state, "congested");
}

#[test]
fn relay_queue_pressure_counts_as_congested() {
    let mut controller = QoeController::default();
    let mut first = report("subscriber-1", "camera/main/video");
    first.relay.relay_subscriber_queued_objects = Some(16);
    let mut second = report("subscriber-2", "camera/main/video");
    second.relay.relay_subscriber_queued_objects = Some(16);

    assert!(controller.observe_report(room("live_123"), first).is_none());
    let suggestion = controller
        .observe_report(room("live_123"), second)
        .expect("confirmed relay queue pressure should trigger congested adaptation");

    assert_eq!(suggestion.target_state, "congested");
    assert_eq!(suggestion.source, "subscriber_relay_queue");
    assert_eq!(suggestion.reason, "relay_queue_congested");
}

#[test]
fn severe_relay_queue_pressure_triggers_immediately() {
    let mut controller = QoeController::default();
    let mut report = report("subscriber-1", "camera/main/video");
    report.relay.relay_subscriber_slow_strikes = Some(8);

    let suggestion = controller
        .observe_report(room("live_123"), report)
        .expect("severe relay queue pressure should trigger immediately");

    assert_eq!(suggestion.target_state, "severe");
    assert_eq!(suggestion.source, "subscriber_relay_queue");
    assert_eq!(suggestion.reason, "relay_queue_severe");
}

#[test]
fn relay_namespace_maps_to_room_and_publisher() {
    let (room, publisher_id) =
        room_for_relay_namespace("tenant/demo/room/live_123/publisher/publisher-1")
            .expect("valid relay namespace");

    assert_eq!(room.tenant_id, "demo");
    assert_eq!(room.room_id, "live_123");
    assert_eq!(publisher_id, "publisher-1");
    assert!(room_for_relay_namespace("tenant/demo/invalid").is_none());
}

#[test]
fn relay_track_pressure_uses_queue_and_slow_viewer_thresholds() {
    let track = relay_track();
    let sample = RelayTrackPressureSample::default();
    let normal_subscriber = RelaySubscriberStatsSnapshot {
        namespace: track.namespace.clone(),
        track: track.track.clone(),
        queued_objects: 4,
        queued_bytes: 4096,
        slow_strikes: 0,
        ..Default::default()
    };
    assert_eq!(
        relay_track_pressure(&sample, &[&normal_subscriber]),
        QoePressure::Normal
    );

    let congested_subscriber = RelaySubscriberStatsSnapshot {
        queued_objects: 16,
        ..normal_subscriber.clone()
    };
    assert_eq!(
        relay_track_pressure(&sample, &[&congested_subscriber]),
        QoePressure::Congested
    );

    let severe_subscriber = RelaySubscriberStatsSnapshot {
        slow_strikes: 8,
        ..normal_subscriber
    };
    assert_eq!(
        relay_track_pressure(&sample, &[&severe_subscriber]),
        QoePressure::Severe
    );
}

#[test]
fn relay_datagram_failures_count_as_transport_pressure() {
    let sample = RelayTrackPressureSample {
        fanout_datagram_objects: 80,
        fanout_datagram_send_failures: 30,
        ..Default::default()
    };

    assert_eq!(relay_track_pressure(&sample, &[]), QoePressure::Severe);
}

#[test]
fn relay_transport_ratios_require_enough_samples() {
    let sample = RelayTrackPressureSample {
        fanout_datagram_send_failures: 4,
        ..Default::default()
    };

    assert_eq!(
        relay_transport_state(&sample, &[]),
        moqcast_core::MediaCongestionState::Normal
    );
    assert_eq!(relay_track_pressure(&sample, &[]), QoePressure::Normal);
}

#[test]
fn relay_stream_fallback_counts_as_transport_pressure() {
    let sample = RelayTrackPressureSample {
        ingested_datagram_objects: 80,
        fanout_datagram_objects: 40,
        fanout_stream_objects: 40,
        ..Default::default()
    };

    assert_eq!(relay_track_pressure(&sample, &[]), QoePressure::Congested);
}

#[test]
fn relay_stats_window_uses_deltas_and_handles_counter_resets() {
    let mut window = RelayStatsWindow::default();
    let mut snapshot = RelayStatsSnapshot {
        track_stats: vec![RelayTrackStatsSnapshot {
            slow_subscribers: 20,
            ingested_datagram_objects: 100,
            fanout_datagram_objects: 80,
            fanout_datagram_send_failures: 20,
            fanout_stream_objects: 10,
            ..relay_track()
        }],
        ..Default::default()
    };

    let baseline = window.observe(&snapshot);
    assert_eq!(
        baseline.track(
            &snapshot.track_stats[0].namespace,
            &snapshot.track_stats[0].track
        ),
        RelayTrackPressureSample::default()
    );

    let namespace = snapshot.track_stats[0].namespace.clone();
    let track_name = snapshot.track_stats[0].track.clone();
    snapshot.track_stats[0].slow_subscribers += 2;
    snapshot.track_stats[0].ingested_datagram_objects += 40;
    snapshot.track_stats[0].fanout_datagram_objects += 30;
    snapshot.track_stats[0].fanout_datagram_send_failures += 10;
    snapshot.track_stats[0].fanout_stream_objects += 5;
    let delta = window.observe(&snapshot).track(&namespace, &track_name);
    assert_eq!(delta.slow_subscribers, 2);
    assert_eq!(delta.ingested_datagram_objects, 40);
    assert_eq!(delta.fanout_datagram_objects, 30);
    assert_eq!(delta.fanout_datagram_send_failures, 10);
    assert_eq!(delta.fanout_stream_objects, 5);

    snapshot.track_stats[0].slow_subscribers = 1;
    snapshot.track_stats[0].ingested_datagram_objects = 5;
    snapshot.track_stats[0].fanout_datagram_objects = 4;
    snapshot.track_stats[0].fanout_datagram_send_failures = 1;
    snapshot.track_stats[0].fanout_stream_objects = 2;
    let reset = window.observe(&snapshot).track(&namespace, &track_name);
    assert_eq!(reset.slow_subscribers, 1);
    assert_eq!(reset.ingested_datagram_objects, 5);
    assert_eq!(reset.fanout_datagram_objects, 4);
    assert_eq!(reset.fanout_datagram_send_failures, 1);
    assert_eq!(reset.fanout_stream_objects, 2);

    snapshot.track_stats.clear();
    window.observe(&snapshot);
    snapshot.track_stats.push(RelayTrackStatsSnapshot {
        slow_subscribers: 50,
        ingested_datagram_objects: 50,
        fanout_datagram_objects: 50,
        fanout_datagram_send_failures: 50,
        fanout_stream_objects: 50,
        ..relay_track()
    });
    assert_eq!(
        window.observe(&snapshot).track(&namespace, &track_name),
        RelayTrackPressureSample::default()
    );
}

#[test]
fn relay_pressure_requires_two_consecutive_bad_windows() {
    for pressure in [QoePressure::Congested, QoePressure::Severe] {
        let mut controller = QoeController::default();
        assert!(controller
            .observe_relay_pressure(
                room("live_123"),
                "publisher-1".to_string(),
                "camera/main/video".to_string(),
                pressure,
            )
            .is_none());
        let suggestion = controller
            .observe_relay_pressure(
                room("live_123"),
                "publisher-1".to_string(),
                "camera/main/video".to_string(),
                pressure,
            )
            .expect("second consecutive Relay pressure window triggers");
        assert_eq!(
            suggestion.target_state,
            match pressure {
                QoePressure::Severe => "severe",
                QoePressure::Congested => "congested",
                QoePressure::Normal => unreachable!(),
            }
        );
    }
}

#[test]
fn healthy_relay_window_resets_consecutive_pressure() {
    let mut controller = QoeController::default();
    for pressure in [
        QoePressure::Congested,
        QoePressure::Normal,
        QoePressure::Congested,
    ] {
        assert!(controller
            .observe_relay_pressure(
                room("live_123"),
                "publisher-1".to_string(),
                "camera/main/video".to_string(),
                pressure,
            )
            .is_none());
    }
}

#[test]
fn adaptation_is_throttled_per_track() {
    let mut controller = QoeController::default();
    let mut first = report("subscriber-1", "camera/main/video");
    first.video.latency_ms = Some(1400);
    let mut second = report("subscriber-2", "camera/main/video");
    second.video.latency_ms = Some(1400);
    let mut third = report("subscriber-3", "camera/main/video");
    third.video.latency_ms = Some(1400);

    assert!(controller.observe_report(room("live_123"), first).is_none());
    assert!(controller
        .observe_report(room("live_123"), second)
        .is_some());
    assert!(controller.observe_report(room("live_123"), third).is_none());
}

#[test]
fn adaptation_throttle_is_isolated_per_publisher() {
    let mut controller = QoeController::default();
    let mut first = report("subscriber-1", "camera/main/video");
    first.video.latency_ms = Some(1400);
    let mut first_confirm = report("subscriber-2", "camera/main/video");
    first_confirm.video.latency_ms = Some(1400);
    let mut second = report("subscriber-3", "camera/main/video");
    second.context.publisher_id = Some("publisher-2".to_string());
    second.video.latency_ms = Some(1400);
    let mut second_confirm = report("subscriber-4", "camera/main/video");
    second_confirm.context.publisher_id = Some("publisher-2".to_string());
    second_confirm.video.latency_ms = Some(1400);

    assert!(controller.observe_report(room("live_123"), first).is_none());
    let first_suggestion = controller
        .observe_report(room("live_123"), first_confirm)
        .expect("first publisher should trigger");
    assert!(controller
        .observe_report(room("live_123"), second)
        .is_none());
    let second_suggestion = controller
        .observe_report(room("live_123"), second_confirm)
        .expect("second publisher should have an independent window");

    assert_eq!(first_suggestion.publisher_id, "publisher-1");
    assert_eq!(second_suggestion.publisher_id, "publisher-2");
}

#[test]
fn targeted_envelope_is_visible_only_to_target_publisher() {
    let envelope = SignalingEnvelope {
        room: room("live_123"),
        target_publisher_id: Some("publisher-1".to_string()),
        text: "{}".to_string(),
    };
    let target = ConnectionInfo {
        connection_id: Uuid::new_v4(),
        room: room("live_123"),
        role: SessionRole::Publisher,
        publisher_id: "publisher-1".to_string(),
        session_id: Uuid::new_v4(),
    };
    let other_publisher = ConnectionInfo {
        publisher_id: "publisher-2".to_string(),
        ..target.clone()
    };
    let subscriber = ConnectionInfo {
        role: SessionRole::Subscriber,
        publisher_id: "publisher-1".to_string(),
        ..target.clone()
    };

    assert!(envelope.is_visible_to(&target));
    assert!(!envelope.is_visible_to(&other_publisher));
    assert!(!envelope.is_visible_to(&subscriber));
}

#[tokio::test]
async fn room_event_hub_isolates_rooms_and_removes_idle_channels() {
    let hub = RoomEventHub::new(2);
    let first_room = room("room-a");
    let second_room = room("room-b");
    let mut first = hub.subscribe(&first_room);
    let mut second = hub.subscribe(&second_room);

    hub.send(SignalingEnvelope {
        room: first_room.clone(),
        target_publisher_id: None,
        text: "first-room-event".to_string(),
    })
    .expect("deliver event to first room");

    assert_eq!(
        first.recv().await.expect("receive first room event").text,
        "first-room-event"
    );
    assert!(matches!(
        second.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    ));

    drop(first);
    hub.remove_if_idle(&first_room);
    assert_eq!(hub.room_count(), 1);
    drop(second);
    hub.remove_if_idle(&second_room);
    assert_eq!(hub.room_count(), 0);
}

#[test]
fn room_registry_snapshots_are_isolated() {
    let mut registry = RoomRegistry::default();
    registry.publish_track(&room("live_123"), track("publisher-1", "camera/main/video"));

    assert_eq!(registry.snapshot(&room("live_123")).unwrap().len(), 1);
    assert!(registry.snapshot(&room("other_room")).is_none());
}

#[test]
fn removing_publisher_tracks_keeps_other_publishers() {
    let mut registry = RoomRegistry::default();
    registry.publish_track(&room("live_123"), track("publisher-1", "camera/main/video"));
    registry.publish_track(&room("live_123"), track("publisher-1", "screen/main/video"));
    registry.publish_track(&room("live_123"), track("publisher-2", "camera/main/video"));

    let removed = registry.remove_publisher_tracks(&room("live_123"), "publisher-1");
    let remaining = registry.snapshot(&room("live_123")).unwrap();

    assert_eq!(removed.len(), 2);
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].namespace.publisher_id, "publisher-2");
}

#[test]
fn session_registry_removes_session_once() {
    let session_id = Uuid::new_v4();
    let mut registry = SessionRegistry::default();
    registry.sessions.insert(
        session_id,
        session_record(session_id, SessionRole::Publisher, "publisher-1"),
    );

    assert!(registry.remove(&session_id).is_some());
    assert!(registry.remove(&session_id).is_none());
}

#[test]
fn superseded_connection_cannot_remove_session() {
    let session_id = Uuid::new_v4();
    let first_connection = Uuid::new_v4();
    let current_connection = Uuid::new_v4();
    let mut registry = SessionRegistry::default();
    registry.sessions.insert(
        session_id,
        session_record(session_id, SessionRole::Publisher, "publisher-1"),
    );

    registry
        .claim_connection(&session_id, first_connection)
        .expect("claim first connection");
    registry
        .claim_connection(&session_id, current_connection)
        .expect("replace active connection");

    assert!(registry
        .remove_if_connection(&session_id, first_connection)
        .is_none());
    assert_eq!(
        registry
            .get(&session_id)
            .and_then(|record| record.active_connection_id),
        Some(current_connection)
    );
    assert!(registry
        .remove_if_connection(&session_id, current_connection)
        .is_some());
}

#[test]
fn session_registry_drains_expired_sessions() {
    let session_id = Uuid::new_v4();
    let mut record = session_record(session_id, SessionRole::Publisher, "publisher-1");
    record.expires_at = Instant::now();
    let mut registry = SessionRegistry::default();
    registry.sessions.insert(session_id, record);

    assert!(registry.get(&session_id).is_none());
    let expired = registry.drain_expired(Instant::now());
    assert_eq!(expired.len(), 1);
    assert!(registry.sessions.is_empty());
}

#[test]
fn qoe_controller_prunes_inactive_track_windows() {
    let mut controller = QoeController::default();
    assert!(controller
        .observe_report(
            room("live_123"),
            report("subscriber-1", "camera/main/video"),
        )
        .is_none());
    assert_eq!(controller.tracks.len(), 1);

    controller.prune_stale(
        Instant::now() + QOE_SAMPLE_TTL + Duration::from_millis(1),
        QOE_SAMPLE_TTL,
    );
    assert!(controller.tracks.is_empty());
}

fn connection(role: &str, publisher_id: &str) -> ConnectionInfo {
    ConnectionInfo {
        connection_id: Uuid::new_v4(),
        room: room("live_123"),
        role: match role {
            "publisher" => SessionRole::Publisher,
            "subscriber" => SessionRole::Subscriber,
            _ => panic!("invalid test connection role"),
        },
        publisher_id: publisher_id.to_string(),
        session_id: Uuid::new_v4(),
    }
}

fn client_event_json(event: SignalingClientEvent) -> String {
    serde_json::to_string(&moqcast_core::protocol::ClientSignalingMessage::new(event))
        .expect("serialize client event")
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

#[test]
fn media_token_claims_must_match_the_server_side_session_identity() {
    let session_id = Uuid::new_v4();
    let record = session_record(session_id, SessionRole::Publisher, "publisher-1");
    let claims = MediaTokenClaims {
        session_id,
        role: SessionRole::Publisher,
        tenant_id: "demo".to_string(),
        room_id: "live_123".to_string(),
        publisher_id: "publisher-1".to_string(),
        exp: u64::MAX,
    };

    assert!(claims_match_session_record(&claims, &record));
    let mismatched_publisher = MediaTokenClaims {
        publisher_id: "publisher-2".to_string(),
        ..claims
    };
    assert!(!claims_match_session_record(&mismatched_publisher, &record));
}

#[test]
fn trusted_identity_headers_are_required_and_validated() {
    let headers = HeaderMap::new();
    assert_eq!(
        trusted_identity_header(&headers, "x-moqcast-tenant-id"),
        Err(StatusCode::UNAUTHORIZED)
    );

    let mut headers = HeaderMap::new();
    headers.insert("x-moqcast-tenant-id", HeaderValue::from_static("demo"));
    headers.insert("x-moqcast-room-id", HeaderValue::from_static("live_123"));
    headers.insert("x-moqcast-user-id", HeaderValue::from_static("user_456"));
    headers.insert(
        "x-moqcast-publisher-id",
        HeaderValue::from_static("publisher_789"),
    );
    assert_eq!(
        trusted_identity_header(&headers, "x-moqcast-user-id").unwrap(),
        "user_456"
    );
}

#[test]
fn trusted_identity_overrides_client_supplied_session_identity() {
    let mut request = CreateSessionRequest {
        schema_version: moqcast_core::PROTOCOL_SCHEMA_VERSION,
        role: SessionRole::Subscriber,
        tenant_id: "attacker-tenant".to_string(),
        room_id: moqcast_core::RoomId("attacker-room".to_string()),
        user_id: moqcast_core::UserId("attacker-user".to_string()),
        target_publisher_id: None,
        capabilities: moqcast_core::ClientCapabilities {
            transports: Vec::new(),
            moq_draft: String::new(),
            object_formats: Vec::new(),
            media_protocols: Vec::new(),
            video_codecs: Vec::new(),
            audio_codecs: Vec::new(),
            tracks: Vec::new(),
        },
    };
    apply_trusted_identity(
        &mut request,
        TrustedIdentity {
            tenant_id: "tenant-a".to_string(),
            room_id: "room-a".to_string(),
            user_id: "user-a".to_string(),
            publisher_id: "publisher-a".to_string(),
        },
    );

    assert_eq!(request.tenant_id, "tenant-a");
    assert_eq!(request.room_id.0, "room-a");
    assert_eq!(request.user_id.0, "user-a");
    assert_eq!(request.target_publisher_id.unwrap().0, "publisher-a");
}

#[test]
fn trusted_identity_forces_publishers_to_their_own_namespace() {
    let mut request = valid_session_request();
    request.target_publisher_id = Some(moqcast_core::UserId("other-publisher".to_string()));
    apply_trusted_identity(
        &mut request,
        TrustedIdentity {
            tenant_id: "tenant-a".to_string(),
            room_id: "room-a".to_string(),
            user_id: "user-a".to_string(),
            publisher_id: "ignored-for-publisher".to_string(),
        },
    );

    assert!(request.target_publisher_id.is_none());
}

fn valid_session_request() -> CreateSessionRequest {
    CreateSessionRequest {
        schema_version: moqcast_core::PROTOCOL_SCHEMA_VERSION,
        role: SessionRole::Publisher,
        tenant_id: "demo".to_string(),
        room_id: moqcast_core::RoomId("live_123".to_string()),
        user_id: moqcast_core::UserId("publisher-1".to_string()),
        target_publisher_id: None,
        capabilities: moqcast_core::ClientCapabilities {
            transports: vec!["webtransport".to_string()],
            moq_draft: MOQ_DRAFT_VERSION.to_string(),
            object_formats: vec![ENCODED_FRAME_OBJECT_FORMAT.to_string()],
            media_protocols: vec![moqcast_core::CURRENT_MEDIA_PROTOCOL],
            video_codecs: vec![moqcast_core::VideoCodecCapability {
                codec: "vp8".to_string(),
                width: 1280,
                height: 720,
                fps: 30,
                bitrate_bps: 1_000_000,
            }],
            audio_codecs: vec![moqcast_core::AudioCodecCapability {
                codec: "opus".to_string(),
                sample_rate: 48_000,
                channels: 2,
            }],
            tracks: Vec::new(),
        },
    }
}

fn integration_state() -> AppState {
    AppState {
        session_service: Arc::new(SessionService {
            media_endpoint: "https://relay.example.test/moq".to_string(),
            media_certificate_hash: None,
            media_cert_pem: None,
            token_secret: Some("integration-test-secret".to_string()),
            token_ttl_seconds: 3600,
            max_video_profile: VideoProfilePolicy::default(),
        }),
        sessions: Arc::new(Mutex::new(SessionRegistry::default())),
        events: Arc::new(RoomEventHub::new(16)),
        rooms: Arc::new(Mutex::new(RoomRegistry::default())),
        registry_persistence: None,
        qoe_controller: Arc::new(Mutex::new(QoeController::default())),
        session_creation_auth: None,
        admin: None,
        relay_stats: None,
        relay_pressure_enabled: false,
        shutdown: tokio::sync::watch::channel(false).0,
    }
}

fn integration_router(state: AppState) -> axum::Router {
    build_router(
        state,
        HeaderValue::from_static("http://localhost:5173"),
        HeaderValue::from_static("http://localhost:5174"),
    )
}

#[tokio::test]
async fn http_routes_create_and_delete_a_session() {
    let state = integration_state();
    let app = integration_router(state.clone());
    let create_response = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/session")
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&valid_session_request()).expect("serialize request"),
                ))
                .expect("build create-session request"),
        )
        .await
        .expect("create-session response");
    assert_eq!(create_response.status(), StatusCode::OK);
    let body = to_bytes(create_response.into_body(), usize::MAX)
        .await
        .expect("read create-session body");
    let session: CreateSessionResponse =
        serde_json::from_slice(&body).expect("deserialize create-session response");
    assert!(state
        .sessions
        .lock()
        .expect("session registry lock")
        .get(&session.session_id)
        .is_some());

    let delete_response = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri(format!("/v1/session/{}", session.session_id))
                .header(AUTHORIZATION, format!("Bearer {}", session.token))
                .body(Body::empty())
                .expect("build delete-session request"),
        )
        .await
        .expect("delete-session response");
    assert_eq!(delete_response.status(), StatusCode::OK);
    assert!(state
        .sessions
        .lock()
        .expect("session registry lock")
        .get(&session.session_id)
        .is_none());

    let metrics_response = app
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .expect("build metrics request"),
        )
        .await
        .expect("metrics response");
    let metrics = to_bytes(metrics_response.into_body(), usize::MAX)
        .await
        .expect("read metrics body");
    assert!(String::from_utf8_lossy(&metrics).contains("moqcast_signaling_active_sessions 0"));
}

#[tokio::test]
async fn websocket_route_publishes_and_cleans_up_a_track() {
    let state = integration_state();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind test signaling server");
    let address = listener.local_addr().expect("test server address");
    let server = tokio::spawn({
        let app = integration_router(state.clone());
        async move { axum::serve(listener, app).await }
    });

    let session = reqwest::Client::new()
        .post(format!("http://{address}/v1/session"))
        .json(&valid_session_request())
        .send()
        .await
        .expect("create session over HTTP")
        .error_for_status()
        .expect("successful create-session status")
        .json::<CreateSessionResponse>()
        .await
        .expect("deserialize create-session response");
    let websocket_url = format!(
        "ws://{address}/v1/ws?session_id={}&token={}",
        session.session_id, session.token
    );
    let (mut socket, response) = tokio_tungstenite::connect_async(websocket_url)
        .await
        .expect("connect signaling websocket");
    assert_eq!(response.status(), StatusCode::SWITCHING_PROTOCOLS);

    let snapshot = tokio::time::timeout(Duration::from_secs(1), socket.next())
        .await
        .expect("room snapshot arrives")
        .expect("websocket remains open")
        .expect("valid websocket message");
    let TungsteniteMessage::Text(snapshot) = snapshot else {
        panic!("expected initial room snapshot");
    };
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&snapshot).expect("parse room snapshot")["type"],
        "room.snapshot"
    );

    let published_track = track("publisher-1", "camera/main/video");
    let published = ClientSignalingMessage::new(ClientSignalingEvent::TrackPublished(TrackEvent {
        track: published_track.clone(),
    }));
    socket
        .send(TungsteniteMessage::Text(
            serde_json::to_string(&published).expect("serialize track event"),
        ))
        .await
        .expect("send track event");

    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let published = state
                .rooms
                .lock()
                .expect("room registry lock")
                .snapshot(&room("live_123"))
                .is_some_and(|tracks| tracks.contains(&published_track));
            if published {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("published track enters room registry");

    socket.close(None).await.expect("close websocket");
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let session_removed = state
                .sessions
                .lock()
                .expect("session registry lock")
                .get(&session.session_id)
                .is_none();
            let tracks_removed = state
                .rooms
                .lock()
                .expect("room registry lock")
                .snapshot(&room("live_123"))
                .is_none_or(|tracks| tracks.is_empty());
            if session_removed && tracks_removed {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("websocket disconnect cleans up session and tracks");

    server.abort();
    let _ = server.await;
}

#[test]
fn session_request_validation_accepts_supported_client_capabilities() {
    assert_eq!(validate_session_request(&valid_session_request()), Ok(()));
}

#[test]
fn session_request_validation_rejects_invalid_identity_and_capabilities() {
    let mut request = valid_session_request();
    request.tenant_id = "bad\nidentity".to_string();
    assert_eq!(
        validate_session_request(&request),
        Err(StatusCode::BAD_REQUEST)
    );

    for invalid in ["bad/identity", "bad;identity", "bad=identity", "身份"] {
        let mut request = valid_session_request();
        request.room_id = moqcast_core::RoomId(invalid.to_string());
        assert_eq!(
            validate_session_request(&request),
            Err(StatusCode::BAD_REQUEST)
        );
    }

    let mut request = valid_session_request();
    request.capabilities.video_codecs[0].width = MAX_VIDEO_WIDTH + 1;
    assert_eq!(
        validate_session_request(&request),
        Err(StatusCode::BAD_REQUEST)
    );

    let mut request = valid_session_request();
    request.capabilities.transports = vec!["webrtc".to_string()];
    assert_eq!(
        validate_session_request(&request),
        Err(StatusCode::BAD_REQUEST)
    );
}

#[test]
fn session_request_accepts_the_only_supported_media_protocol() {
    let mut request = valid_session_request();
    request.capabilities.media_protocols = vec![moqcast_core::MediaProtocolVersion::Moqt];
    assert_eq!(validate_session_request(&request), Ok(()));

    // Omission remains the documented backwards-compatible behavior.
    request.capabilities.media_protocols.clear();
    assert_eq!(validate_session_request(&request), Ok(()));
}

#[test]
fn metrics_expose_current_control_plane_counts() {
    let events = Arc::new(RoomEventHub::new(1));
    let mut sessions = SessionRegistry::default();
    let session_id = Uuid::new_v4();
    sessions.sessions.insert(
        session_id,
        session_record(session_id, SessionRole::Publisher, "publisher-1"),
    );
    let mut rooms = RoomRegistry::default();
    rooms.publish_track(&room("live_123"), track("publisher-1", "camera/main/video"));
    let state = AppState {
        session_service: Arc::new(SessionService {
            media_endpoint: "https://relay.example.test/moq".to_string(),
            media_certificate_hash: None,
            media_cert_pem: None,
            token_secret: None,
            token_ttl_seconds: 3600,
            max_video_profile: VideoProfilePolicy::default(),
        }),
        sessions: Arc::new(Mutex::new(sessions)),
        events,
        rooms: Arc::new(Mutex::new(rooms)),
        registry_persistence: None,
        qoe_controller: Arc::new(Mutex::new(QoeController::default())),
        session_creation_auth: None,
        admin: None,
        relay_stats: None,
        relay_pressure_enabled: false,
        shutdown: tokio::sync::watch::channel(false).0,
    };

    let output = tokio::runtime::Runtime::new()
        .expect("test runtime")
        .block_on(metrics(State(state)));
    assert!(output.contains("moqcast_signaling_active_sessions 1"));
    assert!(output.contains("moqcast_signaling_rooms 1"));
    assert!(output.contains("moqcast_signaling_tracks 1"));
}

#[test]
fn readyz_accepts_an_initialized_control_plane() {
    let events = Arc::new(RoomEventHub::new(1));
    let state = AppState {
        session_service: Arc::new(SessionService {
            media_endpoint: "https://relay.example.test/moq".to_string(),
            media_certificate_hash: None,
            media_cert_pem: None,
            token_secret: None,
            token_ttl_seconds: 3600,
            max_video_profile: VideoProfilePolicy::default(),
        }),
        sessions: Arc::new(Mutex::new(SessionRegistry::default())),
        events,
        rooms: Arc::new(Mutex::new(RoomRegistry::default())),
        registry_persistence: None,
        qoe_controller: Arc::new(Mutex::new(QoeController::default())),
        session_creation_auth: None,
        admin: None,
        relay_stats: None,
        relay_pressure_enabled: false,
        shutdown: tokio::sync::watch::channel(false).0,
    };

    tokio::runtime::Runtime::new()
        .expect("test runtime")
        .block_on(async {
            assert_eq!(readyz(State(state.clone())).await, Ok("ok"));
            state.shutdown.send_replace(true);
            assert_eq!(
                readyz(State(state)).await,
                Err(StatusCode::SERVICE_UNAVAILABLE)
            );
        });
}

#[tokio::test]
async fn state_janitor_stops_on_shutdown() {
    let state = AppState {
        session_service: Arc::new(SessionService {
            media_endpoint: "https://relay.example.test/moq".to_string(),
            media_certificate_hash: None,
            media_cert_pem: None,
            token_secret: None,
            token_ttl_seconds: 3600,
            max_video_profile: VideoProfilePolicy::default(),
        }),
        sessions: Arc::new(Mutex::new(SessionRegistry::default())),
        events: Arc::new(RoomEventHub::new(1)),
        rooms: Arc::new(Mutex::new(RoomRegistry::default())),
        registry_persistence: None,
        qoe_controller: Arc::new(Mutex::new(QoeController::default())),
        session_creation_auth: None,
        admin: None,
        relay_stats: None,
        relay_pressure_enabled: false,
        shutdown: tokio::sync::watch::channel(false).0,
    };
    let task = tokio::spawn(run_state_janitor(state.clone()));
    tokio::task::yield_now().await;
    state.shutdown.send_replace(true);

    tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .expect("janitor stops promptly")
        .expect("janitor task completes");
}

#[test]
fn admin_overview_joins_catalog_with_relay_viewers() {
    let mut rooms = RoomRegistry::default();
    rooms.publish_track(&room("live_123"), track("publisher-1", "camera/main/video"));
    let relay = RelayStatsSnapshot {
        schema_version: moqcast_core::PROTOCOL_SCHEMA_VERSION,
        publisher_connections: 0,
        subscriber_connections: 0,
        replay_objects: 0,
        replay_bytes: 0,
        dropped_subscribers: 0,
        queued_fanout_objects: 0,
        subscriber_queue_dropped_delta: 0,
        subscriber_queue_dropped_non_delta: 0,
        active_publishers: 1,
        active_subscribers: 2,
        ingested_objects: 100,
        ingested_bytes: 1_000,
        fanout_objects: 200,
        fanout_bytes: 2_000,
        slow_subscribers: 1,
        slow_subscriber_disconnects: 0,
        ingested_datagram_objects: 0,
        ingested_datagram_bytes: 0,
        fanout_datagram_objects: 0,
        fanout_datagram_send_failures: 0,
        fanout_stream_objects: 0,
        replay_groups: Vec::new(),
        track_stats: vec![RelayTrackStatsSnapshot {
            namespace: "tenant/demo/room/live_123/publisher/publisher-1".to_string(),
            track: "camera/main/video".to_string(),
            ingested_objects: 100,
            ingested_bytes: 1_000,
            fanout_objects: 200,
            fanout_bytes: 2_000,
            slow_subscribers: 1,
            ingested_datagram_objects: 0,
            ingested_datagram_bytes: 0,
            fanout_datagram_objects: 0,
            fanout_datagram_send_failures: 0,
            fanout_stream_objects: 0,
            queued_fanout_objects: 0,
            subscriber_queue_dropped_delta: 0,
            subscriber_queue_dropped_non_delta: 0,
        }],
        subscriber_stats: vec![
            RelaySubscriberStatsSnapshot {
                namespace: "tenant/demo/room/live_123/publisher/publisher-1".to_string(),
                track: "camera/main/video".to_string(),
                queued_objects: 3,
                queued_bytes: 300,
                slow_strikes: 1,
                ..Default::default()
            },
            RelaySubscriberStatsSnapshot {
                namespace: "tenant/demo/room/live_123/publisher/publisher-1".to_string(),
                track: "*".to_string(),
                queued_objects: 2,
                queued_bytes: 200,
                slow_strikes: 0,
                ..Default::default()
            },
        ],
    };

    let pressure = relay_pressure_after_zero_baseline(&relay);
    let overview = build_admin_overview(&rooms, Some(&relay), Some(&pressure));
    let stream = &overview.rooms[0].streams[0];
    assert!(overview.relay_available);
    assert_eq!(overview.active_subscribers, 2);
    assert_eq!(stream.viewers, 2);
    assert_eq!(stream.queued_objects, 5);
    assert_eq!(stream.queued_bytes, 500);
    assert_eq!(stream.slow_viewers, 1);
    assert_eq!(stream.fanout_objects, 200);
    assert_eq!(stream.transport_state, "congested");
}

#[test]
fn admin_overview_counts_transport_states() {
    let mut rooms = RoomRegistry::default();
    rooms.publish_track(&room("live_123"), track("publisher-1", "camera/main/video"));
    rooms.publish_track(&room("live_123"), track("publisher-2", "screen/main/video"));
    let relay = RelayStatsSnapshot {
        schema_version: moqcast_core::PROTOCOL_SCHEMA_VERSION,
        publisher_connections: 0,
        subscriber_connections: 0,
        replay_objects: 0,
        replay_bytes: 0,
        dropped_subscribers: 0,
        queued_fanout_objects: 0,
        subscriber_queue_dropped_delta: 0,
        subscriber_queue_dropped_non_delta: 0,
        active_publishers: 2,
        active_subscribers: 0,
        ingested_objects: 0,
        ingested_bytes: 0,
        fanout_objects: 0,
        fanout_bytes: 0,
        slow_subscribers: 0,
        slow_subscriber_disconnects: 0,
        ingested_datagram_objects: 0,
        ingested_datagram_bytes: 0,
        fanout_datagram_objects: 0,
        fanout_datagram_send_failures: 0,
        fanout_stream_objects: 0,
        replay_groups: Vec::new(),
        track_stats: vec![
            RelayTrackStatsSnapshot {
                namespace: "tenant/demo/room/live_123/publisher/publisher-1".to_string(),
                track: "camera/main/video".to_string(),
                ingested_objects: 0,
                ingested_bytes: 0,
                fanout_objects: 0,
                fanout_bytes: 0,
                slow_subscribers: 0,
                ingested_datagram_objects: 30,
                ingested_datagram_bytes: 30,
                fanout_datagram_objects: 30,
                fanout_datagram_send_failures: 0,
                fanout_stream_objects: 0,
                queued_fanout_objects: 0,
                subscriber_queue_dropped_delta: 0,
                subscriber_queue_dropped_non_delta: 0,
            },
            RelayTrackStatsSnapshot {
                namespace: "tenant/demo/room/live_123/publisher/publisher-2".to_string(),
                track: "screen/main/video".to_string(),
                ingested_objects: 0,
                ingested_bytes: 0,
                fanout_objects: 0,
                fanout_bytes: 0,
                slow_subscribers: 0,
                ingested_datagram_objects: 0,
                ingested_datagram_bytes: 0,
                fanout_datagram_objects: 0,
                fanout_datagram_send_failures: 4,
                fanout_stream_objects: 0,
                queued_fanout_objects: 0,
                subscriber_queue_dropped_delta: 0,
                subscriber_queue_dropped_non_delta: 0,
            },
        ],
        subscriber_stats: Vec::new(),
    };

    let pressure = relay_pressure_after_zero_baseline(&relay);
    let overview = build_admin_overview(&rooms, Some(&relay), Some(&pressure));
    assert_eq!(overview.transport_normal, 1);
    assert_eq!(overview.transport_guarded, 1);
    assert_eq!(overview.transport_congested, 0);
    assert_eq!(overview.transport_severe, 0);
}

#[test]
fn admin_overview_uses_live_subscriber_queue_pressure() {
    let mut rooms = RoomRegistry::default();
    rooms.publish_track(&room("live_123"), track("publisher-1", "camera/main/video"));
    let relay = RelayStatsSnapshot {
        schema_version: moqcast_core::PROTOCOL_SCHEMA_VERSION,
        track_stats: vec![relay_track()],
        subscriber_stats: vec![RelaySubscriberStatsSnapshot {
            namespace: "tenant/demo/room/live_123/publisher/publisher-1".to_string(),
            track: "camera/main/video".to_string(),
            queued_objects: 48,
            ..Default::default()
        }],
        ..Default::default()
    };

    let pressure = relay_pressure_after_zero_baseline(&relay);
    let overview = build_admin_overview(&rooms, Some(&relay), Some(&pressure));
    let stream = &overview.rooms[0].streams[0];
    assert_eq!(stream.transport_state, "severe");
    assert_eq!(overview.transport_severe, 1);
}

#[test]
fn admin_overview_does_not_treat_baseline_counters_as_current_pressure() {
    let mut rooms = RoomRegistry::default();
    rooms.publish_track(&room("live_123"), track("publisher-1", "camera/main/video"));
    let relay = RelayStatsSnapshot {
        schema_version: moqcast_core::PROTOCOL_SCHEMA_VERSION,
        track_stats: vec![RelayTrackStatsSnapshot {
            slow_subscribers: 100,
            ingested_datagram_objects: 1_000,
            fanout_datagram_objects: 100,
            fanout_datagram_send_failures: 900,
            fanout_stream_objects: 900,
            ..relay_track()
        }],
        ..Default::default()
    };
    let pressure = RelayStatsWindow::default().observe(&relay);

    let overview = build_admin_overview(&rooms, Some(&relay), Some(&pressure));
    assert_eq!(overview.rooms[0].streams[0].transport_state, "normal");
    assert_eq!(overview.transport_normal, 1);
}

fn registry_store_path(test_name: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "moqcast-signaling-{test_name}-{}.json",
        Uuid::new_v4()
    ))
}

#[test]
fn registry_snapshot_round_trip_preserves_room_catalog() {
    let mut registry = RoomRegistry::default();
    registry.publish_track(&room("live_123"), track("publisher-1", "camera/main/video"));
    registry.publish_track(
        &room("other_room"),
        track("publisher-2", "screen/main/video"),
    );

    let encoded = serde_json::to_string(&RegistrySnapshot::from_registry(&registry))
        .expect("snapshot serializes");
    let restored = serde_json::from_str::<RegistrySnapshot>(&encoded)
        .expect("snapshot deserializes")
        .into_registry()
        .expect("snapshot version is supported");

    assert_eq!(restored.snapshot(&room("live_123")).unwrap().len(), 1);
    assert_eq!(restored.snapshot(&room("other_room")).unwrap().len(), 1);
}

#[test]
fn missing_registry_snapshot_starts_empty() {
    let path = registry_store_path("missing");
    let registry = RegistryStore::load(&path);

    assert!(registry.rooms.is_empty());
}

#[test]
fn corrupt_registry_snapshot_starts_empty() {
    let path = registry_store_path("corrupt");
    fs::write(&path, b"not json").expect("write corrupt fixture");

    let registry = RegistryStore::load(&path);
    assert!(registry.rooms.is_empty());

    fs::remove_file(path).expect("remove corrupt fixture");
}

#[test]
fn registry_store_atomically_replaces_previous_snapshot() {
    let path = registry_store_path("atomic-replace");
    let store = RegistryStore {
        path: path.clone(),
        write_lock: Mutex::new(()),
    };
    let mut first = RoomRegistry::default();
    first.publish_track(&room("live_123"), track("publisher-1", "camera/main/video"));
    store.persist(&first).expect("persist first registry");

    let mut second = RoomRegistry::default();
    second.publish_track(&room("live_123"), track("publisher-2", "screen/main/video"));
    store
        .persist(&second)
        .expect("persist replacement registry");

    let restored = RegistryStore::load(&path);
    let tracks = restored.snapshot(&room("live_123")).expect("room restored");
    assert_eq!(tracks.len(), 1);
    assert_eq!(tracks[0].namespace.publisher_id, "publisher-2");
    assert!(!path.with_extension("json.tmp").exists());

    fs::remove_file(path).expect("remove snapshot fixture");
}

#[tokio::test]
async fn registry_persistence_writes_latest_pending_snapshot() {
    let path = registry_store_path("async-latest");
    let persistence = RegistryPersistence::start(Arc::new(RegistryStore {
        path: path.clone(),
        write_lock: Mutex::new(()),
    }));
    let mut first = RoomRegistry::default();
    first.publish_track(&room("live_123"), track("publisher-1", "camera/main/video"));
    let mut latest = RoomRegistry::default();
    latest.publish_track(&room("live_123"), track("publisher-2", "screen/main/video"));

    persistence.enqueue(first);
    persistence
        .shutdown_and_flush(latest)
        .await
        .expect("flush latest registry snapshot");

    let tracks = RegistryStore::load(&path)
        .snapshot(&room("live_123"))
        .expect("latest registry snapshot is persisted");
    assert_eq!(tracks.len(), 1);
    assert_eq!(tracks[0].namespace.publisher_id, "publisher-2");

    fs::remove_file(path).expect("remove snapshot fixture");
}

#[test]
fn unpublishing_publisher_tracks_is_reflected_in_persisted_snapshot() {
    let path = registry_store_path("publisher-cleanup");
    let store = RegistryStore {
        path: path.clone(),
        write_lock: Mutex::new(()),
    };
    let mut registry = RoomRegistry::default();
    registry.publish_track(&room("live_123"), track("publisher-1", "camera/main/video"));
    registry.publish_track(&room("live_123"), track("publisher-2", "screen/main/video"));
    store
        .persist(&registry)
        .expect("persist populated registry");

    registry.remove_publisher_tracks(&room("live_123"), "publisher-1");
    store.persist(&registry).expect("persist publisher cleanup");

    let tracks = RegistryStore::load(&path)
        .snapshot(&room("live_123"))
        .expect("room still exists");
    assert_eq!(tracks.len(), 1);
    assert_eq!(tracks[0].namespace.publisher_id, "publisher-2");

    fs::remove_file(path).expect("remove snapshot fixture");
}
