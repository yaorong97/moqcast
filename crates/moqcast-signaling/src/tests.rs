use crate::{
    adaptation::qoe_controller::{QoeController, QoePressure},
    admin::admin_api::AdminConfig,
    build_router,
    catalog::catalog_service::CatalogService,
    catalog::room_registry::{RoomKey, RoomRegistry},
    relay_stats::{
        RelayPressureSnapshot, RelayStatsSnapshot, RelayStatsWindow, RelayTrackStatsSnapshot,
    },
    session::session_registry::{SessionRecord, SessionRegistry},
    session::session_service::{SessionService, VideoProfilePolicy},
    signaling::event_hub::RoomEventHub,
    signaling::ws_protocol::{
        AuthenticatedConnection, SignalingClientEvent, SubscriberQoeReport, TrackCatalogEntry,
    },
    state::AppState,
};
use axum::{
    body::{to_bytes, Body},
    http::{
        header::{AUTHORIZATION, CONTENT_TYPE},
        HeaderValue, Method, Request, StatusCode,
    },
};
use futures_util::SinkExt;
use moqcast_core::protocol::{
    AudioQoe, ClientSignalingEvent, ClientSignalingMessage, ProtocolNamespace as NamespaceValue,
    RelayPressure, ReportContext, TrackEvent, VideoQoe,
};
use moqcast_core::{
    CreateSessionRequest, CreateSessionResponse, SessionRole, MOQ_DRAFT_VERSION,
    OPAQUE_OBJECT_FORMAT,
};
use std::{
    sync::{Arc, Mutex, RwLock},
    time::{Duration, Instant},
};
use tokio_tungstenite::tungstenite::Message as TungsteniteMessage;
use tower::ServiceExt;
use uuid::Uuid;

mod qoe_and_relay_pressure;
mod routes;

pub(crate) fn publisher_telemetry_event() -> SignalingClientEvent {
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

pub(crate) fn room(room_id: &str) -> RoomKey {
    RoomKey {
        tenant_id: "demo".to_string(),
        room_id: room_id.to_string(),
    }
}

pub(crate) fn report(session_id: &str, track: &str) -> SubscriberQoeReport {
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
            video_gap_skips: None,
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

pub(crate) fn track(publisher_id: &str, track: &str) -> TrackCatalogEntry {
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

pub(crate) fn session_record(
    session_id: Uuid,
    role: SessionRole,
    publisher_id: &str,
) -> SessionRecord {
    SessionRecord {
        session_id,
        room: room("live_123"),
        role,
        publisher_id: publisher_id.to_string(),
        user_id: "test-user".into(),
        signaling_ticket: Some("test-ticket".to_string()),
        active_connection_id: None,
        expires_at: Instant::now() + Duration::from_secs(3_600),
        last_seen_at: std::sync::Mutex::new(Instant::now()),
    }
}

pub(crate) fn relay_track() -> RelayTrackStatsSnapshot {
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

pub(crate) fn relay_pressure_after_zero_baseline(
    relay: &RelayStatsSnapshot,
) -> RelayPressureSnapshot {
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

pub(crate) fn connection(role: &str, publisher_id: &str) -> AuthenticatedConnection {
    AuthenticatedConnection {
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

pub(crate) fn client_event_json(event: SignalingClientEvent) -> String {
    serde_json::to_string(&moqcast_core::protocol::ClientSignalingMessage::new(event))
        .expect("serialize client event")
}

pub(crate) fn valid_session_request() -> CreateSessionRequest {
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
            object_formats: vec![OPAQUE_OBJECT_FORMAT.to_string()],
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
    let events = Arc::new(RoomEventHub::new(16));
    AppState {
        session_service: Arc::new(SessionService {
            media_endpoint: "https://relay.example.test/moq".to_string(),
            media_certificate_hash: None,
            token_secret: Some("integration-test-secret".to_string()),
            token_ttl_seconds: 3600,
            max_video_profile: VideoProfilePolicy::default(),
        }),
        sessions: Arc::new(RwLock::new(SessionRegistry::default())),
        events: Arc::clone(&events),
        catalog: Arc::new(CatalogService::new(
            RoomRegistry::default(),
            Arc::clone(&events),
            None,
        )),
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

fn integration_state_with_admin(admin_secret: &str) -> AppState {
    let mut state = integration_state();
    state.admin = Some(AdminConfig {
        secret: admin_secret.to_string(),
    });
    state
}

/// Read the next business (Text) frame from a raw signaling
/// socket, replying to Ping frames with Pong so the test
/// continues to exercise the server's application-level
/// heartbeat. Returns `None` on Close. The server's heartbeat
/// arm may race the first business frame; tests must not assume
/// the very first wire frame is a Text.
pub(crate) async fn next_business_text<S>(
    socket: &mut tokio_tungstenite::WebSocketStream<S>,
) -> Option<String>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    use futures_util::StreamExt;
    loop {
        let frame = socket.next().await?.ok()?;
        match frame {
            TungsteniteMessage::Text(text) => return Some(text.to_string()),
            TungsteniteMessage::Ping(payload) => {
                use futures_util::SinkExt;
                if socket
                    .send(TungsteniteMessage::Pong(payload))
                    .await
                    .is_err()
                {
                    return None;
                }
            }
            TungsteniteMessage::Close(_) => return None,
            // Pong / Binary: ignore and keep reading.
            _ => continue,
        }
    }
}
