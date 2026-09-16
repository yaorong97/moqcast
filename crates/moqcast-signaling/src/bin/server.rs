use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        Query, State,
    },
    http::{HeaderMap, HeaderValue, Method, StatusCode},
    response::IntoResponse,
    routing::{delete, get, post},
    Json, Router,
};
use moqcast_core::SessionRole;
use moqcast_signaling::{SessionService, VideoProfilePolicy};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{net::TcpListener, sync::broadcast};
use tower_http::{cors::CorsLayer, trace::TraceLayer};
use tracing::{info, warn};
use uuid::Uuid;

#[path = "server/admin_api.rs"]
mod admin_api;
#[path = "server/auth.rs"]
mod auth;
#[path = "server/config.rs"]
mod config;
#[path = "server/qoe_controller.rs"]
mod qoe_controller;
#[path = "server/relay_stats_client.rs"]
mod relay_stats_client;
#[path = "server/room_registry.rs"]
mod room_registry;
#[path = "server/session_api.rs"]
mod session_api;
#[path = "server/session_registry.rs"]
mod session_registry;
#[path = "server/state.rs"]
mod state;
#[path = "server/ws_events.rs"]
mod ws_events;

use admin_api::{
    admin_overview, AdminConfig, AdminOverview, AdminRoomOverview, AdminStreamOverview,
};
use auth::{
    apply_trusted_identity, authorized_session, bearer_token, claims_match_session_record,
    trusted_identity_for_session_creation, verified_session_claims, SessionCreationAuth,
};
use config::{init_logging, Args};
use qoe_controller::{
    PressureSignal, QoeController, QoePressure, QoeSample, QoeSuggestion, QoeTrackKey,
    TrackQoeWindow,
};
use relay_stats_client::{
    ratio, relay_track_pressure, room_for_relay_namespace, RelayPressureConfig, RelayStatsSnapshot,
    RelayTrackStatsSnapshot, RELAY_DATAGRAM_FAILURE_CONGESTED_RATIO,
    RELAY_DATAGRAM_FAILURE_SEVERE_RATIO, RELAY_STREAM_FALLBACK_CONGESTED_RATIO,
    RELAY_STREAM_FALLBACK_MIN_DATAGRAM_INGEST,
};
use room_registry::{persist_room_registry, RegistryStore, RoomKey, RoomRegistry};
use session_api::{create_session, delete_session, load_media_certificate_hash};
use session_registry::{SessionRecord, SessionRegistry};
use state::AppState;
use ws_events::{
    AdaptationRequest, ClientSignalingMessage, ConnectionInfo, PublisherTelemetryReport,
    RoomSnapshot, ServerSignalingEvent, ServerSignalingMessage, SessionClosed,
    SignalingClientEvent, SignalingEnvelope, SubscriberQoeReport, TrackCatalogEntry, TrackEvent,
    WsQuery,
};

#[cfg(test)]
use auth::{trusted_identity_header, TrustedIdentity};
#[cfg(test)]
use moqcast_core::protocol::{
    AudioQoe, ProtocolNamespace as NamespaceValue, RelayPressure, ReportContext, VideoQoe,
};
#[cfg(test)]
use moqcast_core::{
    CreateSessionRequest, MediaTokenClaims, ENCODED_FRAME_OBJECT_FORMAT, MOQ_DRAFT_VERSION,
};
#[cfg(test)]
use relay_stats_client::RelaySubscriberStatsSnapshot;
#[cfg(test)]
use room_registry::RegistrySnapshot;
#[cfg(test)]
use session_api::{validate_session_request, MAX_VIDEO_WIDTH};
#[cfg(test)]
use std::{fs, path::PathBuf};

const QOE_SAMPLE_TTL: Duration = Duration::from_secs(8);
const QOE_ADAPTATION_MIN_INTERVAL: Duration = Duration::from_secs(6);

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    init_logging("signaling", "moqcast_signaling=info,tower_http=info")?;

    let args = Args::parse();
    let media_certificate_hash =
        load_media_certificate_hash(args.media_certificate_hash.as_deref(), &args.media_cert_pem)
            .await?;
    let registry_store = args.registry_path.map(|path| {
        let registry = RegistryStore::load(&path);
        (
            Arc::new(RegistryStore {
                path,
                write_lock: Mutex::new(()),
            }),
            registry,
        )
    });
    let (registry_store, rooms) = registry_store
        .map(|(store, rooms)| (Some(store), rooms))
        .unwrap_or_else(|| (None, RoomRegistry::default()));
    let admin = args
        .admin_secret
        .filter(|secret| !secret.trim().is_empty())
        .map(|secret| -> anyhow::Result<AdminConfig> {
            let client = reqwest::Client::builder()
                .timeout(Duration::from_secs(2))
                .build()?;
            Ok(AdminConfig {
                secret,
                relay_stats_url: args.relay_stats_url,
                client,
            })
        })
        .transpose()?;
    let relay_pressure = args
        .relay_pressure_url
        .filter(|url| !url.trim().is_empty())
        .map(|url| -> anyhow::Result<RelayPressureConfig> {
            let client = reqwest::Client::builder()
                .timeout(Duration::from_secs(2))
                .build()?;
            Ok(RelayPressureConfig { url, client })
        })
        .transpose()?;
    let state = AppState {
        session_service: Arc::new(SessionService {
            media_endpoint: args.media_endpoint,
            media_certificate_hash,
            media_cert_pem: Some(args.media_cert_pem),
            token_secret: args.media_token_secret,
            token_ttl_seconds: args.media_token_ttl_seconds,
            max_video_profile: VideoProfilePolicy {
                max_width: args.max_video_width,
                max_height: args.max_video_height,
                max_fps: args.max_video_fps,
                max_bitrate_bps: args.max_video_bitrate_bps,
            },
        }),
        sessions: Arc::new(Mutex::new(SessionRegistry::default())),
        events: broadcast::channel(256).0,
        rooms: Arc::new(Mutex::new(rooms)),
        registry_store,
        qoe_controller: Arc::new(Mutex::new(QoeController::default())),
        session_creation_auth: args
            .session_creation_secret
            .filter(|secret| !secret.trim().is_empty())
            .map(|secret| SessionCreationAuth { secret }),
        admin,
        relay_pressure,
    };

    if state.relay_pressure.is_some() {
        tokio::spawn(poll_relay_pressure(state.clone()));
    }

    let web_origin = args.web_origin.parse::<HeaderValue>()?;
    let admin_origin = args.admin_origin.parse::<HeaderValue>()?;
    let cors = CorsLayer::new()
        .allow_origin([web_origin, admin_origin])
        .allow_methods([Method::DELETE, Method::GET, Method::POST])
        .allow_headers(tower_http::cors::Any);

    let admin_routes = Router::new().route("/v1/admin/overview", get(admin_overview));

    let app = Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics))
        .route("/v1/session", post(create_session))
        .route("/v1/session/:session_id", delete(delete_session))
        .route("/v1/ws", get(ws_handler))
        .merge(admin_routes)
        .layer(TraceLayer::new_for_http())
        .layer(cors)
        .with_state(state);

    let listener = TcpListener::bind(args.addr).await?;
    info!("MoqCast signaling server listening on http://{}", args.addr);
    axum::serve(listener, app).await?;
    Ok(())
}

async fn healthz() -> &'static str {
    "ok"
}

async fn readyz(State(state): State<AppState>) -> Result<&'static str, StatusCode> {
    if state.sessions.lock().is_err()
        || state.rooms.lock().is_err()
        || state.qoe_controller.lock().is_err()
    {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    Ok("ok")
}

async fn handle_admin_overview(
    state: AppState,
    headers: HeaderMap,
) -> Result<Json<AdminOverview>, StatusCode> {
    let admin = state.admin.as_ref().ok_or(StatusCode::NOT_FOUND)?;
    if bearer_token(&headers) != Some(admin.secret.as_str()) {
        return Err(StatusCode::UNAUTHORIZED);
    }
    let relay = match admin.client.get(&admin.relay_stats_url).send().await {
        Ok(response) if response.status().is_success() => response.json().await.ok(),
        Ok(response) => {
            warn!(status = %response.status(), "relay stats request failed");
            None
        }
        Err(error) => {
            warn!(%error, "relay stats request unavailable");
            None
        }
    };
    let rooms = state
        .rooms
        .lock()
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    Ok(Json(build_admin_overview(&rooms, relay.as_ref())))
}

async fn poll_relay_pressure(state: AppState) {
    let Some(relay_pressure) = state.relay_pressure.clone() else {
        return;
    };
    let mut interval = tokio::time::interval(Duration::from_secs(2));
    loop {
        interval.tick().await;
        let relay: RelayStatsSnapshot =
            match relay_pressure.client.get(&relay_pressure.url).send().await {
                Ok(response) if response.status().is_success() => match response.json().await {
                    Ok(snapshot) => snapshot,
                    Err(error) => {
                        warn!(%error, "relay pressure snapshot decode failed");
                        continue;
                    }
                },
                Ok(response) => {
                    warn!(status = %response.status(), "relay pressure snapshot request failed");
                    continue;
                }
                Err(error) => {
                    warn!(%error, "relay pressure snapshot request unavailable");
                    continue;
                }
            };
        let room_registry = match state.rooms.lock() {
            Ok(registry) => registry.clone(),
            Err(_) => {
                warn!("room registry lock poisoned; skipping relay pressure poll");
                continue;
            }
        };
        let mut suggestions = Vec::new();
        if let Ok(mut controller) = state.qoe_controller.lock() {
            for track in &relay.track_stats {
                let Some((room, publisher_id)) = room_for_relay_namespace(&track.namespace) else {
                    continue;
                };
                if room_registry
                    .rooms
                    .get(&room)
                    .and_then(|state| {
                        state.tracks.values().find(|entry| {
                            entry.namespace.publisher_id == publisher_id
                                && entry.track == track.track
                        })
                    })
                    .is_none()
                {
                    continue;
                }
                let subscribers = relay
                    .subscriber_stats
                    .iter()
                    .filter(|subscriber| {
                        subscriber.namespace == track.namespace
                            && (subscriber.track == track.track || subscriber.track == "*")
                    })
                    .collect::<Vec<_>>();
                let pressure = relay_track_pressure(track, &subscribers);
                if pressure == QoePressure::Normal {
                    continue;
                }
                if let Some(suggestion) = controller.observe_relay_pressure(
                    room.clone(),
                    publisher_id.clone(),
                    track.track.clone(),
                    pressure,
                ) {
                    suggestions.push(suggestion);
                }
            }
        }
        for suggestion in suggestions {
            let _ = state.events.send(SignalingEnvelope {
                room: suggestion.room.clone(),
                target_publisher_id: Some(suggestion.publisher_id.clone()),
                text: adaptation_json(AdaptationRequest {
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
                }),
            });
        }
    }
}

fn build_admin_overview(rooms: &RoomRegistry, relay: Option<&RelayStatsSnapshot>) -> AdminOverview {
    let mut room_entries = rooms
        .rooms
        .iter()
        .map(|(room, state)| {
            let mut streams = state
                .tracks
                .values()
                .map(|track| admin_stream_overview(track, relay))
                .collect::<Vec<_>>();
            streams.sort_by(|left, right| {
                (&left.publisher_id, &left.track).cmp(&(&right.publisher_id, &right.track))
            });
            AdminRoomOverview {
                tenant_id: room.tenant_id.clone(),
                room_id: room.room_id.clone(),
                streams,
            }
        })
        .collect::<Vec<_>>();
    room_entries.sort_by(|left, right| {
        (&left.tenant_id, &left.room_id).cmp(&(&right.tenant_id, &right.room_id))
    });
    let relay_available = relay.is_some();
    let relay = relay.cloned().unwrap_or_else(|| RelayStatsSnapshot {
        schema_version: moqcast_core::PROTOCOL_SCHEMA_VERSION,
        publisher_connections: 0,
        subscriber_connections: 0,
        active_publishers: 0,
        active_subscribers: 0,
        ingested_objects: 0,
        ingested_bytes: 0,
        fanout_objects: 0,
        fanout_bytes: 0,
        slow_subscribers: 0,
        slow_subscriber_disconnects: 0,
        replay_objects: 0,
        replay_bytes: 0,
        dropped_subscribers: 0,
        queued_fanout_objects: 0,
        subscriber_queue_dropped_delta: 0,
        subscriber_queue_dropped_non_delta: 0,
        ingested_datagram_objects: 0,
        ingested_datagram_bytes: 0,
        fanout_datagram_objects: 0,
        fanout_datagram_send_failures: 0,
        fanout_stream_objects: 0,
        replay_groups: Vec::new(),
        track_stats: Vec::new(),
        subscriber_stats: Vec::new(),
    });
    let mut transport_normal = 0_usize;
    let mut transport_guarded = 0_usize;
    let mut transport_congested = 0_usize;
    let mut transport_severe = 0_usize;
    for room in &room_entries {
        for stream in &room.streams {
            match stream.transport_state {
                "guarded" => transport_guarded += 1,
                "congested" => transport_congested += 1,
                "severe" => transport_severe += 1,
                _ => transport_normal += 1,
            }
        }
    }
    AdminOverview {
        relay_available,
        active_publishers: relay.active_publishers,
        active_subscribers: relay.active_subscribers,
        ingested_objects: relay.ingested_objects,
        ingested_bytes: relay.ingested_bytes,
        fanout_objects: relay.fanout_objects,
        fanout_bytes: relay.fanout_bytes,
        slow_subscribers: relay.slow_subscribers,
        slow_subscriber_disconnects: relay.slow_subscriber_disconnects,
        transport_normal,
        transport_guarded,
        transport_congested,
        transport_severe,
        rooms: room_entries,
    }
}

fn admin_stream_overview(
    track: &TrackCatalogEntry,
    relay: Option<&RelayStatsSnapshot>,
) -> AdminStreamOverview {
    let namespace = format!(
        "tenant/{}/room/{}/publisher/{}",
        track.namespace.tenant_id, track.namespace.room_id, track.namespace.publisher_id
    );
    let subscribers = relay
        .map(|relay| {
            relay
                .subscriber_stats
                .iter()
                .filter(|subscriber| {
                    subscriber.namespace == namespace
                        && (subscriber.track == track.track || subscriber.track == "*")
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let relay_track = relay.and_then(|relay| {
        relay
            .track_stats
            .iter()
            .find(|candidate| candidate.track == track.track && candidate.namespace == namespace)
    });
    let transport_state = relay_track.map_or("normal", |stats| relay_transport_state(stats));
    AdminStreamOverview {
        publisher_id: track.namespace.publisher_id.clone(),
        track: track.track.clone(),
        kind: track.kind.clone(),
        codec: track.codec.clone(),
        viewers: subscribers.len(),
        queued_objects: subscribers
            .iter()
            .map(|subscriber| subscriber.queued_objects)
            .map(|value| value as usize)
            .sum(),
        queued_bytes: subscribers
            .iter()
            .map(|subscriber| subscriber.queued_bytes)
            .map(|value| value as usize)
            .sum(),
        slow_viewers: subscribers
            .iter()
            .filter(|subscriber| subscriber.slow_strikes > 0)
            .count(),
        ingested_objects: relay_track.map_or(0, |stats| stats.ingested_objects),
        ingested_bytes: relay_track.map_or(0, |stats| stats.ingested_bytes),
        fanout_objects: relay_track.map_or(0, |stats| stats.fanout_objects),
        fanout_bytes: relay_track.map_or(0, |stats| stats.fanout_bytes),
        slow_subscribers: relay_track.map_or(0, |stats| stats.slow_subscribers),
        ingested_datagram_objects: relay_track.map_or(0, |stats| stats.ingested_datagram_objects),
        ingested_datagram_bytes: relay_track.map_or(0, |stats| stats.ingested_datagram_bytes),
        fanout_datagram_objects: relay_track.map_or(0, |stats| stats.fanout_datagram_objects),
        fanout_datagram_send_failures: relay_track
            .map_or(0, |stats| stats.fanout_datagram_send_failures),
        fanout_stream_objects: relay_track.map_or(0, |stats| stats.fanout_stream_objects),
        transport_state,
    }
}

fn relay_transport_state(track: &RelayTrackStatsSnapshot) -> &'static str {
    let datagram_attempts = track.fanout_datagram_objects + track.fanout_datagram_send_failures;
    let datagram_failure_ratio = ratio(
        track.fanout_datagram_send_failures,
        datagram_attempts.max(1),
    );
    let fanout_delivery = track.fanout_datagram_objects + track.fanout_stream_objects;
    let stream_fallback_ratio = ratio(track.fanout_stream_objects, fanout_delivery.max(1));
    if track.slow_subscribers >= 8 || datagram_failure_ratio >= RELAY_DATAGRAM_FAILURE_SEVERE_RATIO
    {
        return "severe";
    }
    if track.slow_subscribers > 0
        || datagram_failure_ratio >= RELAY_DATAGRAM_FAILURE_CONGESTED_RATIO
        || stream_fallback_ratio >= RELAY_STREAM_FALLBACK_CONGESTED_RATIO
    {
        return "congested";
    }
    if datagram_attempts >= RELAY_STREAM_FALLBACK_MIN_DATAGRAM_INGEST {
        return "guarded";
    }
    "normal"
}

async fn metrics(State(state): State<AppState>) -> String {
    let active_sessions = state
        .sessions
        .lock()
        .map(|sessions| sessions.sessions.len())
        .unwrap_or_default();
    let (rooms, tracks) = state
        .rooms
        .lock()
        .map(|rooms| {
            (
                rooms.rooms.len(),
                rooms
                    .rooms
                    .values()
                    .map(|room| room.tracks.len())
                    .sum::<usize>(),
            )
        })
        .unwrap_or_default();
    let qoe_track_windows = state
        .qoe_controller
        .lock()
        .map(|controller| controller.tracks.len())
        .unwrap_or_default();
    format!(
        "# HELP moqcast_signaling_active_sessions Active in-memory signaling sessions.\n\
         # TYPE moqcast_signaling_active_sessions gauge\n\
         moqcast_signaling_active_sessions {active_sessions}\n\
         # HELP moqcast_signaling_rooms Active room catalog entries.\n\
         # TYPE moqcast_signaling_rooms gauge\n\
         moqcast_signaling_rooms {rooms}\n\
         # HELP moqcast_signaling_tracks Published track catalog entries.\n\
         # TYPE moqcast_signaling_tracks gauge\n\
         moqcast_signaling_tracks {tracks}\n\
         # HELP moqcast_signaling_qoe_track_windows Active QoE aggregation windows.\n\
         # TYPE moqcast_signaling_qoe_track_windows gauge\n\
         moqcast_signaling_qoe_track_windows {qoe_track_windows}\n"
    )
}

async fn ws_handler(
    State(state): State<AppState>,
    Query(query): Query<WsQuery>,
    ws: WebSocketUpgrade,
) -> Result<impl IntoResponse, StatusCode> {
    let session_id = query
        .session_id
        .as_deref()
        .and_then(|session_id| Uuid::parse_str(session_id).ok())
        .ok_or(StatusCode::UNAUTHORIZED)?;
    let token = query.token.as_deref().ok_or(StatusCode::UNAUTHORIZED)?;
    let session_record =
        authorized_session(&state, session_id, token).ok_or(StatusCode::UNAUTHORIZED)?;
    let connection = ConnectionInfo {
        room: session_record.room.clone(),
        role: Some(role_name(session_record.role).to_string()),
        publisher_id: Some(session_record.publisher_id.clone()),
        session_id: Some(session_record.session_id.to_string()),
    };
    info!(
        tenant_id = %connection.room.tenant_id,
        room_id = %connection.room.room_id,
        role = connection.role.as_deref().unwrap_or("unknown"),
        publisher_id = connection.publisher_id.as_deref().unwrap_or("unknown"),
        session_id = connection.session_id.as_deref().unwrap_or("unknown"),
        "signaling websocket upgrade"
    );
    Ok(ws.on_upgrade(|socket| handle_socket(socket, state, connection)))
}

async fn handle_socket(mut socket: WebSocket, state: AppState, connection: ConnectionInfo) {
    let events = state.events.clone();
    let mut receiver = events.subscribe();
    let snapshot = room_snapshot_for(&state.rooms, &connection.room);
    if socket
        .send(Message::Text(snapshot.to_string()))
        .await
        .is_err()
    {
        return;
    }

    loop {
        tokio::select! {
            message = socket.recv() => {
                match message {
                    Some(Ok(Message::Text(text))) => {
                        info!(%text, "received signaling ws message");
                        let adaptation = adaptation_request_for(
                            &text,
                            &connection,
                            &state.rooms,
                            &state.qoe_controller,
                        );
                        if let Some(report) = subscriber_qoe_for_event(
                            &text,
                            &connection,
                            &state.rooms,
                        ) {
                            info!(
                                event = "subscriber.qoe.report",
                                session_id = report.context.session_id.as_deref().unwrap_or(""),
                                publisher_id = report.context.publisher_id.as_deref().unwrap_or(""),
                                track = %report.context.track,
                                first_frame_ms = report.video.first_frame_ms.unwrap_or_default(),
                                receive_kbps = report.video.receive_kbps,
                                decode_fps = report.video.decode_fps,
                                paint_fps = report.video.paint_fps,
                                latency_ms = report.video.latency_ms.unwrap_or_default(),
                                receive_latency_ms = report.video.receive_latency_ms.unwrap_or_default(),
                                decode_latency_ms = report.video.decode_latency_ms.unwrap_or_default(),
                                paint_latency_ms = report.video.paint_latency_ms.unwrap_or_default(),
                                audio_playout_queue_ms = report.audio.audio_playout_queue_ms.unwrap_or_default(),
                                audio_playout_latency_ms = report.audio.audio_playout_latency_ms.unwrap_or_default(),
                                av_sync_skew_ms = report.audio.av_sync_skew_ms.unwrap_or_default(),
                                av_sync_corrections = report.audio.av_sync_corrections.unwrap_or_default(),
                                audio_jitter_underflow_frames = report.audio.audio_jitter_underflow_frames.unwrap_or_default(),
                                audio_jitter_dropped_frames = report.audio.audio_jitter_dropped_frames.unwrap_or_default(),
                                video_decode_gap_count = report.video.video_decode_gap_count.unwrap_or_default(),
                                video_decode_max_gap_ms = report.video.video_decode_max_gap_ms.unwrap_or_default(),
                                decode_errors = report.video.decode_errors,
                                waiting_for_keyframe = report.video.waiting_for_keyframe,
                                relay_track_dropped_delta = report.relay.relay_track_dropped_delta.unwrap_or_default(),
                                relay_track_slow_subscribers = report.relay.relay_track_slow_subscribers.unwrap_or_default(),
                                relay_subscriber_queued_objects = report.relay.relay_subscriber_queued_objects.unwrap_or_default(),
                                relay_subscriber_queued_bytes = report.relay.relay_subscriber_queued_bytes.unwrap_or_default(),
                                relay_subscriber_slow_strikes = report.relay.relay_subscriber_slow_strikes.unwrap_or_default(),
                                "subscriber qoe received"
                            );
                        }
                        if let Some(telemetry) = publisher_telemetry_for_event(
                            &text,
                            &connection,
                            &state.rooms,
                        ) {
                            info!(
                                event = "publisher.telemetry.report",
                                session_id = telemetry.identity.session_id.as_deref().unwrap_or(""),
                                publisher_id = telemetry.identity.publisher_id.as_deref().unwrap_or(""),
                                track = %telemetry.identity.track,
                                mode = %telemetry.identity.video_delta_transport_mode,
                                state = %telemetry.congestion.congestion_state,
                                congestion_state_since_ms = telemetry.congestion.congestion_state_since_ms.unwrap_or_default(),
                                congestion_transition_count = telemetry.congestion.congestion_transition_count.unwrap_or_default(),
                                congestion_candidate_state = telemetry.congestion.congestion_candidate_state.as_deref().unwrap_or(""),
                                congestion_candidate_age_ms = telemetry.congestion.congestion_candidate_age_ms.unwrap_or_default(),
                                last_congestion_transition_from = telemetry.congestion.last_congestion_transition_from.as_deref().unwrap_or(""),
                                last_congestion_transition_to = telemetry.congestion.last_congestion_transition_to.as_deref().unwrap_or(""),
                                last_congestion_transition_dwell_ms = telemetry.congestion.last_congestion_transition_dwell_ms.unwrap_or_default(),
                                profile = %telemetry.profile.video_profile,
                                profile_age_ms = telemetry.profile.profile_age_ms.unwrap_or_default(),
                                profile_transition_count = telemetry.profile.profile_transition_count.unwrap_or_default(),
                                last_profile_transition_from = telemetry.profile.last_profile_transition_from.as_deref().unwrap_or(""),
                                last_profile_transition_to = telemetry.profile.last_profile_transition_to.as_deref().unwrap_or(""),
                                last_profile_transition_reason = telemetry.profile.last_profile_transition_reason.as_deref().unwrap_or(""),
                                last_profile_transition_dwell_ms = telemetry.profile.last_profile_transition_dwell_ms.unwrap_or_default(),
                                healthy_recovery_score = telemetry.profile.healthy_recovery_score.unwrap_or_default(),
                                healthy_recovery_age_ms = telemetry.profile.healthy_recovery_age_ms.unwrap_or_default(),
                                profile_window_dropped_objects = telemetry.profile.profile_window_dropped_objects.unwrap_or_default(),
                                profile_window_playback_gaps = telemetry.profile.profile_window_playback_gaps.unwrap_or_default(),
                                profile_window_remote_adaptations = telemetry.profile.profile_window_remote_adaptations.unwrap_or_default(),
                                send_kbps = telemetry.send.send_kbps,
                                pending_objects = telemetry.send.pending_objects,
                                pending_bytes = telemetry.send.pending_bytes,
                                max_pending_objects = telemetry.send.max_pending_objects,
                                last_write_ms = telemetry.send.last_write_ms.unwrap_or_default(),
                                write_p50_ms = telemetry.send.write_p50_ms,
                                write_p95_ms = telemetry.send.write_p95_ms,
                                max_write_ms = telemetry.send.max_write_ms,
                                last_object_age_ms = telemetry.send.last_object_age_ms.unwrap_or_default(),
                                max_object_age_ms = telemetry.send.max_object_age_ms,
                                dropped_objects = telemetry.send.dropped_objects,
                                dropped_video_delta_objects = telemetry.send.dropped_video_delta_objects,
                                drop_reason_writer_missing = telemetry.send.drop_reason_writer_missing,
                                drop_reason_pending_limit = telemetry.send.drop_reason_pending_limit,
                                drop_reason_object_age = telemetry.send.drop_reason_object_age,
                                drop_reason_writer_slow = telemetry.send.drop_reason_writer_slow,
                                drop_reason_severe_congestion = telemetry.send.drop_reason_severe_congestion,
                                drop_reason_dependency = telemetry.send.drop_reason_dependency,
                                datagram_preferred_objects = telemetry.send.datagram_preferred_objects,
                                datagram_fallback_objects = telemetry.send.datagram_fallback_objects,
                                datagram_fallback_ratio = telemetry.send.datagram_fallback_ratio.unwrap_or_default(),
                                stream_sent_objects = telemetry.send.stream_sent_objects,
                                qoe_reports_sent = telemetry.qoe.qoe_reports_sent,
                                qoe_reports_received = telemetry.qoe.qoe_reports_received,
                                qoe_adaptation_requests_received = telemetry.qoe.qoe_adaptation_requests_received,
                                first_frame_ms = telemetry.transport.first_frame_ms.unwrap_or_default(),
                                browser_rtt_ms = telemetry.transport.browser_rtt_ms.unwrap_or_default(),
                                browser_downlink_mbps = telemetry.transport.browser_downlink_mbps.unwrap_or_default(),
                                media_transport_rtt_ms = telemetry.transport.media_transport_rtt_ms.unwrap_or_default(),
                                media_transport_smoothed_rtt_ms = telemetry.transport.media_transport_smoothed_rtt_ms.unwrap_or_default(),
                                media_transport_min_rtt_ms = telemetry.transport.media_transport_min_rtt_ms.unwrap_or_default(),
                                media_transport_estimated_send_rate_kbps = telemetry.transport.media_transport_estimated_send_rate_kbps.unwrap_or_default(),
                                media_transport_datagrams_sent = telemetry.transport.media_transport_datagrams_sent.unwrap_or_default(),
                                media_transport_datagrams_received = telemetry.transport.media_transport_datagrams_received.unwrap_or_default(),
                                media_transport_bytes_sent = telemetry.transport.media_transport_bytes_sent.unwrap_or_default(),
                                media_transport_bytes_received = telemetry.transport.media_transport_bytes_received.unwrap_or_default(),
                                media_transport_packets_lost = telemetry.transport.media_transport_packets_lost.unwrap_or_default(),
                                media_transport_packets_sent_delta = telemetry.transport.media_transport_packets_sent_delta.unwrap_or_default(),
                                media_transport_packets_lost_delta = telemetry.transport.media_transport_packets_lost_delta.unwrap_or_default(),
                                media_transport_loss_per_mille = telemetry.transport.media_transport_loss_per_mille.unwrap_or_default(),
                                media_transport_pto_count_delta = telemetry.transport.media_transport_pto_count_delta.unwrap_or_default(),
                                relay_track_dropped_delta = telemetry.relay.relay_track_dropped_delta.unwrap_or_default(),
                                relay_track_slow_subscribers = telemetry.relay.relay_track_slow_subscribers.unwrap_or_default(),
                                relay_subscriber_queued_objects = telemetry.relay.relay_subscriber_queued_objects.unwrap_or_default(),
                                relay_subscriber_queued_bytes = telemetry.relay.relay_subscriber_queued_bytes.unwrap_or_default(),
                                relay_subscriber_slow_strikes = telemetry.relay.relay_subscriber_slow_strikes.unwrap_or_default(),
                                remote_congestion_state = telemetry.relay.remote_congestion_state.as_deref().unwrap_or(""),
                                remote_congestion_source = telemetry.relay.remote_congestion_source.as_deref().unwrap_or(""),
                                remote_congestion_reason = telemetry.relay.remote_congestion_reason.as_deref().unwrap_or(""),
                                "publisher telemetry received"
                            );
                        }
                        if observe_room_event(&text, &connection, &state.rooms) {
                            persist_room_registry(&state);
                            let _ = events.send(SignalingEnvelope {
                                room: connection.room.clone(),
                                target_publisher_id: None,
                                text,
                            });
                        } else if let Some(target_publisher_id) =
                            target_publisher_for_event(&text, &connection, &state.rooms)
                        {
                            let _ = events.send(SignalingEnvelope {
                                room: connection.room.clone(),
                                target_publisher_id: Some(target_publisher_id),
                                text,
                            });
                        }
                        if let Some(adaptation) = adaptation {
                            let _ = events.send(SignalingEnvelope {
                                room: connection.room.clone(),
                                target_publisher_id: Some(adaptation.publisher_id.clone()),
                                text: adaptation_json(adaptation),
                            });
                        }
                    }
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Ok(Message::Ping(payload))) => {
                        if socket.send(Message::Pong(payload)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(_)) => {}
                    Some(Err(error)) => {
                        warn!(%error, "websocket error");
                        break;
                    }
                }
            }
            event = receiver.recv() => {
                match event {
                    Ok(event) => {
                        if event.room != connection.room {
                            continue;
                        }
                        if !event.is_visible_to(&connection) {
                            continue;
                        }
                        if socket.send(Message::Text(event.text)).await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(skipped)) => {
                        warn!(skipped, "signaling websocket receiver lagged");
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    }

    finalize_socket(&state, &connection);
}

fn role_name(role: SessionRole) -> &'static str {
    match role {
        SessionRole::Publisher => "publisher",
        SessionRole::Subscriber => "subscriber",
    }
}

fn room_snapshot_for(rooms: &Mutex<RoomRegistry>, room: &RoomKey) -> String {
    let tracks = rooms
        .lock()
        .ok()
        .and_then(|registry| registry.snapshot(room))
        .unwrap_or_default();
    server_event_json(ServerSignalingEvent::RoomSnapshot(RoomSnapshot { tracks }))
}

fn finalize_socket(state: &AppState, connection: &ConnectionInfo) {
    let removed_session = remove_session_by_connection(state, connection);
    if connection.role.as_deref() != Some("publisher") {
        return;
    }
    let Some(publisher_id) = connection.publisher_id.as_deref() else {
        return;
    };
    let removed_tracks = state
        .rooms
        .lock()
        .ok()
        .map(|mut registry| registry.remove_publisher_tracks(&connection.room, publisher_id))
        .unwrap_or_default();

    if !removed_tracks.is_empty() {
        persist_room_registry(state);
    }

    for track in removed_tracks {
        let text = server_event_json(ServerSignalingEvent::TrackUnpublished(TrackEvent { track }));
        let _ = state.events.send(SignalingEnvelope {
            room: connection.room.clone(),
            target_publisher_id: None,
            text,
        });
    }

    if let Some(session_id) = removed_session
        .as_ref()
        .map(|record| record.session_id.to_string())
    {
        let text = server_event_json(ServerSignalingEvent::SessionClosed(SessionClosed {
            session_id,
            role: SessionRole::Publisher,
        }));
        let _ = state.events.send(SignalingEnvelope {
            room: connection.room.clone(),
            target_publisher_id: None,
            text,
        });
    }
}

fn remove_session_by_connection(
    state: &AppState,
    connection: &ConnectionInfo,
) -> Option<SessionRecord> {
    let Some(session_id) = connection
        .session_id
        .as_deref()
        .and_then(|session_id| Uuid::parse_str(session_id).ok())
    else {
        return None;
    };
    state
        .sessions
        .lock()
        .ok()
        .and_then(|mut sessions| sessions.remove(&session_id))
}

fn finalize_session_record(state: &AppState, record: &SessionRecord) {
    let connection = ConnectionInfo {
        room: record.room.clone(),
        role: Some(role_name(record.role).to_string()),
        publisher_id: Some(record.publisher_id.clone()),
        session_id: Some(record.session_id.to_string()),
    };
    finalize_socket(state, &connection);
}

fn observe_room_event(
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

fn target_publisher_for_event(
    text: &str,
    connection: &ConnectionInfo,
    rooms: &Mutex<RoomRegistry>,
) -> Option<String> {
    let Some(event) = parse_client_event(text) else {
        return None;
    };
    match event {
        SignalingClientEvent::VideoKeyframeRequest(ws_events::VideoKeyframeRequest {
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

fn adaptation_request_for(
    text: &str,
    connection: &ConnectionInfo,
    rooms: &Mutex<RoomRegistry>,
    qoe_controller: &Mutex<QoeController>,
) -> Option<AdaptationRequest> {
    let Some(event) = parse_client_event(text) else {
        return None;
    };
    if connection.role.as_deref() != Some("subscriber") {
        return None;
    }
    let SignalingClientEvent::SubscriberQoeReport(mut report) = event else {
        return None;
    };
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

fn subscriber_qoe_for_event(
    text: &str,
    connection: &ConnectionInfo,
    rooms: &Mutex<RoomRegistry>,
) -> Option<SubscriberQoeReport> {
    let Some(event) = parse_client_event(text) else {
        return None;
    };
    if connection.role.as_deref() != Some("subscriber") {
        return None;
    }
    let SignalingClientEvent::SubscriberQoeReport(mut report) = event else {
        return None;
    };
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

fn publisher_telemetry_for_event(
    text: &str,
    connection: &ConnectionInfo,
    rooms: &Mutex<RoomRegistry>,
) -> Option<PublisherTelemetryReport> {
    let Some(event) = parse_client_event(text) else {
        return None;
    };
    if connection.role.as_deref() != Some("publisher") {
        return None;
    }
    let SignalingClientEvent::PublisherTelemetryReport(mut telemetry) = event else {
        return None;
    };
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
    fn is_visible_to(&self, connection: &ConnectionInfo) -> bool {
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

fn server_event_json(event: ServerSignalingEvent) -> String {
    serde_json::to_string(&ServerSignalingMessage::new(event))
        .expect("server signaling event must serialize")
}

fn adaptation_json(adaptation: AdaptationRequest) -> String {
    server_event_json(ServerSignalingEvent::PublisherAdaptationRequest(adaptation))
}

fn congestion_state(value: &str) -> moqcast_core::MediaCongestionState {
    match value {
        "severe" => moqcast_core::MediaCongestionState::Severe,
        "congested" => moqcast_core::MediaCongestionState::Congested,
        "guarded" => moqcast_core::MediaCongestionState::Guarded,
        _ => moqcast_core::MediaCongestionState::Normal,
    }
}

fn observe_qoe_report(
    controller: &mut QoeController,
    room: RoomKey,
    report: SubscriberQoeReport,
) -> Option<QoeSuggestion> {
    let now = Instant::now();
    let signal = qoe_pressure_signal(&report);
    let track = report.context.track.clone();
    let publisher_id = report
        .context
        .publisher_id
        .clone()
        .unwrap_or_else(|| "unknown".to_string());
    let track_key = QoeTrackKey {
        room: room.clone(),
        publisher_id: publisher_id.clone(),
        track: track.clone(),
    };
    let subscriber = report
        .context
        .session_id
        .unwrap_or_else(|| format!("anonymous:{}", report.context.track));
    let window = controller.tracks.entry(track_key).or_default();
    let previous = window
        .samples
        .get(&subscriber)
        .filter(|sample| now.duration_since(sample.reported_at) <= QOE_SAMPLE_TTL);
    let consecutive_bad_reports = if signal.pressure >= QoePressure::Congested {
        previous
            .filter(|sample| sample.pressure >= QoePressure::Congested)
            .map_or(1, |sample| sample.consecutive_bad_reports.saturating_add(1))
    } else {
        0
    };
    let consecutive_severe_reports = if signal.pressure == QoePressure::Severe {
        previous
            .filter(|sample| sample.pressure == QoePressure::Severe)
            .map_or(1, |sample| {
                sample.consecutive_severe_reports.saturating_add(1)
            })
    } else {
        0
    };
    window.samples.insert(
        subscriber,
        QoeSample {
            reported_at: now,
            pressure: signal.pressure,
            source: signal.source,
            reason: signal.reason,
            score: signal.score,
            consecutive_bad_reports,
            consecutive_severe_reports,
        },
    );
    window
        .samples
        .retain(|_, sample| now.duration_since(sample.reported_at) <= QOE_SAMPLE_TTL);

    if window
        .last_adaptation_at
        .is_some_and(|last| now.duration_since(last) < QOE_ADAPTATION_MIN_INTERVAL)
    {
        return None;
    }

    let sample_count = window.samples.len();
    if sample_count == 0 {
        return None;
    }
    let subscriber_sample_count = window
        .samples
        .keys()
        .filter(|session_id| !session_id.starts_with("relay:"))
        .count();
    let is_single_subscriber = subscriber_sample_count == 1;
    let severe_sample_count = window
        .samples
        .values()
        .filter(|sample| sample.pressure == QoePressure::Severe)
        .count();
    let bad_sample_count = window
        .samples
        .values()
        .filter(|sample| sample.pressure >= QoePressure::Congested)
        .count();
    let max_score = window
        .samples
        .values()
        .map(|sample| sample.score)
        .max()
        .unwrap_or_default();
    let avg_score = average_qoe_score(&window.samples);
    let bad_threshold = sample_count.div_ceil(2).max(2);

    let dominant_signal =
        dominant_signal(&window.samples, QoePressure::Congested).unwrap_or(PressureSignal {
            pressure: QoePressure::Congested,
            source: "subscriber_qoe",
            reason: "subscriber_qoe_aggregate",
            score: 45,
        });
    let (target_state, source, reason) = if (is_single_subscriber
        && consecutive_severe_reports >= 2)
        || should_trigger_severe(window, sample_count, severe_sample_count)
    {
        ("severe", dominant_signal.source, dominant_signal.reason)
    } else if (is_single_subscriber && consecutive_bad_reports >= 2)
        || bad_sample_count >= bad_threshold
    {
        ("congested", dominant_signal.source, dominant_signal.reason)
    } else {
        return None;
    };

    window.last_adaptation_at = Some(now);
    Some(QoeSuggestion {
        room,
        publisher_id,
        track,
        target_state,
        source,
        reason,
        sample_count,
        bad_sample_count,
        severe_sample_count,
        max_score,
        avg_score,
    })
}

fn observe_relay_pressure(
    controller: &mut QoeController,
    room: RoomKey,
    publisher_id: String,
    track: String,
    pressure: QoePressure,
) -> Option<QoeSuggestion> {
    let now = Instant::now();
    let track_key = QoeTrackKey {
        room: room.clone(),
        publisher_id: publisher_id.clone(),
        track: track.clone(),
    };
    let window = controller.tracks.entry(track_key).or_default();
    window.samples.insert(
        format!("relay:{track}"),
        QoeSample {
            reported_at: now,
            pressure,
            source: "relay_pressure",
            reason: relay_pressure_reason(pressure),
            score: relay_pressure_score(pressure),
            consecutive_bad_reports: 0,
            consecutive_severe_reports: 0,
        },
    );
    window
        .samples
        .retain(|_, sample| now.duration_since(sample.reported_at) <= QOE_SAMPLE_TTL);

    if window
        .last_adaptation_at
        .is_some_and(|last| now.duration_since(last) < QOE_ADAPTATION_MIN_INTERVAL)
    {
        return None;
    }

    let sample_count = window.samples.len();
    if sample_count == 0 {
        return None;
    }
    let severe_sample_count = window
        .samples
        .values()
        .filter(|sample| sample.pressure == QoePressure::Severe)
        .count();
    let bad_sample_count = window
        .samples
        .values()
        .filter(|sample| sample.pressure >= QoePressure::Congested)
        .count();
    let max_score = window
        .samples
        .values()
        .map(|sample| sample.score)
        .max()
        .unwrap_or_default();
    let avg_score = average_qoe_score(&window.samples);
    let bad_threshold = sample_count.div_ceil(2).max(2);

    let dominant_signal =
        dominant_signal(&window.samples, QoePressure::Congested).unwrap_or(PressureSignal {
            pressure: QoePressure::Congested,
            source: "relay_pressure",
            reason: relay_pressure_reason(QoePressure::Congested),
            score: relay_pressure_score(QoePressure::Congested),
        });
    let (target_state, source, reason) =
        if should_trigger_severe(window, sample_count, severe_sample_count) {
            ("severe", dominant_signal.source, dominant_signal.reason)
        } else if bad_sample_count >= bad_threshold {
            ("congested", dominant_signal.source, dominant_signal.reason)
        } else {
            return None;
        };

    window.last_adaptation_at = Some(now);
    Some(QoeSuggestion {
        room,
        publisher_id,
        track,
        target_state,
        source,
        reason,
        sample_count,
        bad_sample_count,
        severe_sample_count,
        max_score,
        avg_score,
    })
}

fn average_qoe_score(samples: &HashMap<String, QoeSample>) -> u32 {
    if samples.is_empty() {
        return 0;
    }
    let total: u32 = samples.values().map(|sample| sample.score).sum();
    total / samples.len() as u32
}

fn should_trigger_severe(
    window: &TrackQoeWindow,
    sample_count: usize,
    severe_sample_count: usize,
) -> bool {
    let severe_threshold = sample_count.div_ceil(2).max(2);
    let hard_severe = window.samples.values().any(|sample| {
        sample.pressure == QoePressure::Severe
            && matches!(sample.reason, "decode_errors" | "relay_queue_severe")
    });
    hard_severe || severe_sample_count >= severe_threshold
}

fn dominant_signal(
    samples: &HashMap<String, QoeSample>,
    minimum_pressure: QoePressure,
) -> Option<PressureSignal> {
    samples
        .values()
        .filter(|sample| sample.pressure >= minimum_pressure)
        .max_by(|left, right| {
            left.pressure
                .cmp(&right.pressure)
                .then_with(|| left.reported_at.cmp(&right.reported_at))
        })
        .map(|sample| PressureSignal {
            pressure: sample.pressure,
            source: sample.source,
            reason: sample.reason,
            score: sample.score,
        })
}

fn relay_pressure_reason(pressure: QoePressure) -> &'static str {
    match pressure {
        QoePressure::Severe => "relay_pressure_severe",
        QoePressure::Congested => "relay_pressure_congested",
        QoePressure::Normal => "relay_pressure_normal",
    }
}

fn relay_pressure_score(pressure: QoePressure) -> u32 {
    match pressure {
        QoePressure::Severe => 90,
        QoePressure::Congested => 55,
        QoePressure::Normal => 0,
    }
}

fn qoe_pressure_signal(report: &SubscriberQoeReport) -> PressureSignal {
    let receive_latency_ms = report
        .video
        .receive_latency_ms
        .or(report.video.latency_ms)
        .unwrap_or_default();
    let decode_latency_ms = report.video.decode_latency_ms.unwrap_or_default();
    let paint_latency_ms = report.video.paint_latency_ms.unwrap_or_default();
    let audio_playout_queue_ms = report.audio.audio_playout_queue_ms.unwrap_or_default();
    let audio_playout_latency_ms = report.audio.audio_playout_latency_ms.unwrap_or_default();
    let av_sync_skew_ms = report
        .audio
        .av_sync_skew_ms
        .unwrap_or_default()
        .unsigned_abs();
    let av_sync_corrections = report.audio.av_sync_corrections.unwrap_or_default();
    let audio_jitter_underflow_frames = report
        .audio
        .audio_jitter_underflow_frames
        .unwrap_or_default();
    let audio_jitter_dropped_frames = report.audio.audio_jitter_dropped_frames.unwrap_or_default();
    let relay_queued_objects = report
        .relay
        .relay_subscriber_queued_objects
        .unwrap_or_default();
    let relay_queued_bytes = report
        .relay
        .relay_subscriber_queued_bytes
        .unwrap_or_default();
    let relay_slow_strikes = report
        .relay
        .relay_subscriber_slow_strikes
        .unwrap_or_default();
    let relay_track_dropped_delta = report.relay.relay_track_dropped_delta.unwrap_or_default();
    let relay_track_slow_subscribers = report
        .relay
        .relay_track_slow_subscribers
        .unwrap_or_default();
    if report.video.waiting_for_keyframe && report.video.decode_errors > 0 {
        return pressure_signal(
            QoePressure::Severe,
            "subscriber_qoe",
            "waiting_for_keyframe",
        );
    }
    if report.video.decode_errors >= 3 {
        return pressure_signal(QoePressure::Severe, "subscriber_qoe", "decode_errors");
    }
    if receive_latency_ms >= 1200 || decode_latency_ms >= 1400 || paint_latency_ms >= 1500 {
        return pressure_signal(
            QoePressure::Severe,
            "subscriber_qoe",
            "media_latency_severe",
        );
    }
    if audio_playout_latency_ms >= 1500 {
        return pressure_signal(
            QoePressure::Severe,
            "subscriber_qoe",
            "audio_playout_latency_severe",
        );
    }
    if av_sync_skew_ms >= 400 {
        return pressure_signal(QoePressure::Severe, "subscriber_qoe", "av_sync_severe");
    }
    if audio_jitter_underflow_frames >= 4_800 {
        return pressure_signal(
            QoePressure::Severe,
            "subscriber_qoe",
            "audio_jitter_underflow_severe",
        );
    }
    if relay_slow_strikes >= 8 || relay_queued_objects >= 48 || relay_queued_bytes >= 786_432 {
        return pressure_signal(
            QoePressure::Severe,
            "subscriber_relay_queue",
            "relay_queue_severe",
        );
    }
    if report.video.video_decode_gap_count.unwrap_or_default() >= 2
        && report.video.video_decode_max_gap_ms.unwrap_or_default() >= 500
    {
        return pressure_signal(
            QoePressure::Congested,
            "subscriber_qoe",
            "continuous_playback_gap",
        );
    }
    if report.video.paint_fps > 0.0 && report.video.paint_fps < 12.0 {
        return pressure_signal(QoePressure::Congested, "subscriber_qoe", "paint_fps_low");
    }
    if report.video.decode_fps > 0.0 && report.video.decode_fps < 12.0 {
        return pressure_signal(QoePressure::Congested, "subscriber_qoe", "decode_fps_low");
    }
    if receive_latency_ms >= 700 || decode_latency_ms >= 850 || paint_latency_ms >= 950 {
        return pressure_signal(
            QoePressure::Congested,
            "subscriber_qoe",
            "media_latency_congested",
        );
    }
    if audio_playout_latency_ms >= 950 || audio_playout_queue_ms >= 140 {
        return pressure_signal(
            QoePressure::Congested,
            "subscriber_qoe",
            "audio_playout_congested",
        );
    }
    if av_sync_skew_ms >= 180 || (av_sync_corrections >= 3 && av_sync_skew_ms >= 120) {
        return pressure_signal(
            QoePressure::Congested,
            "subscriber_qoe",
            "av_sync_congested",
        );
    }
    if audio_jitter_underflow_frames >= 960 || audio_jitter_dropped_frames >= 960 {
        return pressure_signal(
            QoePressure::Congested,
            "subscriber_qoe",
            "audio_jitter_congested",
        );
    }
    if report.video.receive_kbps > 0.0 && report.video.receive_kbps < 250.0 {
        return pressure_signal(
            QoePressure::Congested,
            "subscriber_qoe",
            "receive_bitrate_low",
        );
    }
    if relay_track_dropped_delta > 0
        || relay_track_slow_subscribers > 0
        || relay_slow_strikes > 0
        || relay_queued_objects >= 16
        || relay_queued_bytes >= 262_144
    {
        return pressure_signal(
            QoePressure::Congested,
            "subscriber_relay_queue",
            "relay_queue_congested",
        );
    }
    pressure_signal(QoePressure::Normal, "subscriber_qoe", "healthy")
}

fn pressure_signal(
    pressure: QoePressure,
    source: &'static str,
    reason: &'static str,
) -> PressureSignal {
    PressureSignal {
        pressure,
        source,
        reason,
        score: pressure_score(pressure, reason),
    }
}

fn pressure_score(pressure: QoePressure, reason: &str) -> u32 {
    match pressure {
        QoePressure::Normal => 0,
        QoePressure::Congested => match reason {
            "media_latency_congested" => 65,
            "continuous_playback_gap" => 62,
            "paint_fps_low" | "decode_fps_low" => 58,
            "audio_playout_congested" | "audio_jitter_congested" => 55,
            "relay_queue_congested" => 55,
            "receive_bitrate_low" | "av_sync_congested" => 50,
            _ => 45,
        },
        QoePressure::Severe => match reason {
            "decode_errors" | "waiting_for_keyframe" => 100,
            "relay_queue_severe" => 95,
            "media_latency_severe" => 90,
            "audio_playout_latency_severe" | "audio_jitter_underflow_severe" => 85,
            "av_sync_severe" => 80,
            _ => 75,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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

        let parsed = serde_json::from_value::<SignalingClientEvent>(event)
            .expect("parse legacy publisher telemetry report");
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
        let normal_subscriber = RelaySubscriberStatsSnapshot {
            namespace: track.namespace.clone(),
            track: track.track.clone(),
            queued_objects: 4,
            queued_bytes: 4096,
            slow_strikes: 0,
            ..Default::default()
        };
        assert_eq!(
            relay_track_pressure(&track, &[&normal_subscriber]),
            QoePressure::Normal
        );

        let congested_subscriber = RelaySubscriberStatsSnapshot {
            queued_objects: 16,
            ..normal_subscriber.clone()
        };
        assert_eq!(
            relay_track_pressure(&track, &[&congested_subscriber]),
            QoePressure::Congested
        );

        let severe_subscriber = RelaySubscriberStatsSnapshot {
            slow_strikes: 8,
            ..normal_subscriber
        };
        assert_eq!(
            relay_track_pressure(&track, &[&severe_subscriber]),
            QoePressure::Severe
        );
    }

    #[test]
    fn relay_datagram_failures_count_as_transport_pressure() {
        let track = RelayTrackStatsSnapshot {
            fanout_datagram_objects: 80,
            fanout_datagram_send_failures: 30,
            ..relay_track()
        };

        assert_eq!(relay_track_pressure(&track, &[]), QoePressure::Severe);
    }

    #[test]
    fn relay_stream_fallback_counts_as_transport_pressure() {
        let track = RelayTrackStatsSnapshot {
            ingested_datagram_objects: 80,
            fanout_datagram_objects: 40,
            fanout_stream_objects: 40,
            ..relay_track()
        };

        assert_eq!(relay_track_pressure(&track, &[]), QoePressure::Congested);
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
            room: room("live_123"),
            role: Some("publisher".to_string()),
            publisher_id: Some("publisher-1".to_string()),
            session_id: None,
        };
        let other_publisher = ConnectionInfo {
            publisher_id: Some("publisher-2".to_string()),
            ..target.clone()
        };
        let subscriber = ConnectionInfo {
            role: Some("subscriber".to_string()),
            publisher_id: Some("publisher-1".to_string()),
            ..target.clone()
        };

        assert!(envelope.is_visible_to(&target));
        assert!(!envelope.is_visible_to(&other_publisher));
        assert!(!envelope.is_visible_to(&subscriber));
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

    fn connection(role: &str, publisher_id: &str) -> ConnectionInfo {
        ConnectionInfo {
            room: room("live_123"),
            role: Some(role.to_string()),
            publisher_id: Some(publisher_id.to_string()),
            session_id: Some(Uuid::new_v4().to_string()),
        }
    }

    #[test]
    fn subscriber_cannot_change_track_catalog() {
        let registry = RoomRegistry::default();
        let event = serde_json::json!({
            "type": "track.published",
            "track": track("publisher-1", "camera/main/video"),
        })
        .to_string();

        assert!(!observe_room_event(
            &event,
            &connection("subscriber", "publisher-1"),
            &Mutex::new(registry.clone()),
        ));
        assert!(registry.snapshot(&room("live_123")).is_none());
    }

    #[test]
    fn publisher_cannot_publish_another_publishers_track() {
        let registry = Mutex::new(RoomRegistry::default());
        let event = serde_json::json!({
            "type": "track.published",
            "track": track("publisher-2", "camera/main/video"),
        })
        .to_string();

        assert!(!observe_room_event(
            &event,
            &connection("publisher", "publisher-1"),
            &registry,
        ));
        assert!(registry
            .lock()
            .expect("registry lock")
            .snapshot(&room("live_123"))
            .is_none());
    }

    #[test]
    fn subscriber_keyframe_request_must_target_its_bound_publisher() {
        let event = serde_json::json!({
            "type": "video.keyframe.request",
            "track": "camera/main/video",
            "publisher_id": "publisher-2",
        })
        .to_string();

        assert!(target_publisher_for_event(
            &event,
            &connection("subscriber", "publisher-1"),
            &Mutex::new(RoomRegistry::default()),
        )
        .is_none());
    }

    #[test]
    fn subscriber_qoe_report_must_target_its_bound_publisher() {
        let mut mismatched = report("subscriber-1", "camera/main/video");
        mismatched.context.publisher_id = Some("publisher-2".to_string());
        let event = serde_json::json!({
            "type": "subscriber.qoe.report",
            "session_id": mismatched.context.session_id,
            "publisher_id": mismatched.context.publisher_id,
            "track": mismatched.context.track,
            "receive_kbps": mismatched.video.receive_kbps,
            "decode_fps": mismatched.video.decode_fps,
            "paint_fps": mismatched.video.paint_fps,
            "decode_errors": mismatched.video.decode_errors,
            "waiting_for_keyframe": mismatched.video.waiting_for_keyframe,
        })
        .to_string();

        assert!(adaptation_request_for(
            &event,
            &connection("subscriber", "publisher-1"),
            &Mutex::new(RoomRegistry::default()),
            &Mutex::new(QoeController::default()),
        )
        .is_none());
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
        let (events, _) = broadcast::channel(1);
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
            registry_store: None,
            qoe_controller: Arc::new(Mutex::new(QoeController::default())),
            session_creation_auth: None,
            admin: None,
            relay_pressure: None,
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
        let (events, _) = broadcast::channel(1);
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
            registry_store: None,
            qoe_controller: Arc::new(Mutex::new(QoeController::default())),
            session_creation_auth: None,
            admin: None,
            relay_pressure: None,
        };

        let output = tokio::runtime::Runtime::new()
            .expect("test runtime")
            .block_on(readyz(State(state)));
        assert_eq!(output, Ok("ok"));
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

        let overview = build_admin_overview(&rooms, Some(&relay));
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

        let overview = build_admin_overview(&rooms, Some(&relay));
        assert_eq!(overview.transport_normal, 0);
        assert_eq!(overview.transport_guarded, 1);
        assert_eq!(overview.transport_congested, 0);
        assert_eq!(overview.transport_severe, 1);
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
}
