use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        Path, Query, State,
    },
    http::{header::AUTHORIZATION, HeaderMap, HeaderValue, Method, StatusCode},
    response::IntoResponse,
    routing::{delete, get, post},
    Json, Router,
};
use clap::Parser;
use moqcast_core::{
    verify_media_token, CreateSessionRequest, CreateSessionResponse, MediaTokenClaims, SessionRole,
};
use moqcast_signaling::{SessionService, VideoProfilePolicy};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    fs,
    io::Write,
    net::SocketAddr,
    path::{Path as FsPath, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{net::TcpListener, sync::broadcast};
use tower_http::{cors::CorsLayer, trace::TraceLayer};
use tracing::{info, warn};
use uuid::Uuid;

const QOE_SAMPLE_TTL: Duration = Duration::from_secs(8);
const QOE_ADAPTATION_MIN_INTERVAL: Duration = Duration::from_secs(6);

#[derive(Debug, Parser)]
#[command(name = "moqcast-signaling-server")]
struct Args {
    #[arg(long, env = "MOQCAST_SIGNALING_ADDR", default_value = "127.0.0.1:8080")]
    addr: SocketAddr,

    #[arg(
        long,
        env = "MOQCAST_MEDIA_ENDPOINT",
        default_value = "https://127.0.0.1:4443/moq"
    )]
    media_endpoint: String,

    #[arg(long, env = "MOQCAST_MEDIA_CERTIFICATE_HASH")]
    media_certificate_hash: Option<String>,

    #[arg(long, env = "MOQCAST_MEDIA_TOKEN_SECRET")]
    media_token_secret: Option<String>,

    #[arg(long, env = "MOQCAST_MEDIA_TOKEN_TTL_SECONDS", default_value_t = 3600)]
    media_token_ttl_seconds: u64,

    /// Optional maximum dimensions and encoder rate offered to publisher
    /// sessions. These are control-plane limits, not Relay bandwidth limits.
    #[arg(long, env = "MOQCAST_MAX_VIDEO_WIDTH")]
    max_video_width: Option<u32>,

    #[arg(long, env = "MOQCAST_MAX_VIDEO_HEIGHT")]
    max_video_height: Option<u32>,

    #[arg(long, env = "MOQCAST_MAX_VIDEO_FPS")]
    max_video_fps: Option<u32>,

    #[arg(long, env = "MOQCAST_MAX_VIDEO_BITRATE_BPS")]
    max_video_bitrate_bps: Option<u32>,

    /// Optional JSON snapshot for the room and track catalog. Active sessions
    /// are deliberately not restored because their WebSocket connections no
    /// longer exist after a process restart.
    #[arg(long, env = "MOQCAST_REGISTRY_PATH")]
    registry_path: Option<PathBuf>,

    #[arg(
        long,
        env = "MOQCAST_WEB_ORIGIN",
        default_value = "https://127.0.0.1:5173"
    )]
    web_origin: String,
}

#[derive(Clone)]
struct AppState {
    session_service: Arc<SessionService>,
    sessions: Arc<Mutex<SessionRegistry>>,
    events: broadcast::Sender<SignalingEnvelope>,
    rooms: Arc<Mutex<RoomRegistry>>,
    registry_store: Option<Arc<RegistryStore>>,
    qoe_controller: Arc<Mutex<QoeController>>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type")]
enum SignalingClientEvent {
    #[serde(rename = "track.published")]
    TrackPublished { track: TrackCatalogEntry },
    #[serde(rename = "track.unpublished")]
    TrackUnpublished { track: TrackCatalogEntry },
    #[serde(rename = "video.keyframe.request")]
    VideoKeyframeRequest {
        track: String,
        publisher_id: Option<String>,
    },
    #[serde(rename = "subscriber.qoe.report")]
    SubscriberQoeReport(SubscriberQoeReport),
    #[serde(other)]
    Other,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct TrackCatalogEntry {
    namespace: NamespaceValue,
    track: String,
    kind: String,
    codec: String,
    width: Option<u32>,
    height: Option<u32>,
    fps: Option<u32>,
    bitrate_bps: Option<u32>,
}

#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
struct NamespaceValue {
    tenant_id: String,
    room_id: String,
    publisher_id: String,
}

#[derive(Debug, Deserialize)]
struct SubscriberQoeReport {
    session_id: Option<String>,
    publisher_id: Option<String>,
    track: String,
    receive_kbps: f64,
    decode_fps: f64,
    paint_fps: f64,
    latency_ms: Option<u64>,
    receive_latency_ms: Option<u64>,
    decode_latency_ms: Option<u64>,
    paint_latency_ms: Option<u64>,
    audio_playout_queue_ms: Option<u64>,
    audio_jitter_underflow_frames: Option<u64>,
    audio_jitter_dropped_frames: Option<u64>,
    decode_errors: u64,
    waiting_for_keyframe: bool,
    relay_track_dropped_delta: Option<u64>,
    relay_track_slow_subscribers: Option<u64>,
    relay_subscriber_queued_objects: Option<u64>,
    relay_subscriber_queued_bytes: Option<u64>,
    relay_subscriber_slow_strikes: Option<u64>,
}

#[derive(Debug, serde::Serialize)]
struct AdaptationRequest {
    #[serde(rename = "type")]
    event_type: &'static str,
    publisher_id: String,
    track: String,
    target_state: &'static str,
    reason: &'static str,
    sample_count: usize,
    bad_sample_count: usize,
    severe_sample_count: usize,
}

#[derive(Clone, Debug)]
struct SignalingEnvelope {
    room: RoomKey,
    target_publisher_id: Option<String>,
    text: String,
}

#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
struct RoomKey {
    tenant_id: String,
    room_id: String,
}

#[derive(Debug, Deserialize)]
struct WsQuery {
    session_id: Option<String>,
    token: Option<String>,
}

#[derive(Clone, Debug)]
struct ConnectionInfo {
    room: RoomKey,
    role: Option<String>,
    publisher_id: Option<String>,
    session_id: Option<String>,
}

#[derive(Clone)]
struct SessionRecord {
    session_id: Uuid,
    room: RoomKey,
    role: SessionRole,
    publisher_id: String,
}

#[derive(Default)]
struct SessionRegistry {
    sessions: HashMap<Uuid, SessionRecord>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
struct RoomRegistry {
    rooms: HashMap<RoomKey, RoomState>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
struct RoomState {
    tracks: HashMap<String, TrackCatalogEntry>,
}

const REGISTRY_SNAPSHOT_VERSION: u32 = 1;

#[derive(Debug, Deserialize, Serialize)]
struct RegistrySnapshot {
    version: u32,
    rooms: Vec<PersistedRoom>,
}

#[derive(Debug, Deserialize, Serialize)]
struct PersistedRoom {
    key: RoomKey,
    state: RoomState,
}

struct RegistryStore {
    path: PathBuf,
    write_lock: Mutex<()>,
}

#[derive(Serialize)]
struct RoomSnapshot {
    #[serde(rename = "type")]
    event_type: &'static str,
    tracks: Vec<TrackCatalogEntry>,
}

#[derive(Serialize)]
struct TrackUnpublishedEvent {
    #[serde(rename = "type")]
    event_type: &'static str,
    track: TrackCatalogEntry,
}

#[derive(Serialize)]
struct SessionClosedEvent {
    #[serde(rename = "type")]
    event_type: &'static str,
    session_id: String,
    role: String,
}

#[derive(Default)]
struct QoeController {
    tracks: HashMap<QoeTrackKey, TrackQoeWindow>,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct QoeTrackKey {
    room: RoomKey,
    publisher_id: String,
    track: String,
}

#[derive(Default)]
struct TrackQoeWindow {
    samples: HashMap<String, QoeSample>,
    last_adaptation_at: Option<Instant>,
}

struct QoeSample {
    reported_at: Instant,
    pressure: QoePressure,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum QoePressure {
    Normal,
    Congested,
    Severe,
}

struct QoeSuggestion {
    publisher_id: String,
    track: String,
    target_state: &'static str,
    reason: &'static str,
    sample_count: usize,
    bad_sample_count: usize,
    severe_sample_count: usize,
}

impl SessionRegistry {
    fn insert(&mut self, request: &CreateSessionRequest, response: &CreateSessionResponse) {
        self.sessions.insert(
            response.session_id,
            SessionRecord {
                session_id: response.session_id,
                room: RoomKey {
                    tenant_id: request.tenant_id.clone(),
                    room_id: request.room_id.0.clone(),
                },
                role: request.role,
                publisher_id: response.namespace.publisher_id.0.clone(),
            },
        );
    }

    fn get(&self, session_id: &Uuid) -> Option<SessionRecord> {
        self.sessions.get(session_id).cloned()
    }

    fn remove(&mut self, session_id: &Uuid) -> Option<SessionRecord> {
        self.sessions.remove(session_id)
    }
}

impl RoomRegistry {
    fn snapshot(&self, room: &RoomKey) -> Option<Vec<TrackCatalogEntry>> {
        let mut tracks = self
            .rooms
            .get(room)?
            .tracks
            .values()
            .cloned()
            .collect::<Vec<_>>();
        tracks.sort_by(|left, right| left.track.cmp(&right.track));
        Some(tracks)
    }

    fn publish_track(&mut self, room: &RoomKey, track: TrackCatalogEntry) {
        self.rooms
            .entry(room.clone())
            .or_default()
            .tracks
            .insert(track_key(&track), track);
    }

    fn unpublish_track(&mut self, room: &RoomKey, track: &TrackCatalogEntry) {
        if let Some(state) = self.rooms.get_mut(room) {
            state.tracks.remove(&track_key(track));
            if state.tracks.is_empty() {
                self.rooms.remove(room);
            }
        }
    }

    fn publisher_for_track(&self, room: &RoomKey, track: &str) -> Option<String> {
        self.rooms
            .get(room)?
            .tracks
            .values()
            .find_map(|entry| (entry.track == track).then(|| entry.namespace.publisher_id.clone()))
    }

    fn remove_publisher_tracks(
        &mut self,
        room: &RoomKey,
        publisher_id: &str,
    ) -> Vec<TrackCatalogEntry> {
        let Some(state) = self.rooms.get_mut(room) else {
            return Vec::new();
        };
        let keys = state
            .tracks
            .iter()
            .filter_map(|(key, track)| {
                (track.namespace.publisher_id == publisher_id).then(|| key.clone())
            })
            .collect::<Vec<_>>();
        let removed = keys
            .into_iter()
            .filter_map(|key| state.tracks.remove(&key))
            .collect::<Vec<_>>();
        if state.tracks.is_empty() {
            self.rooms.remove(room);
        }
        removed
    }
}

impl RegistrySnapshot {
    fn from_registry(registry: &RoomRegistry) -> Self {
        let mut rooms = registry
            .rooms
            .iter()
            .map(|(key, state)| PersistedRoom {
                key: key.clone(),
                state: state.clone(),
            })
            .collect::<Vec<_>>();
        rooms.sort_by(|left, right| {
            (&left.key.tenant_id, &left.key.room_id)
                .cmp(&(&right.key.tenant_id, &right.key.room_id))
        });
        Self {
            version: REGISTRY_SNAPSHOT_VERSION,
            rooms,
        }
    }

    fn into_registry(self) -> anyhow::Result<RoomRegistry> {
        if self.version != REGISTRY_SNAPSHOT_VERSION {
            anyhow::bail!(
                "unsupported registry snapshot version {}; expected {}",
                self.version,
                REGISTRY_SNAPSHOT_VERSION
            );
        }
        Ok(RoomRegistry {
            rooms: self
                .rooms
                .into_iter()
                .map(|room| (room.key, room.state))
                .collect(),
        })
    }
}

impl RegistryStore {
    fn load(path: &FsPath) -> RoomRegistry {
        let contents = match fs::read_to_string(path) {
            Ok(contents) => contents,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                info!(path = %path.display(), "room registry snapshot does not exist; starting empty");
                return RoomRegistry::default();
            }
            Err(error) => {
                warn!(path = %path.display(), %error, "could not read room registry snapshot; starting empty");
                return RoomRegistry::default();
            }
        };
        match serde_json::from_str::<RegistrySnapshot>(&contents)
            .map_err(anyhow::Error::from)
            .and_then(RegistrySnapshot::into_registry)
        {
            Ok(registry) => {
                let room_count = registry.rooms.len();
                let track_count = registry
                    .rooms
                    .values()
                    .map(|room| room.tracks.len())
                    .sum::<usize>();
                info!(path = %path.display(), room_count, track_count, "restored room registry snapshot");
                registry
            }
            Err(error) => {
                warn!(path = %path.display(), %error, "invalid room registry snapshot; starting empty");
                RoomRegistry::default()
            }
        }
    }

    fn persist(&self, registry: &RoomRegistry) -> anyhow::Result<()> {
        let _write_guard = self
            .write_lock
            .lock()
            .map_err(|_| anyhow::anyhow!("room registry write lock poisoned"))?;
        self.persist_locked(registry)
    }

    fn persist_locked(&self, registry: &RoomRegistry) -> anyhow::Result<()> {
        let snapshot = RegistrySnapshot::from_registry(registry);
        let encoded = serde_json::to_vec_pretty(&snapshot)?;
        if let Some(parent) = self
            .path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            fs::create_dir_all(parent)?;
        }

        let temporary_path = self.path.with_extension("json.tmp");
        let mut file = fs::File::create(&temporary_path)?;
        file.write_all(&encoded)?;
        file.write_all(b"\n")?;
        file.sync_all()?;
        fs::rename(&temporary_path, &self.path)?;
        Ok(())
    }
}

fn persist_room_registry(state: &AppState) {
    let Some(store) = state.registry_store.as_ref() else {
        return;
    };
    let write_guard = match store.write_lock.lock() {
        Ok(write_guard) => write_guard,
        Err(_) => {
            warn!("room registry write lock poisoned; skipping snapshot write");
            return;
        }
    };
    let snapshot = match state.rooms.lock() {
        Ok(registry) => registry.clone(),
        Err(_) => {
            warn!("room registry lock poisoned; skipping snapshot write");
            return;
        }
    };
    if let Err(error) = store.persist_locked(&snapshot) {
        warn!(path = %store.path.display(), %error, "could not persist room registry snapshot");
    }
    drop(write_guard);
}

fn track_key(track: &TrackCatalogEntry) -> String {
    format!(
        "{}/{}/{}/{}",
        track.namespace.tenant_id,
        track.namespace.room_id,
        track.namespace.publisher_id,
        track.track
    )
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "moqcast_signaling=info,tower_http=info".into()),
        )
        .init();

    let args = Args::parse();
    let media_certificate_hash = args
        .media_certificate_hash
        .as_deref()
        .filter(|value| !value.trim().is_empty())
        .map(parse_certificate_hash)
        .transpose()?;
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
    let state = AppState {
        session_service: Arc::new(SessionService {
            media_endpoint: args.media_endpoint,
            media_certificate_hash,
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
    };

    let cors = CorsLayer::new()
        .allow_origin(args.web_origin.parse::<HeaderValue>()?)
        .allow_methods([Method::DELETE, Method::GET, Method::POST])
        .allow_headers(tower_http::cors::Any);

    let app = Router::new()
        .route("/healthz", get(healthz))
        .route("/v1/session", post(create_session))
        .route("/v1/session/:session_id", delete(delete_session))
        .route("/v1/ws", get(ws_handler))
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

fn parse_certificate_hash(input: &str) -> anyhow::Result<Vec<u8>> {
    let trimmed = input.trim();

    if trimmed.starts_with('[') {
        let bytes = trimmed
            .trim_matches(|value| value == '[' || value == ']')
            .split(',')
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(|value| {
                value
                    .parse::<u8>()
                    .map_err(|error| anyhow::anyhow!("invalid certificate hash byte: {error}"))
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        ensure_sha256_hash(&bytes)?;
        return Ok(bytes);
    }

    if trimmed.contains(',') {
        let bytes = trimmed
            .split(',')
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(|value| {
                value
                    .parse::<u8>()
                    .map_err(|error| anyhow::anyhow!("invalid certificate hash byte: {error}"))
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        ensure_sha256_hash(&bytes)?;
        return Ok(bytes);
    }

    let hex = trimmed
        .chars()
        .filter(|value| value.is_ascii_hexdigit())
        .collect::<String>();
    if hex.len() != 64 {
        anyhow::bail!("certificate hash must be 32 bytes or 64 hex characters");
    }

    let mut bytes = Vec::with_capacity(32);
    for index in (0..hex.len()).step_by(2) {
        bytes.push(u8::from_str_radix(&hex[index..index + 2], 16)?);
    }
    ensure_sha256_hash(&bytes)?;
    Ok(bytes)
}

fn ensure_sha256_hash(bytes: &[u8]) -> anyhow::Result<()> {
    if bytes.len() != 32 {
        anyhow::bail!("certificate hash must be 32 bytes");
    }
    Ok(())
}

async fn create_session(
    State(state): State<AppState>,
    Json(request): Json<CreateSessionRequest>,
) -> impl IntoResponse {
    let response = state.session_service.create_session(request.clone());
    let _ = state
        .sessions
        .lock()
        .map(|mut sessions| sessions.insert(&request, &response));
    Json(response)
}

async fn delete_session(
    State(state): State<AppState>,
    Path(session_id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<&'static str, StatusCode> {
    let token = bearer_token(&headers).ok_or(StatusCode::UNAUTHORIZED)?;
    let claims =
        verified_session_claims(&state, session_id, token).ok_or(StatusCode::UNAUTHORIZED)?;
    if let Some(record) = state
        .sessions
        .lock()
        .ok()
        .and_then(|sessions| sessions.get(&session_id))
    {
        if !claims_match_session_record(&claims, &record) {
            return Err(StatusCode::UNAUTHORIZED);
        }
        finalize_session_record(&state, &record);
    }
    Ok("ok")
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

fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(AUTHORIZATION)?
        .to_str()
        .ok()?
        .strip_prefix("Bearer ")
        .filter(|token| !token.is_empty())
}

fn authorized_session(state: &AppState, session_id: Uuid, token: &str) -> Option<SessionRecord> {
    let claims = verified_session_claims(state, session_id, token)?;
    let record = state.sessions.lock().ok()?.get(&session_id)?;
    claims_match_session_record(&claims, &record).then_some(record)
}

fn verified_session_claims(
    state: &AppState,
    session_id: Uuid,
    token: &str,
) -> Option<MediaTokenClaims> {
    let claims = verify_media_token(token, state.session_service.token_secret.as_deref()).ok()?;
    (claims.session_id == session_id).then_some(claims)
}

fn claims_match_session_record(claims: &MediaTokenClaims, record: &SessionRecord) -> bool {
    claims.role == record.role
        && claims.tenant_id == record.room.tenant_id
        && claims.room_id == record.room.room_id
        && claims.publisher_id == record.publisher_id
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
                                text: adaptation.to_json(),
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
    serde_json::to_string(&RoomSnapshot {
        event_type: "room.snapshot",
        tracks,
    })
    .unwrap_or_else(|_| r#"{"type":"room.snapshot","tracks":[]}"#.to_string())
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
        let text = serde_json::to_string(&TrackUnpublishedEvent {
            event_type: "track.unpublished",
            track,
        });
        if let Ok(text) = text {
            let _ = state.events.send(SignalingEnvelope {
                room: connection.room.clone(),
                target_publisher_id: None,
                text,
            });
        }
    }

    if let Some(session_id) = removed_session
        .as_ref()
        .map(|record| record.session_id.to_string())
    {
        let text = serde_json::to_string(&SessionClosedEvent {
            event_type: "session.closed",
            session_id,
            role: "publisher".to_string(),
        });
        if let Ok(text) = text {
            let _ = state.events.send(SignalingEnvelope {
                room: connection.room.clone(),
                target_publisher_id: None,
                text,
            });
        }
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
    let Ok(event) = serde_json::from_str::<SignalingClientEvent>(text) else {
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
        SignalingClientEvent::TrackPublished { track } => {
            if !track_matches_publisher(&track, &connection.room, publisher_id) {
                return false;
            }
            registry.publish_track(&connection.room, track);
            true
        }
        SignalingClientEvent::TrackUnpublished { track } => {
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
    let Ok(event) = serde_json::from_str::<SignalingClientEvent>(text) else {
        return None;
    };
    match event {
        SignalingClientEvent::VideoKeyframeRequest {
            track,
            publisher_id,
        } if connection.role.as_deref() == Some("subscriber") => {
            let expected_publisher_id = connection.publisher_id.as_deref()?;
            let requested_publisher_id =
                publisher_id.or_else(|| publisher_for_track(rooms, &connection.room, &track));
            (requested_publisher_id.as_deref() == Some(expected_publisher_id))
                .then(|| expected_publisher_id.to_string())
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
    let Ok(event) = serde_json::from_str::<SignalingClientEvent>(text) else {
        return None;
    };
    if connection.role.as_deref() != Some("subscriber") {
        return None;
    }
    let SignalingClientEvent::SubscriberQoeReport(mut report) = event else {
        return None;
    };
    let expected_publisher_id = connection.publisher_id.as_deref()?;
    if let Some(reported_publisher_id) = report.publisher_id.as_deref() {
        if reported_publisher_id != expected_publisher_id {
            return None;
        }
    }
    if let Some(catalog_publisher_id) = publisher_for_track(rooms, &connection.room, &report.track)
    {
        if catalog_publisher_id != expected_publisher_id {
            return None;
        }
    }
    report.publisher_id = Some(expected_publisher_id.to_string());
    report.session_id = connection.session_id.clone();
    let suggestion = qoe_controller
        .lock()
        .ok()?
        .observe_report(connection.room.clone(), report)?;
    Some(AdaptationRequest {
        event_type: "publisher.adaptation.request",
        publisher_id: suggestion.publisher_id,
        track: suggestion.track,
        target_state: suggestion.target_state,
        reason: suggestion.reason,
        sample_count: suggestion.sample_count,
        bad_sample_count: suggestion.bad_sample_count,
        severe_sample_count: suggestion.severe_sample_count,
    })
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

impl AdaptationRequest {
    fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_else(|_| {
            r#"{"type":"publisher.adaptation.request","publisher_id":"","track":"","target_state":"congested","reason":"serialization_error","sample_count":0,"bad_sample_count":0,"severe_sample_count":0}"#
                .to_string()
        })
    }
}

impl QoeController {
    fn observe_report(
        &mut self,
        room: RoomKey,
        report: SubscriberQoeReport,
    ) -> Option<QoeSuggestion> {
        let now = Instant::now();
        let pressure = qoe_pressure(&report);
        let track = report.track.clone();
        let publisher_id = report
            .publisher_id
            .clone()
            .unwrap_or_else(|| "unknown".to_string());
        let track_key = QoeTrackKey {
            room,
            publisher_id: publisher_id.clone(),
            track: track.clone(),
        };
        let subscriber = report
            .session_id
            .unwrap_or_else(|| format!("anonymous:{}", report.track));
        let window = self.tracks.entry(track_key).or_default();
        window.samples.insert(
            subscriber,
            QoeSample {
                reported_at: now,
                pressure,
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
        let bad_threshold = sample_count.div_ceil(2).max(1);

        let (target_state, reason) = if severe_sample_count > 0 {
            ("severe", "subscriber_qoe_aggregate_severe")
        } else if bad_sample_count >= bad_threshold {
            ("congested", "subscriber_qoe_aggregate_congested")
        } else {
            return None;
        };

        window.last_adaptation_at = Some(now);
        Some(QoeSuggestion {
            publisher_id,
            track,
            target_state,
            reason,
            sample_count,
            bad_sample_count,
            severe_sample_count,
        })
    }
}

fn qoe_pressure(report: &SubscriberQoeReport) -> QoePressure {
    let receive_latency_ms = report
        .receive_latency_ms
        .or(report.latency_ms)
        .unwrap_or_default();
    let decode_latency_ms = report.decode_latency_ms.unwrap_or_default();
    let paint_latency_ms = report.paint_latency_ms.unwrap_or_default();
    let audio_playout_queue_ms = report.audio_playout_queue_ms.unwrap_or_default();
    let audio_jitter_underflow_frames = report.audio_jitter_underflow_frames.unwrap_or_default();
    let audio_jitter_dropped_frames = report.audio_jitter_dropped_frames.unwrap_or_default();
    let relay_queued_objects = report.relay_subscriber_queued_objects.unwrap_or_default();
    let relay_queued_bytes = report.relay_subscriber_queued_bytes.unwrap_or_default();
    let relay_slow_strikes = report.relay_subscriber_slow_strikes.unwrap_or_default();
    let relay_track_dropped_delta = report.relay_track_dropped_delta.unwrap_or_default();
    let relay_track_slow_subscribers = report.relay_track_slow_subscribers.unwrap_or_default();
    if report.waiting_for_keyframe
        || report.decode_errors >= 3
        || receive_latency_ms >= 1200
        || decode_latency_ms >= 1400
        || paint_latency_ms >= 1500
        || audio_jitter_underflow_frames >= 4_800
    {
        return QoePressure::Severe;
    }
    if relay_slow_strikes >= 8 || relay_queued_objects >= 48 || relay_queued_bytes >= 786_432 {
        return QoePressure::Severe;
    }
    if report.paint_fps > 0.0 && report.paint_fps < 12.0 {
        return QoePressure::Congested;
    }
    if report.decode_fps > 0.0 && report.decode_fps < 12.0 {
        return QoePressure::Congested;
    }
    if receive_latency_ms >= 700
        || decode_latency_ms >= 850
        || paint_latency_ms >= 950
        || audio_playout_queue_ms >= 140
        || audio_jitter_underflow_frames >= 960
        || audio_jitter_dropped_frames >= 960
    {
        return QoePressure::Congested;
    }
    if report.receive_kbps > 0.0 && report.receive_kbps < 250.0 {
        return QoePressure::Congested;
    }
    if relay_track_dropped_delta > 0
        || relay_track_slow_subscribers > 0
        || relay_slow_strikes > 0
        || relay_queued_objects >= 16
        || relay_queued_bytes >= 262_144
    {
        return QoePressure::Congested;
    }
    QoePressure::Normal
}

#[cfg(test)]
mod tests {
    use super::*;

    fn room(room_id: &str) -> RoomKey {
        RoomKey {
            tenant_id: "demo".to_string(),
            room_id: room_id.to_string(),
        }
    }

    fn report(session_id: &str, track: &str) -> SubscriberQoeReport {
        SubscriberQoeReport {
            session_id: Some(session_id.to_string()),
            publisher_id: Some("publisher-1".to_string()),
            track: track.to_string(),
            receive_kbps: 1000.0,
            decode_fps: 30.0,
            paint_fps: 30.0,
            latency_ms: Some(120),
            receive_latency_ms: None,
            decode_latency_ms: None,
            paint_latency_ms: None,
            audio_playout_queue_ms: None,
            audio_jitter_underflow_frames: None,
            audio_jitter_dropped_frames: None,
            decode_errors: 0,
            waiting_for_keyframe: false,
            relay_track_dropped_delta: None,
            relay_track_slow_subscribers: None,
            relay_subscriber_queued_objects: None,
            relay_subscriber_queued_bytes: None,
            relay_subscriber_slow_strikes: None,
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
        let mut healthy = report("subscriber-1", "camera/main/video");
        healthy.paint_fps = 29.0;
        let mut congested = report("subscriber-2", "camera/main/video");
        congested.paint_fps = 8.0;

        assert!(controller
            .observe_report(room("live_123"), healthy)
            .is_none());
        let suggestion = controller
            .observe_report(room("live_123"), congested)
            .expect("half of active subscribers are congested");

        assert_eq!(suggestion.target_state, "congested");
        assert_eq!(suggestion.reason, "subscriber_qoe_aggregate_congested");
        assert_eq!(suggestion.sample_count, 2);
        assert_eq!(suggestion.bad_sample_count, 1);
        assert_eq!(suggestion.severe_sample_count, 0);
    }

    #[test]
    fn severe_sample_triggers_immediately() {
        let mut controller = QoeController::default();
        let mut severe = report("subscriber-1", "camera/main/video");
        severe.decode_errors = 3;

        let suggestion = controller
            .observe_report(room("live_123"), severe)
            .expect("severe sample should trigger immediately");

        assert_eq!(suggestion.target_state, "severe");
        assert_eq!(suggestion.reason, "subscriber_qoe_aggregate_severe");
        assert_eq!(suggestion.sample_count, 1);
        assert_eq!(suggestion.bad_sample_count, 1);
        assert_eq!(suggestion.severe_sample_count, 1);
    }

    #[test]
    fn stage_latency_is_compatible_with_legacy_latency_and_can_trigger_adaptation() {
        let mut controller = QoeController::default();
        let mut report = report("subscriber-1", "camera/main/video");
        report.latency_ms = None;
        report.paint_latency_ms = Some(1_500);

        let suggestion = controller
            .observe_report(room("live_123"), report)
            .expect("stage latency should trigger severe adaptation");

        assert_eq!(suggestion.target_state, "severe");
    }

    #[test]
    fn audio_jitter_underflow_triggers_congested_adaptation() {
        let mut controller = QoeController::default();
        let mut report = report("subscriber-1", "camera/main/video");
        report.audio_jitter_underflow_frames = Some(960);

        let suggestion = controller
            .observe_report(room("live_123"), report)
            .expect("audio underflow should trigger adaptation");

        assert_eq!(suggestion.target_state, "congested");
    }

    #[test]
    fn relay_queue_pressure_counts_as_congested() {
        let mut controller = QoeController::default();
        let mut report = report("subscriber-1", "camera/main/video");
        report.relay_subscriber_queued_objects = Some(16);

        let suggestion = controller
            .observe_report(room("live_123"), report)
            .expect("relay queue pressure should trigger congested adaptation");

        assert_eq!(suggestion.target_state, "congested");
        assert_eq!(suggestion.reason, "subscriber_qoe_aggregate_congested");
    }

    #[test]
    fn severe_relay_queue_pressure_triggers_immediately() {
        let mut controller = QoeController::default();
        let mut report = report("subscriber-1", "camera/main/video");
        report.relay_subscriber_slow_strikes = Some(8);

        let suggestion = controller
            .observe_report(room("live_123"), report)
            .expect("severe relay queue pressure should trigger immediately");

        assert_eq!(suggestion.target_state, "severe");
        assert_eq!(suggestion.reason, "subscriber_qoe_aggregate_severe");
    }

    #[test]
    fn adaptation_is_throttled_per_track() {
        let mut controller = QoeController::default();
        let mut first = report("subscriber-1", "camera/main/video");
        first.latency_ms = Some(1400);
        let mut second = report("subscriber-2", "camera/main/video");
        second.latency_ms = Some(1400);

        assert!(controller.observe_report(room("live_123"), first).is_some());
        assert!(controller
            .observe_report(room("live_123"), second)
            .is_none());
    }

    #[test]
    fn adaptation_throttle_is_isolated_per_publisher() {
        let mut controller = QoeController::default();
        let mut first = report("subscriber-1", "camera/main/video");
        first.latency_ms = Some(1400);
        let mut second = report("subscriber-2", "camera/main/video");
        second.publisher_id = Some("publisher-2".to_string());
        second.latency_ms = Some(1400);

        let first_suggestion = controller
            .observe_report(room("live_123"), first)
            .expect("first publisher should trigger");
        let second_suggestion = controller
            .observe_report(room("live_123"), second)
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
        mismatched.publisher_id = Some("publisher-2".to_string());
        let event = serde_json::json!({
            "type": "subscriber.qoe.report",
            "session_id": mismatched.session_id,
            "publisher_id": mismatched.publisher_id,
            "track": mismatched.track,
            "receive_kbps": mismatched.receive_kbps,
            "decode_fps": mismatched.decode_fps,
            "paint_fps": mismatched.paint_fps,
            "decode_errors": mismatched.decode_errors,
            "waiting_for_keyframe": mismatched.waiting_for_keyframe,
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
