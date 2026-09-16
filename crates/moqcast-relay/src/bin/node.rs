use axum::{
    extract::State,
    http::{HeaderValue, Method},
    routing::get,
    Json, Router,
};
use clap::Parser;
use moqcast_core::{verify_media_token, Namespace, ObjectPriority, SessionRole, TrackName};
use moqcast_relay::RelayCatalog;
use moqcast_transport::{
    moqt::{self, Request},
    MediaObject,
};
use std::{
    collections::{HashMap, VecDeque},
    env, fs,
    io::{self, Write},
    net::SocketAddr,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{
    net::TcpListener,
    sync::{Mutex, Notify},
    time::timeout,
};
use tower_http::cors::CorsLayer;
use tracing::{error, info, warn};
use tracing_subscriber::fmt::writer::MakeWriter;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};
use wtransport::{
    config::QuicTransportConfig,
    tls::{Identity, Sha256DigestFmt},
    Endpoint, ServerConfig,
};

const SUBSCRIBER_QUEUE_MAX_OBJECTS: usize = 16;
const SUBSCRIBER_QUEUE_MAX_BYTES: usize = 1024 * 1024;
const SUBSCRIBER_QUEUE_MAX_VIDEO_DELTAS: usize = 6;
const SUBSCRIBER_VIDEO_DELTA_MAX_AGE: Duration = Duration::from_millis(250);
// A public Internet path can legitimately take multiple seconds from relay
// fanout to the browser. Keep this bounded for real stalls, but leave enough
// time for normal QUIC flow-control progress before resetting a live stream.
const SUBSCRIBER_STREAM_WRITE_TIMEOUT: Duration = Duration::from_secs(5);
const SUBSCRIBER_STREAM_RESET_CODE: u32 = 0x4d43;
const SUBSCRIBER_SLOW_STRIKE_LIMIT: u32 = 12;
const SUBSCRIBER_SLOW_STRIKE_WINDOW: Duration = Duration::from_secs(10);

fn wall_clock_timestamp_us() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as u64
}

#[derive(Debug, Parser)]
#[command(name = "moqcast-relay-node")]
struct Args {
    #[arg(long, env = "MOQCAST_RELAY_ADDR", default_value = "127.0.0.1:4443")]
    addr: SocketAddr,

    #[arg(
        long,
        env = "MOQCAST_RELAY_STATS_ADDR",
        default_value = "127.0.0.1:4444"
    )]
    stats_addr: SocketAddr,

    #[arg(
        long,
        env = "MOQCAST_RELAY_CERT_PEM",
        default_value = "dev-certs/moqcast-relay.cert.pem"
    )]
    cert_pem: PathBuf,

    #[arg(
        long,
        env = "MOQCAST_RELAY_KEY_PEM",
        default_value = "dev-certs/moqcast-relay.key.pem"
    )]
    key_pem: PathBuf,

    #[arg(
        long,
        env = "MOQCAST_WEB_ORIGIN",
        default_value = "https://127.0.0.1:5173"
    )]
    web_origin: String,

    /// Must match `MOQCAST_MEDIA_TOKEN_SECRET` on Signaling. When set, Relay
    /// accepts only signed, non-expired `mct1` tokens.
    #[arg(long, env = "MOQCAST_MEDIA_TOKEN_SECRET")]
    media_token_secret: Option<String>,
}

#[derive(Clone)]
struct DailyLogMakeWriter {
    dir: PathBuf,
    service: String,
}

struct DailyLogWriter {
    path: PathBuf,
    file: Option<fs::File>,
}

impl DailyLogMakeWriter {
    fn new(dir: PathBuf, service: &str) -> Self {
        Self {
            dir,
            service: service.to_owned(),
        }
    }
}

impl<'a> MakeWriter<'a> for DailyLogMakeWriter {
    type Writer = DailyLogWriter;

    fn make_writer(&'a self) -> Self::Writer {
        let date = time::OffsetDateTime::now_utc().date();
        let file_name = format!(
            "{}.log.{:04}-{:02}-{:02}",
            self.service,
            date.year(),
            u8::from(date.month()),
            date.day()
        );
        DailyLogWriter {
            path: self.dir.join(file_name),
            file: None,
        }
    }
}

impl DailyLogWriter {
    fn file(&mut self) -> io::Result<&mut fs::File> {
        if self.file.is_none() {
            self.file = Some(
                fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&self.path)?,
            );
        }
        Ok(self.file.as_mut().expect("daily log file is initialized"))
    }
}

impl Write for DailyLogWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.file()?.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file()?.flush()
    }
}

fn init_logging(service: &str, default_filter: &str) -> anyhow::Result<()> {
    let env_filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(default_filter));
    let stdout_layer = tracing_subscriber::fmt::layer();

    if let Some(log_dir) = env::var_os("MOQCAST_LOG_DIR") {
        fs::create_dir_all(&log_dir)?;
        let file_writer = DailyLogMakeWriter::new(PathBuf::from(log_dir), service);
        let file_layer = tracing_subscriber::fmt::layer()
            .with_ansi(false)
            .with_writer(file_writer);

        tracing_subscriber::registry()
            .with(env_filter)
            .with(stdout_layer)
            .with(file_layer)
            .init();
    } else {
        tracing_subscriber::registry()
            .with(env_filter)
            .with(stdout_layer)
            .init();
    }

    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    init_logging("relay", "moqcast_relay=info")?;

    let args = Args::parse();
    let identity = load_or_generate_identity(&args.cert_pem, &args.key_pem).await?;
    let certificate = identity
        .certificate_chain()
        .as_slice()
        .first()
        .ok_or_else(|| anyhow::anyhow!("relay identity has no certificate"))?;
    let digest = certificate.hash();

    info!(
        sha256_bytes = ?digest.as_ref(),
        sha256_dotted_hex = %digest.fmt(Sha256DigestFmt::DottedHex),
        "MoqCast relay certificate"
    );

    let mut transport_config = QuicTransportConfig::default();
    transport_config.max_concurrent_uni_streams(1024u32.into());
    transport_config.max_concurrent_bidi_streams(256u32.into());
    let config = ServerConfig::builder()
        .with_bind_address(args.addr)
        .with_custom_transport(identity, transport_config)
        .build();
    let endpoint = Endpoint::server(config)?;
    let state = Arc::new(RelayState::default());
    let media_token_secret = args.media_token_secret.clone();
    tokio::spawn(run_stats_server(
        args.stats_addr,
        args.web_origin.clone(),
        Arc::clone(&state),
    ));

    info!(
        "MoqCast relay WebTransport server listening on https://{}",
        args.addr
    );
    info!(
        "MoqCast relay stats server listening on http://{}",
        args.stats_addr
    );

    loop {
        let incoming_session = endpoint.accept().await;
        let state = Arc::clone(&state);
        let media_token_secret = media_token_secret.clone();
        tokio::spawn(async move {
            match incoming_session.await {
                Ok(request) => {
                    let session = match SessionParams::parse(
                        request.path(),
                        media_token_secret.as_deref(),
                    ) {
                        Ok(session) => session,
                        Err(error) => {
                            warn!(%error, path = request.path(), "rejecting WebTransport session");
                            return;
                        }
                    };
                    match request.accept().await {
                        Ok(connection) => {
                            info!(remote = %connection.remote_address(), ?session, "accepted WebTransport session");
                            if let Err(error) = handle_connection(connection, state, session).await
                            {
                                error!(%error, "connection handler failed");
                            }
                        }
                        Err(error) => warn!(%error, "failed to accept WebTransport request"),
                    }
                }
                Err(error) => warn!(%error, "failed incoming WebTransport session"),
            }
        });
    }
}

#[derive(Debug)]
struct SessionParams {
    token: VerifiedMediaToken,
}

#[derive(Debug, Clone)]
struct VerifiedMediaToken {
    role: SessionRole,
    namespace: Namespace,
}

#[derive(Default)]
struct RelayState {
    catalog: Mutex<RelayCatalog>,
    subscribers: Mutex<HashMap<u64, SubscriberHandle>>,
    next_subscriber_id: Mutex<u64>,
    /// A namespace may have one active publisher. Different rooms and
    /// publishers are independent and can ingest concurrently.
    active_publisher_namespaces: Mutex<std::collections::HashSet<String>>,
    stats: Mutex<RelayStats>,
}

#[derive(Default, Clone, serde::Serialize)]
struct RelayStats {
    publisher_connections: u64,
    subscriber_connections: u64,
    active_publishers: u64,
    active_subscribers: u64,
    ingested_objects: u64,
    ingested_bytes: u64,
    fanout_objects: u64,
    fanout_bytes: u64,
    replay_objects: u64,
    replay_bytes: u64,
    dropped_subscribers: u64,
    queued_fanout_objects: u64,
    subscriber_queue_dropped_delta: u64,
    subscriber_queue_dropped_non_delta: u64,
    slow_subscribers: u64,
    slow_subscriber_disconnects: u64,
    ingested_datagram_objects: u64,
    ingested_datagram_bytes: u64,
    fanout_datagram_objects: u64,
    fanout_datagram_send_failures: u64,
    fanout_stream_objects: u64,
    tracks: HashMap<String, RelayTrackStats>,
}

#[derive(Default, Clone, serde::Serialize)]
struct RelayTrackStats {
    namespace: String,
    track: String,
    ingested_objects: u64,
    ingested_bytes: u64,
    fanout_objects: u64,
    fanout_bytes: u64,
    queued_fanout_objects: u64,
    subscriber_queue_dropped_delta: u64,
    subscriber_queue_dropped_non_delta: u64,
    slow_subscribers: u64,
    ingested_datagram_objects: u64,
    ingested_datagram_bytes: u64,
    fanout_datagram_objects: u64,
    fanout_datagram_send_failures: u64,
    fanout_stream_objects: u64,
}

#[derive(Clone)]
struct SubscriberHandle {
    queue: Arc<SubscriberQueue>,
    namespace: Namespace,
    track: TrackName,
    track_alias: u64,
    connected_at: Instant,
}

struct SubscriberQueue {
    inner: Mutex<SubscriberQueueInner>,
    notify: Notify,
}

#[derive(Default)]
struct SubscriberQueueInner {
    frames: VecDeque<QueuedFrame>,
    bytes: usize,
    closed: bool,
    slow_strikes: u32,
    first_slow_strike_at: Option<Instant>,
    queued_objects: u64,
    dropped_delta: u64,
    dropped_non_delta: u64,
    slow_events: u64,
}

#[derive(Clone)]
struct QueuedFrame {
    frame: Arc<[u8]>,
    priority: ObjectPriority,
    datagram: bool,
    enqueued_at: Instant,
}

#[derive(Debug, Default, Clone, Copy)]
struct QueuePushResult {
    queued: bool,
    dropped_delta: u64,
    dropped_non_delta: u64,
    marked_slow: bool,
    disconnect: bool,
}

impl SubscriberQueue {
    fn new() -> Self {
        Self {
            inner: Mutex::new(SubscriberQueueInner::default()),
            notify: Notify::new(),
        }
    }

    async fn push(
        &self,
        frame: Arc<[u8]>,
        priority: ObjectPriority,
        datagram: bool,
    ) -> QueuePushResult {
        let mut inner = self.inner.lock().await;
        let mut result = QueuePushResult::default();
        if inner.closed {
            result.marked_slow = true;
            result.disconnect = true;
            inner.slow_events += 1;
            if priority == ObjectPriority::VideoDelta {
                result.dropped_delta += 1;
                inner.dropped_delta += 1;
            } else {
                result.dropped_non_delta += 1;
                inner.dropped_non_delta += 1;
            }
            return result;
        }

        let now = Instant::now();
        let expired = remove_expired_delta(&mut inner, now);
        result.dropped_delta += expired;
        inner.dropped_delta += expired;

        if priority == ObjectPriority::VideoKeyframe {
            // A new keyframe starts a decodable GOP. Do not let deltas from an
            // older GOP sit in front of it and consume the live latency budget.
            // Those deltas are intentionally superseded by this keyframe.
            let stale = remove_all_video_deltas(&mut inner);
            result.dropped_delta += stale;
            inner.dropped_delta += stale;
        } else if priority == ObjectPriority::VideoDelta {
            while queued_video_delta_count(&inner) >= SUBSCRIBER_QUEUE_MAX_VIDEO_DELTAS {
                if remove_oldest_delta(&mut inner) {
                    result.dropped_delta += 1;
                    inner.dropped_delta += 1;
                } else {
                    break;
                }
            }
        }

        while queue_exceeds_limits(&inner, frame.len()) {
            if remove_oldest_delta(&mut inner) {
                result.dropped_delta += 1;
                inner.dropped_delta += 1;
            } else {
                break;
            }
        }

        if queue_exceeds_limits(&inner, frame.len()) {
            result.marked_slow = true;
            inner.slow_events += 1;
            result.disconnect = record_slow_strike(&mut inner);
            if priority == ObjectPriority::VideoDelta {
                result.dropped_delta += 1;
                inner.dropped_delta += 1;
            } else {
                result.dropped_non_delta += 1;
                inner.dropped_non_delta += 1;
            }
            return result;
        }

        inner.bytes += frame.len();
        inner.frames.push_back(QueuedFrame {
            frame,
            priority,
            datagram,
            enqueued_at: now,
        });
        inner.queued_objects += 1;
        result.queued = true;
        drop(inner);
        self.notify.notify_one();
        result
    }

    async fn pop(&self) -> Option<QueuedFrame> {
        loop {
            if let Some(frame) = self.try_pop().await {
                return Some(frame);
            }
            if self.is_closed().await {
                return None;
            }
            self.notify.notified().await;
        }
    }

    async fn try_pop(&self) -> Option<QueuedFrame> {
        let mut inner = self.inner.lock().await;
        let expired = remove_expired_delta(&mut inner, Instant::now());
        inner.dropped_delta += expired;
        let frame = inner.frames.pop_front()?;
        inner.bytes = inner.bytes.saturating_sub(frame.frame.len());
        Some(frame)
    }

    async fn close(&self) {
        let mut inner = self.inner.lock().await;
        inner.closed = true;
        inner.frames.clear();
        inner.bytes = 0;
        drop(inner);
        self.notify.notify_waiters();
    }

    async fn drop_all_video_deltas(&self) -> u64 {
        let mut inner = self.inner.lock().await;
        let dropped = remove_all_video_deltas(&mut inner);
        inner.dropped_delta += dropped;
        dropped
    }

    async fn record_dropped_object(&self, priority: ObjectPriority) -> (u64, u64) {
        let mut inner = self.inner.lock().await;
        if priority == ObjectPriority::VideoDelta {
            inner.dropped_delta += 1;
            (1, 0)
        } else {
            inner.dropped_non_delta += 1;
            (0, 1)
        }
    }

    async fn is_closed(&self) -> bool {
        self.inner.lock().await.closed
    }

    async fn snapshot(&self) -> SubscriberQueueSnapshot {
        let inner = self.inner.lock().await;
        SubscriberQueueSnapshot {
            queued_objects: inner.frames.len(),
            queued_bytes: inner.bytes,
            slow_strikes: inner.slow_strikes,
            total_queued_objects: inner.queued_objects,
            dropped_delta: inner.dropped_delta,
            dropped_non_delta: inner.dropped_non_delta,
            slow_events: inner.slow_events,
            closed: inner.closed,
        }
    }
}

#[derive(serde::Serialize)]
struct SubscriberQueueSnapshot {
    queued_objects: usize,
    queued_bytes: usize,
    slow_strikes: u32,
    total_queued_objects: u64,
    dropped_delta: u64,
    dropped_non_delta: u64,
    slow_events: u64,
    closed: bool,
}

fn queue_exceeds_limits(inner: &SubscriberQueueInner, incoming_bytes: usize) -> bool {
    inner.frames.len() >= SUBSCRIBER_QUEUE_MAX_OBJECTS
        || inner.bytes.saturating_add(incoming_bytes) > SUBSCRIBER_QUEUE_MAX_BYTES
}

fn remove_oldest_delta(inner: &mut SubscriberQueueInner) -> bool {
    let Some(index) = inner
        .frames
        .iter()
        .position(|frame| frame.priority == ObjectPriority::VideoDelta)
    else {
        return false;
    };
    if let Some(removed) = inner.frames.remove(index) {
        inner.bytes = inner.bytes.saturating_sub(removed.frame.len());
        return true;
    }
    false
}

fn remove_all_video_deltas(inner: &mut SubscriberQueueInner) -> u64 {
    let mut removed_count = 0;
    let mut index = 0;
    while index < inner.frames.len() {
        if inner.frames[index].priority == ObjectPriority::VideoDelta {
            if let Some(removed) = inner.frames.remove(index) {
                inner.bytes = inner.bytes.saturating_sub(removed.frame.len());
                removed_count += 1;
            }
        } else {
            index += 1;
        }
    }
    removed_count
}

fn queued_video_delta_count(inner: &SubscriberQueueInner) -> usize {
    inner
        .frames
        .iter()
        .filter(|frame| frame.priority == ObjectPriority::VideoDelta)
        .count()
}

fn remove_expired_delta(inner: &mut SubscriberQueueInner, now: Instant) -> u64 {
    let mut removed_count = 0;
    let mut index = 0;
    while index < inner.frames.len() {
        let expired = inner.frames[index].priority == ObjectPriority::VideoDelta
            && now.duration_since(inner.frames[index].enqueued_at)
                >= SUBSCRIBER_VIDEO_DELTA_MAX_AGE;
        if expired {
            if let Some(removed) = inner.frames.remove(index) {
                inner.bytes = inner.bytes.saturating_sub(removed.frame.len());
                removed_count += 1;
            }
        } else {
            index += 1;
        }
    }
    removed_count
}

fn record_slow_strike(inner: &mut SubscriberQueueInner) -> bool {
    let now = Instant::now();
    match inner.first_slow_strike_at {
        Some(first) if now.duration_since(first) <= SUBSCRIBER_SLOW_STRIKE_WINDOW => {
            inner.slow_strikes += 1;
        }
        _ => {
            inner.first_slow_strike_at = Some(now);
            inner.slow_strikes = 1;
        }
    }
    inner.slow_strikes >= SUBSCRIBER_SLOW_STRIKE_LIMIT
}

#[derive(serde::Serialize)]
struct RelayStatsResponse {
    publisher_connections: u64,
    subscriber_connections: u64,
    active_publishers: u64,
    active_subscribers: u64,
    ingested_objects: u64,
    ingested_bytes: u64,
    fanout_objects: u64,
    fanout_bytes: u64,
    replay_objects: u64,
    replay_bytes: u64,
    dropped_subscribers: u64,
    queued_fanout_objects: u64,
    subscriber_queue_dropped_delta: u64,
    subscriber_queue_dropped_non_delta: u64,
    slow_subscribers: u64,
    slow_subscriber_disconnects: u64,
    ingested_datagram_objects: u64,
    ingested_datagram_bytes: u64,
    fanout_datagram_objects: u64,
    fanout_datagram_send_failures: u64,
    fanout_stream_objects: u64,
    replay_groups: Vec<moqcast_relay::ReplayGroupStats>,
    track_stats: Vec<RelayTrackStats>,
    subscriber_stats: Vec<SubscriberStatsResponse>,
}

#[derive(serde::Serialize)]
struct SubscriberStatsResponse {
    subscriber_id: u64,
    namespace: String,
    track: String,
    connected_seconds: u64,
    queued_objects: usize,
    queued_bytes: usize,
    slow_strikes: u32,
    total_queued_objects: u64,
    dropped_delta: u64,
    dropped_non_delta: u64,
    slow_events: u64,
    closed: bool,
}

async fn run_stats_server(addr: SocketAddr, web_origin: String, state: Arc<RelayState>) {
    let cors = match web_origin.parse::<HeaderValue>() {
        Ok(origin) => Some(
            CorsLayer::new()
                .allow_origin(origin)
                .allow_methods([Method::GET])
                .allow_headers(tower_http::cors::Any),
        ),
        Err(error) => {
            error!(%error, %web_origin, "invalid stats CORS origin");
            None
        }
    };
    let app = Router::new()
        .route("/healthz", get(healthz_handler))
        .route("/stats", get(stats_handler))
        .with_state(state);
    let app = if let Some(cors) = cors {
        app.layer(cors)
    } else {
        app
    };
    match TcpListener::bind(addr).await {
        Ok(listener) => {
            if let Err(error) = axum::serve(listener, app).await {
                error!(%error, "relay stats server failed");
            }
        }
        Err(error) => error!(%error, %addr, "failed to bind relay stats server"),
    }
}

async fn healthz_handler() -> &'static str {
    "ok"
}

async fn stats_handler(State(state): State<Arc<RelayState>>) -> Json<RelayStatsResponse> {
    let stats = state.stats.lock().await.clone();
    let replay_groups = state.catalog.lock().await.replay_group_stats();
    let subscribers = state.subscribers.lock().await.clone();
    let mut subscriber_stats = Vec::with_capacity(subscribers.len());
    for (subscriber_id, subscriber) in subscribers {
        let snapshot = subscriber.queue.snapshot().await;
        subscriber_stats.push(SubscriberStatsResponse {
            subscriber_id,
            namespace: subscriber.namespace.as_moq_path(),
            track: subscriber.track.0.clone(),
            connected_seconds: subscriber.connected_at.elapsed().as_secs(),
            queued_objects: snapshot.queued_objects,
            queued_bytes: snapshot.queued_bytes,
            slow_strikes: snapshot.slow_strikes,
            total_queued_objects: snapshot.total_queued_objects,
            dropped_delta: snapshot.dropped_delta,
            dropped_non_delta: snapshot.dropped_non_delta,
            slow_events: snapshot.slow_events,
            closed: snapshot.closed,
        });
    }
    subscriber_stats.sort_by_key(|subscriber| subscriber.subscriber_id);
    let mut track_stats = stats.tracks.values().cloned().collect::<Vec<_>>();
    track_stats.sort_by(|left, right| {
        (&left.namespace, &left.track).cmp(&(&right.namespace, &right.track))
    });
    Json(RelayStatsResponse {
        publisher_connections: stats.publisher_connections,
        subscriber_connections: stats.subscriber_connections,
        active_publishers: stats.active_publishers,
        active_subscribers: stats.active_subscribers,
        ingested_objects: stats.ingested_objects,
        ingested_bytes: stats.ingested_bytes,
        fanout_objects: stats.fanout_objects,
        fanout_bytes: stats.fanout_bytes,
        replay_objects: stats.replay_objects,
        replay_bytes: stats.replay_bytes,
        dropped_subscribers: stats.dropped_subscribers,
        queued_fanout_objects: stats.queued_fanout_objects,
        subscriber_queue_dropped_delta: stats.subscriber_queue_dropped_delta,
        subscriber_queue_dropped_non_delta: stats.subscriber_queue_dropped_non_delta,
        slow_subscribers: stats.slow_subscribers,
        slow_subscriber_disconnects: stats.slow_subscriber_disconnects,
        ingested_datagram_objects: stats.ingested_datagram_objects,
        ingested_datagram_bytes: stats.ingested_datagram_bytes,
        fanout_datagram_objects: stats.fanout_datagram_objects,
        fanout_datagram_send_failures: stats.fanout_datagram_send_failures,
        fanout_stream_objects: stats.fanout_stream_objects,
        replay_groups,
        track_stats,
        subscriber_stats,
    })
}

impl SessionParams {
    fn parse(path: &str, token_secret: Option<&str>) -> anyhow::Result<Self> {
        let query = path.split_once('?').map(|(_, query)| query).unwrap_or("");
        let params = query_params(query);
        let token = params
            .get("token")
            .ok_or_else(|| anyhow::anyhow!("missing media token"))?;
        let claims = verify_media_token(token, token_secret)
            .map_err(|error| anyhow::anyhow!("media token rejected: {error}"))?;
        let token = VerifiedMediaToken {
            role: claims.role,
            namespace: claims.namespace(),
        };

        if params.get("role").map(String::as_str) == Some("subscriber") {
            if !matches!(token.role, SessionRole::Subscriber) {
                return Err(anyhow::anyhow!(
                    "subscriber connection requires subscriber token"
                ));
            }
        } else {
            if !matches!(token.role, SessionRole::Publisher) {
                return Err(anyhow::anyhow!(
                    "publisher connection requires publisher token"
                ));
            }
        }

        Ok(Self { token })
    }
}

fn query_params(query: &str) -> HashMap<String, String> {
    query
        .split('&')
        .filter(|part| !part.is_empty())
        .filter_map(|part| {
            let (key, value) = part.split_once('=').unwrap_or((part, ""));
            Some((percent_decode(key), percent_decode(value)))
        })
        .collect()
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut output = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' && index + 2 < bytes.len() {
            if let Ok(value) = u8::from_str_radix(&input[index + 1..index + 3], 16) {
                output.push(value);
                index += 3;
                continue;
            }
        }
        output.push(if bytes[index] == b'+' {
            b' '
        } else {
            bytes[index]
        });
        index += 1;
    }
    String::from_utf8_lossy(&output).into_owned()
}

async fn handle_connection(
    connection: wtransport::Connection,
    state: Arc<RelayState>,
    session: SessionParams,
) -> anyhow::Result<()> {
    // draft-18 requires each peer to keep one unidirectional control stream
    // open for the whole MOQT session.  Complete this before accepting
    // request or object streams so the incoming uni-stream dispatcher knows
    // its first stream is control rather than a subgroup.
    let control_streams = establish_moqt_session(&connection).await?;
    if matches!(session.token.role, SessionRole::Subscriber) {
        return handle_subscriber(connection, state, session.token.namespace, control_streams)
            .await;
    }

    let namespace = session.token.namespace;
    {
        let mut stats = state.stats.lock().await;
        stats.publisher_connections += 1;
    }
    if !try_acquire_publisher(&state, &namespace).await {
        warn!(namespace = %namespace.as_moq_path(), "rejecting duplicate publisher for namespace");
        return Err(anyhow::anyhow!(
            "relay already has an active publisher for this namespace"
        ));
    }

    {
        let mut stats = state.stats.lock().await;
        stats.active_publishers += 1;
    }

    let result = handle_publisher_connection(
        connection,
        Arc::clone(&state),
        namespace.clone(),
        control_streams,
    )
    .await;

    {
        let mut stats = state.stats.lock().await;
        stats.active_publishers = stats.active_publishers.saturating_sub(1);
    }
    let cleared = state.catalog.lock().await.clear_namespace(&namespace);
    release_publisher(&state, &namespace).await;
    info!(namespace = %namespace.as_moq_path(), cleared, "publisher disconnected; cleared replay groups");
    result
}

async fn try_acquire_publisher(state: &RelayState, namespace: &Namespace) -> bool {
    state
        .active_publisher_namespaces
        .lock()
        .await
        .insert(namespace.as_moq_path())
}

async fn release_publisher(state: &RelayState, namespace: &Namespace) {
    state
        .active_publisher_namespaces
        .lock()
        .await
        .remove(&namespace.as_moq_path());
}

async fn handle_publisher_connection(
    connection: wtransport::Connection,
    state: Arc<RelayState>,
    namespace: Namespace,
    _control_streams: MoqtControlStreams,
) -> anyhow::Result<()> {
    let (mut response, mut request_stream) = connection.accept_bi().await?;
    let (kind, request) = read_request(&mut request_stream).await?;
    let mut request_ids = std::collections::HashSet::new();
    if kind != moqt::PUBLISH {
        response
            .write_all(&moqt::encode_request_error(&moqt::RequestError {
                code: moqt::REQUEST_ERROR_NOT_SUPPORTED,
                retry_interval: 0,
                reason: "publisher sessions require PUBLISH".into(),
            })?)
            .await?;
        response.finish().await?;
        anyhow::bail!("publisher opened non-PUBLISH request stream");
    }
    if request.namespace != namespace {
        response
            .write_all(&moqt::encode_request_error(&moqt::RequestError {
                code: moqt::REQUEST_ERROR_UNAUTHORIZED,
                retry_interval: 0,
                reason: "PUBLISH namespace does not match authenticated token".into(),
            })?)
            .await?;
        response.finish().await?;
        anyhow::bail!("PUBLISH namespace does not match the authenticated token");
    }
    let track_alias = request
        .track_alias
        .ok_or_else(|| anyhow::anyhow!("PUBLISH has no alias"))?;
    if request.request_id & 1 != 0 {
        response
            .write_all(&moqt::encode_request_error(&moqt::RequestError {
                code: moqt::REQUEST_ERROR_NOT_SUPPORTED,
                retry_interval: 0,
                reason: "client request IDs must be even".into(),
            })?)
            .await?;
        response.finish().await?;
        anyhow::bail!("invalid PUBLISH request ID");
    }
    if !request_ids.insert(request.request_id) {
        anyhow::bail!("duplicate MOQT request ID {}", request.request_id);
    }
    if request
        .parameters
        .iter()
        .any(|parameter| parameter.kind != 0x03)
        || !request.track_properties.is_empty()
    {
        response
            .write_all(&moqt::encode_request_error(&moqt::RequestError {
                code: moqt::REQUEST_ERROR_NOT_SUPPORTED,
                retry_interval: 0,
                reason: "PUBLISH parameters or Track Properties are not supported".into(),
            })?)
            .await?;
        response.finish().await?;
        anyhow::bail!("unsupported PUBLISH options");
    }
    let aliases = Arc::new(Mutex::new(HashMap::from([(
        track_alias,
        request.track.clone(),
    )])));
    response.write_all(&moqt::encode_publish_ok()?).await?;
    response.finish().await?;
    let publish_request = tokio::spawn(wait_for_publish_done(request_stream));
    info!(namespace = %namespace.as_moq_path(), track = %request.track.0, track_alias, "accepted MOQT PUBLISH");

    let controls = connection.clone();
    let control_aliases = Arc::clone(&aliases);
    let control_request_ids = Arc::new(Mutex::new(request_ids));
    let control_namespace = namespace.clone();
    tokio::spawn(async move {
        while let Ok((mut response, mut request_stream)) = controls.accept_bi().await {
            let Ok((kind, request)) = read_request(&mut request_stream).await else {
                continue;
            };
            let Some(alias) = (kind == moqt::PUBLISH)
                .then_some(request.track_alias)
                .flatten()
            else {
                let _ = response
                    .write_all(
                        &moqt::encode_request_error(&moqt::RequestError {
                            code: moqt::REQUEST_ERROR_NOT_SUPPORTED,
                            retry_interval: 0,
                            reason: "publisher sessions accept PUBLISH only".into(),
                        })
                        .unwrap_or_default(),
                    )
                    .await;
                let _ = response.finish().await;
                continue;
            };
            if request.request_id & 1 != 0
                || !control_request_ids.lock().await.insert(request.request_id)
            {
                let _ = response
                    .write_all(
                        &moqt::encode_request_error(&moqt::RequestError {
                            code: moqt::REQUEST_ERROR_NOT_SUPPORTED,
                            retry_interval: 0,
                            reason: "invalid or duplicate client request ID".into(),
                        })
                        .unwrap_or_default(),
                    )
                    .await;
                let _ = response.finish().await;
                continue;
            }
            if request.namespace != control_namespace {
                let _ = response
                    .write_all(
                        &moqt::encode_request_error(&moqt::RequestError {
                            code: moqt::REQUEST_ERROR_UNAUTHORIZED,
                            retry_interval: 0,
                            reason: "PUBLISH namespace does not match authenticated token".into(),
                        })
                        .unwrap_or_default(),
                    )
                    .await;
                let _ = response.finish().await;
                continue;
            }
            if request
                .parameters
                .iter()
                .any(|parameter| parameter.kind != 0x03)
                || !request.track_properties.is_empty()
            {
                let _ = response
                    .write_all(
                        &moqt::encode_request_error(&moqt::RequestError {
                            code: moqt::REQUEST_ERROR_NOT_SUPPORTED,
                            retry_interval: 0,
                            reason: "PUBLISH parameters or Track Properties are not supported"
                                .into(),
                        })
                        .unwrap_or_default(),
                    )
                    .await;
                let _ = response.finish().await;
                continue;
            }
            if control_aliases.lock().await.contains_key(&alias) {
                let _ = response
                    .write_all(
                        &moqt::encode_request_error(&moqt::RequestError {
                            code: moqt::REQUEST_ERROR_NOT_SUPPORTED,
                            retry_interval: 0,
                            reason: "duplicate track alias".into(),
                        })
                        .unwrap_or_default(),
                    )
                    .await;
                let _ = response.finish().await;
                continue;
            }
            control_aliases
                .lock()
                .await
                .insert(alias, request.track.clone());
            if response
                .write_all(&moqt::encode_publish_ok().unwrap_or_default())
                .await
                .is_err()
            {
                break;
            }
            let _ = response.finish().await;
            info!(
                namespace = %control_namespace.as_moq_path(),
                track = %request.track.0,
                track_alias = alias,
                "accepted additional MOQT PUBLISH"
            );
            tokio::spawn(wait_for_publish_done(request_stream));
        }
    });
    // Receiving datagrams and unidirectional streams are independent.  Do
    // not use `select!`: a transient end in one direction must not cancel the
    // other half of an active PUBLISH subscription.
    let data_connection = connection.clone();
    let data_state = Arc::clone(&state);
    let data_namespace = namespace.clone();
    let data_aliases = Arc::clone(&aliases);
    let data = tokio::spawn(async move {
        handle_publisher_data_streams(data_connection, data_state, data_namespace, data_aliases)
            .await
    });
    let datagrams = handle_publisher_datagrams(connection, state, namespace, aliases).await;
    let _ = publish_request.await;
    data.abort();
    let _ = data.await;
    datagrams
}

async fn wait_for_publish_done(
    mut stream: wtransport::stream::RecvStream,
) -> Option<moqt::PublishDone> {
    loop {
        let message = read_control_message(&mut stream).await.ok()?;
        if let Ok(done) = moqt::decode_publish_done(&message) {
            return Some(done);
        }
    }
}

async fn handle_subscriber(
    connection: wtransport::Connection,
    state: Arc<RelayState>,
    namespace: Namespace,
    _control_streams: MoqtControlStreams,
) -> anyhow::Result<()> {
    let (mut response, mut request_stream) = connection.accept_bi().await?;
    let (kind, request) = read_request(&mut request_stream).await?;
    if kind != moqt::SUBSCRIBE {
        response
            .write_all(&moqt::encode_request_error(&moqt::RequestError {
                code: moqt::REQUEST_ERROR_NOT_SUPPORTED,
                retry_interval: 0,
                reason: "subscriber sessions require SUBSCRIBE".into(),
            })?)
            .await?;
        response.finish().await?;
        anyhow::bail!("subscriber opened non-SUBSCRIBE request stream");
    }
    if request.namespace != namespace {
        response
            .write_all(&moqt::encode_request_error(&moqt::RequestError {
                code: moqt::REQUEST_ERROR_UNAUTHORIZED,
                retry_interval: 0,
                reason: "SUBSCRIBE namespace does not match authenticated token".into(),
            })?)
            .await?;
        response.finish().await?;
        anyhow::bail!("SUBSCRIBE namespace does not match the authenticated token");
    }
    if request.request_id & 1 != 0 {
        response
            .write_all(&moqt::encode_request_error(&moqt::RequestError {
                code: moqt::REQUEST_ERROR_NOT_SUPPORTED,
                retry_interval: 0,
                reason: "client request IDs must be even".into(),
            })?)
            .await?;
        response.finish().await?;
        anyhow::bail!("invalid SUBSCRIBE request ID");
    }
    let track = request.track;
    if request
        .parameters
        .iter()
        .any(|parameter| parameter.kind != 0x03)
    {
        response
            .write_all(&moqt::encode_request_error(&moqt::RequestError {
                code: moqt::REQUEST_ERROR_NOT_SUPPORTED,
                retry_interval: 0,
                reason: "SUBSCRIBE parameters are not supported".into(),
            })?)
            .await?;
        response.finish().await?;
        anyhow::bail!("unsupported SUBSCRIBE parameters");
    }
    let track_alias = 1;
    response
        .write_all(&moqt::encode_subscribe_ok(track_alias)?)
        .await?;
    let queue = Arc::new(SubscriberQueue::new());
    let subscriber_id = {
        let mut next = state.next_subscriber_id.lock().await;
        let id = *next;
        *next += 1;
        id
    };
    state.subscribers.lock().await.insert(
        subscriber_id,
        SubscriberHandle {
            queue: Arc::clone(&queue),
            namespace: namespace.clone(),
            track: track.clone(),
            track_alias,
            connected_at: Instant::now(),
        },
    );
    info!(
        subscriber_id,
        track = %track.0,
        "Relay subscriber connected"
    );
    {
        let mut stats = state.stats.lock().await;
        stats.subscriber_connections += 1;
        stats.active_subscribers += 1;
    }

    // Historical objects are deliberately not sent as part of SUBSCRIBE.
    // Each subsequent bidi stream is dispatched by its first request message;
    // FETCH therefore cannot race with another accept_bi() consumer.
    let fetch_connection = connection.clone();
    let fetch_catalog = Arc::clone(&state);
    let fetch_namespace = namespace.clone();
    let fetch_track = track.clone();
    let fetch_request_ids = Arc::new(Mutex::new(std::collections::HashSet::from([
        request.request_id
    ])));
    let fetch_task = tokio::spawn(async move {
        while let Ok((mut response, mut request_stream)) = fetch_connection.accept_bi().await {
            let Ok(bytes) = read_all_stream(&mut request_stream).await else {
                continue;
            };
            match moqt::decode_fetch(&bytes) {
                Ok(fetch) => {
                    let request_id = match &fetch {
                        moqt::Fetch::Standalone { request_id, .. }
                        | moqt::Fetch::RelativeJoining { request_id, .. }
                        | moqt::Fetch::AbsoluteJoining { request_id, .. } => *request_id,
                    };
                    if request_id & 1 != 0 || !fetch_request_ids.lock().await.insert(request_id) {
                        let _ = send_fetch_error(
                            &mut response,
                            moqt::REQUEST_ERROR_NOT_SUPPORTED,
                            "invalid or duplicate client request ID",
                        )
                        .await;
                        continue;
                    }
                    let _ = handle_fetch_request(
                        &fetch_connection,
                        &fetch_catalog,
                        &fetch_namespace,
                        &fetch_track,
                        &mut response,
                        fetch,
                    )
                    .await;
                }
                Err(_) => {
                    let _ = response
                        .write_all(
                            &moqt::encode_request_error(&moqt::RequestError {
                                code: moqt::REQUEST_ERROR_NOT_SUPPORTED,
                                retry_interval: 0,
                                reason: "subscriber session accepts FETCH after SUBSCRIBE".into(),
                            })
                            .unwrap_or_default(),
                        )
                        .await;
                    let _ = response.finish().await;
                }
            }
        }
    });

    let mut sent_streams = 0_u64;
    let mut stream: Option<wtransport::stream::SendStream> = None;
    let mut waiting_for_keyframe = false;
    while let Some(queued) = queue.pop().await {
        if queued.datagram {
            if let Err(error) = connection.send_datagram(queued.frame.as_ref()) {
                warn!(subscriber_id, %error, "subscriber datagram send failed; dropping unreliable object");
                record_datagram_fanout_failure(&state, &namespace, &track).await;
                continue;
            }
        } else {
            if waiting_for_keyframe && queued.priority == ObjectPriority::VideoDelta {
                let (dropped_delta, dropped_non_delta) =
                    queue.record_dropped_object(queued.priority).await;
                record_subscriber_stream_recovery(
                    &state,
                    &namespace,
                    &track,
                    dropped_delta,
                    dropped_non_delta,
                    false,
                )
                .await;
                continue;
            }
            if queued.priority == ObjectPriority::VideoKeyframe {
                if let Some(mut previous_stream) = stream.take() {
                    // A keyframe starts a self-contained GOP. For live playback,
                    // bytes from the previous reliable stream are stale once the
                    // replacement GOP exists, so reset them instead of letting
                    // QUIC deliver old media ahead of the new keyframe.
                    let _ = previous_stream
                        .reset(wtransport::VarInt::from_u32(SUBSCRIBER_STREAM_RESET_CODE));
                }
                waiting_for_keyframe = false;
            }
            if stream.is_none() {
                stream = match connection.open_uni().await {
                    Ok(opening) => match opening.await {
                        Ok(stream) => {
                            sent_streams += 1;
                            Some(stream)
                        }
                        Err(error) => {
                            warn!(subscriber_id, %error, "subscriber stream open failed");
                            break;
                        }
                    },
                    Err(error) => {
                        warn!(subscriber_id, %error, "subscriber stream open failed");
                        break;
                    }
                };
            }
            let write_result = {
                let Some(active_stream) = stream.as_mut() else {
                    break;
                };
                timeout(
                    SUBSCRIBER_STREAM_WRITE_TIMEOUT,
                    active_stream.write_all(queued.frame.as_ref()),
                )
                .await
            };
            match write_result {
                Ok(Ok(())) => continue,
                Ok(Err(error)) => {
                    warn!(
                        subscriber_id,
                        %error,
                        "subscriber stream write failed; replacing media stream"
                    );
                }
                Err(_) => {
                    warn!(
                        subscriber_id,
                        timeout_ms = SUBSCRIBER_STREAM_WRITE_TIMEOUT.as_millis(),
                        "subscriber stream write exceeded live latency budget; resetting stale stream"
                    );
                }
            }
            if let Some(mut stale_stream) = stream.take() {
                let _ =
                    stale_stream.reset(wtransport::VarInt::from_u32(SUBSCRIBER_STREAM_RESET_CODE));
            }
            let mut dropped_delta = queue.drop_all_video_deltas().await;
            let (current_delta, dropped_non_delta) =
                queue.record_dropped_object(queued.priority).await;
            dropped_delta += current_delta;
            record_subscriber_stream_recovery(
                &state,
                &namespace,
                &track,
                dropped_delta,
                dropped_non_delta,
                true,
            )
            .await;
            waiting_for_keyframe = true;
            continue;
        }
    }
    if let Some(mut stream) = stream {
        let _ = stream.finish().await;
    }
    fetch_task.abort();
    let _ = fetch_task.await;

    // SUBSCRIBE's response direction remains open until the publisher has
    // stopped all data delivery.  This is the draft-18 PUBLISH_DONE
    // lifecycle; late-opening subgroup streams are accounted for by the
    // stream count.
    let _ = response
        .write_all(&moqt::encode_publish_done(&moqt::PublishDone {
            status_code: moqt::PUBLISH_DONE_TRACK_ENDED,
            stream_count: sent_streams,
            reason: "subscription ended".into(),
        })?)
        .await;
    let _ = response.finish().await;

    let removed = state
        .subscribers
        .lock()
        .await
        .remove(&subscriber_id)
        .is_some();
    queue.close().await;
    if removed {
        let mut stats = state.stats.lock().await;
        stats.active_subscribers = stats.active_subscribers.saturating_sub(1);
    }
    info!(subscriber_id, "Relay subscriber disconnected");
    Ok(())
}

async fn record_subscriber_stream_recovery(
    state: &Arc<RelayState>,
    namespace: &Namespace,
    track: &TrackName,
    dropped_delta: u64,
    dropped_non_delta: u64,
    slow_event: bool,
) {
    let mut stats = state.stats.lock().await;
    stats.subscriber_queue_dropped_delta += dropped_delta;
    stats.subscriber_queue_dropped_non_delta += dropped_non_delta;
    if slow_event {
        stats.slow_subscribers += 1;
    }
    let namespace_path = namespace.as_moq_path();
    let track_stats = stats
        .tracks
        .entry(format!("{namespace_path}/track/{}", track.0))
        .or_insert_with(|| RelayTrackStats {
            namespace: namespace_path,
            track: track.0.clone(),
            ..RelayTrackStats::default()
        });
    track_stats.subscriber_queue_dropped_delta += dropped_delta;
    track_stats.subscriber_queue_dropped_non_delta += dropped_non_delta;
    if slow_event {
        track_stats.slow_subscribers += 1;
    }
}

async fn record_datagram_fanout_failure(
    state: &Arc<RelayState>,
    namespace: &Namespace,
    track: &TrackName,
) {
    let mut stats = state.stats.lock().await;
    stats.fanout_datagram_send_failures += 1;
    let namespace = namespace.as_moq_path();
    let track_stats = stats
        .tracks
        .entry(format!("{namespace}/track/{}", track.0))
        .or_insert_with(|| RelayTrackStats {
            namespace,
            track: track.0.clone(),
            ..RelayTrackStats::default()
        });
    track_stats.fanout_datagram_send_failures += 1;
}

async fn handle_fetch_request(
    connection: &wtransport::Connection,
    state: &Arc<RelayState>,
    subscription_namespace: &Namespace,
    subscription_track: &TrackName,
    response: &mut wtransport::stream::SendStream,
    fetch: moqt::Fetch,
) -> anyhow::Result<()> {
    let (request_id, namespace, track, start, requested_end) = match fetch {
        moqt::Fetch::Standalone {
            request_id,
            namespace,
            track,
            start,
            end,
            parameters,
        } => {
            if parameters.iter().any(|parameter| parameter.kind != 0x03) {
                return send_fetch_error(
                    response,
                    moqt::REQUEST_ERROR_NOT_SUPPORTED,
                    "FETCH parameters are not supported",
                )
                .await;
            }
            (request_id, namespace, track, start, end)
        }
        moqt::Fetch::RelativeJoining {
            request_id,
            joining_request_id,
            joining_start_groups,
            parameters,
        } => {
            if parameters.iter().any(|parameter| parameter.kind != 0x03) {
                return send_fetch_error(
                    response,
                    moqt::REQUEST_ERROR_NOT_SUPPORTED,
                    "FETCH parameters are not supported",
                )
                .await;
            }
            if joining_request_id != 0 {
                return send_fetch_error(
                    response,
                    moqt::REQUEST_ERROR_INVALID_JOINING_REQUEST_ID,
                    "unknown joining subscription",
                )
                .await;
            }
            let latest = state
                .catalog
                .lock()
                .await
                .largest_location(subscription_namespace, subscription_track);
            let Some((group_id, object_id)) = latest else {
                return send_fetch_error(
                    response,
                    moqt::REQUEST_ERROR_INVALID_RANGE,
                    "track has no cached objects",
                )
                .await;
            };
            let start_group = group_id.saturating_sub(joining_start_groups);
            (
                request_id,
                subscription_namespace.clone(),
                subscription_track.clone(),
                moqt::Location {
                    group_id: start_group,
                    object_id: 0,
                },
                moqt::Location {
                    group_id,
                    object_id: object_id.saturating_add(1),
                },
            )
        }
        moqt::Fetch::AbsoluteJoining {
            request_id,
            joining_request_id,
            joining_start_group,
            parameters,
        } => {
            if parameters.iter().any(|parameter| parameter.kind != 0x03) {
                return send_fetch_error(
                    response,
                    moqt::REQUEST_ERROR_NOT_SUPPORTED,
                    "FETCH parameters are not supported",
                )
                .await;
            }
            if joining_request_id != 0 {
                return send_fetch_error(
                    response,
                    moqt::REQUEST_ERROR_INVALID_JOINING_REQUEST_ID,
                    "unknown joining subscription",
                )
                .await;
            }
            let latest = state
                .catalog
                .lock()
                .await
                .largest_location(subscription_namespace, subscription_track);
            let Some((group_id, object_id)) = latest else {
                return send_fetch_error(
                    response,
                    moqt::REQUEST_ERROR_INVALID_RANGE,
                    "track has no cached objects",
                )
                .await;
            };
            (
                request_id,
                subscription_namespace.clone(),
                subscription_track.clone(),
                moqt::Location {
                    group_id: joining_start_group,
                    object_id: 0,
                },
                moqt::Location {
                    group_id,
                    object_id: object_id.saturating_add(1),
                },
            )
        }
    };
    if namespace != *subscription_namespace || track != *subscription_track {
        return send_fetch_error(
            response,
            moqt::REQUEST_ERROR_UNAUTHORIZED,
            "FETCH track does not match subscription",
        )
        .await;
    }
    let (objects, largest) = {
        let catalog = state.catalog.lock().await;
        (
            catalog.fetch_range(
                &namespace,
                &track,
                (start.group_id, start.object_id),
                (requested_end.group_id, requested_end.object_id),
            ),
            catalog.largest_location(&namespace, &track),
        )
    };
    let Some((largest_group_id, largest_object_id)) = largest else {
        return send_fetch_error(
            response,
            moqt::REQUEST_ERROR_INVALID_RANGE,
            "track has no cached objects",
        )
        .await;
    };
    if start
        > (moqt::Location {
            group_id: largest_group_id,
            object_id: largest_object_id,
        })
    {
        return send_fetch_error(
            response,
            moqt::REQUEST_ERROR_INVALID_RANGE,
            "FETCH starts beyond available objects",
        )
        .await;
    }
    let end = moqt::FetchOk {
        end_of_track: false,
        end_group_id: requested_end.group_id.min(largest_group_id),
        end_object_id: if requested_end.group_id > largest_group_id
            || requested_end.object_id > largest_object_id.saturating_add(1)
        {
            largest_object_id.saturating_add(1)
        } else {
            requested_end.object_id
        },
    };
    response.write_all(&moqt::encode_fetch_ok(&end)?).await?;
    response.finish().await?;
    let fetched = objects
        .into_iter()
        .filter_map(|mut object| {
            object.header.timing.relay_fanout_timestamp_us = wall_clock_timestamp_us();
            object.to_subgroup(0).ok()
        })
        .collect::<Vec<_>>();
    let bytes = moqt::encode_fetch_stream(request_id, &fetched)?;
    let mut stream = connection.open_uni().await?.await?;
    stream.write_all(&bytes).await?;
    stream.finish().await?;
    Ok(())
}

async fn send_fetch_error(
    response: &mut wtransport::stream::SendStream,
    code: u64,
    reason: &str,
) -> anyhow::Result<()> {
    response
        .write_all(&moqt::encode_request_error(&moqt::RequestError {
            code,
            retry_interval: 0,
            reason: reason.into(),
        })?)
        .await?;
    response.finish().await?;
    Ok(())
}

struct MoqtControlStreams {
    _send: wtransport::stream::SendStream,
    _receive: wtransport::stream::RecvStream,
}

async fn establish_moqt_session(
    connection: &wtransport::Connection,
) -> anyhow::Result<MoqtControlStreams> {
    let mut control = connection.open_uni().await?.await?;
    control
        .write_all(&moqt::encode_setup(&moqt::Setup {
            implementation: "moqcast-relay/0.1".into(),
        })?)
        .await?;

    let mut peer_control = connection.accept_uni().await?;
    let setup = moqt::decode_setup(&read_setup_message(&mut peer_control).await?)?;
    info!(implementation = %setup.implementation, "completed peer MOQT SETUP");
    Ok(MoqtControlStreams {
        _send: control,
        _receive: peer_control,
    })
}

async fn read_setup_message(
    stream: &mut wtransport::stream::RecvStream,
) -> anyhow::Result<Vec<u8>> {
    let mut first = [0_u8; 1];
    stream.read_exact(&mut first).await?;
    let varint_len = 1_usize << (first[0] >> 6);
    let mut message = first.to_vec();
    if varint_len > 1 {
        let mut rest = vec![0_u8; varint_len - 1];
        stream.read_exact(&mut rest).await?;
        message.extend_from_slice(&rest);
    }
    let mut length = [0_u8; 2];
    stream.read_exact(&mut length).await?;
    let body_len = u16::from_be_bytes(length) as usize;
    message.extend_from_slice(&length);
    let mut body = vec![0_u8; body_len];
    stream.read_exact(&mut body).await?;
    message.extend_from_slice(&body);
    Ok(message)
}

async fn handle_publisher_data_streams(
    connection: wtransport::Connection,
    state: Arc<RelayState>,
    namespace: Namespace,
    aliases: Arc<Mutex<HashMap<u64, TrackName>>>,
) -> anyhow::Result<()> {
    let mut total_objects = 0_usize;
    let mut total_bytes = 0_usize;
    let mut last_log_at = Instant::now();
    let mut interval_objects = 0_usize;
    let mut interval_bytes = 0_usize;

    loop {
        let mut stream = match connection.accept_uni().await {
            Ok(stream) => stream,
            Err(error) => {
                info!(%error, "publisher uni stream accept ended");
                break;
            }
        };
        let mut buffer = Vec::new();
        let mut read_buffer = vec![0_u8; 16 * 1024];
        loop {
            let read = match stream.read(&mut read_buffer).await {
                Ok(Some(read)) => read,
                Ok(None) => break,
                Err(error) => {
                    warn!(%error, "failed to read publisher uni stream");
                    break;
                }
            };
            buffer.extend_from_slice(&read_buffer[..read]);
            loop {
                let (subgroup, consumed) = match moqt::decode_subgroup_prefix(&buffer) {
                    Ok(decoded) => decoded,
                    Err(moqcast_transport::TransportError::IncompleteFrame) => break,
                    Err(error) => {
                        warn!(%error, bytes = buffer.len(), "failed to decode publisher subgroup");
                        buffer.clear();
                        break;
                    }
                };
                buffer.drain(..consumed);
                let Some(track) = aliases.lock().await.get(&subgroup.track_alias).cloned() else {
                    warn!(
                        track_alias = subgroup.track_alias,
                        "dropping MOQT subgroup with unknown track alias"
                    );
                    continue;
                };
                let object = MediaObject::from_subgroup(track.clone(), subgroup)?;
                total_bytes += consumed;
                interval_bytes += consumed;
                ingest_and_broadcast_object(&state, &namespace, object, consumed).await;
                total_objects += 1;
                interval_objects += 1;
                if last_log_at.elapsed().as_secs_f32() >= 1.0 {
                    info!(
                        interval_objects,
                        interval_bytes,
                        total_objects,
                        total_bytes,
                        "ingested MOQT subgroup objects"
                    );
                    interval_objects = 0;
                    interval_bytes = 0;
                    last_log_at = Instant::now();
                }
            }
            if buffer.len() > 16 * 1024 * 1024 {
                warn!(
                    bytes = buffer.len(),
                    "publisher uni stream buffer exceeded limit"
                );
                break;
            }
        }
    }

    info!(total_objects, total_bytes, "MOQT PUBLISH connection closed");
    Ok(())
}

async fn handle_publisher_datagrams(
    connection: wtransport::Connection,
    state: Arc<RelayState>,
    namespace: Namespace,
    aliases: Arc<Mutex<HashMap<u64, TrackName>>>,
) -> anyhow::Result<()> {
    loop {
        let datagram = match connection.receive_datagram().await {
            Ok(datagram) => datagram,
            Err(error) => {
                info!(%error, "publisher datagram receive ended");
                break;
            }
        };
        let bytes = datagram.payload();
        let object_datagram = match moqt::decode_object_datagram(&bytes) {
            Ok(object_datagram) => object_datagram,
            Err(error) => {
                warn!(%error, bytes = bytes.len(), "dropping invalid publisher datagram");
                continue;
            }
        };
        let Some(track) = aliases
            .lock()
            .await
            .get(&object_datagram.track_alias)
            .cloned()
        else {
            warn!(
                track_alias = object_datagram.track_alias,
                "dropping MOQT datagram with unknown track alias"
            );
            continue;
        };
        let object = MediaObject::from_object_datagram(track, object_datagram)?;
        record_datagram_ingest(&state, &namespace, &object.header.track, bytes.len() as u64).await;
        ingest_and_broadcast_object(&state, &namespace, object, bytes.len()).await;
    }
    Ok(())
}

async fn ingest_and_broadcast_object(
    state: &Arc<RelayState>,
    namespace: &Namespace,
    object: MediaObject,
    object_len: usize,
) {
    let relay_ingest_timestamp_us = wall_clock_timestamp_us();
    let mut object = object;
    object.header.timing.relay_ingest_timestamp_us = relay_ingest_timestamp_us;
    {
        let mut stats = state.stats.lock().await;
        stats.ingested_bytes += object_len as u64;
        stats.ingested_objects += 1;
    }
    {
        let mut catalog = state.catalog.lock().await;
        catalog.ingest_object(namespace, object.clone());
    }
    record_track_ingest(state, namespace, &object.header.track, object_len as u64).await;
    broadcast_object(state, namespace, object).await;
}

async fn read_request(
    stream: &mut wtransport::stream::RecvStream,
) -> anyhow::Result<(u64, Request)> {
    let bytes = read_control_message(stream).await?;
    Ok(moqt::decode_request(&bytes)?)
}

/// Reads exactly one length-delimited MOQT control message.  A PUBLISH or
/// SUBSCRIBE request stream stays open after that first message, so waiting
/// for FIN here would incorrectly turn every established subscription into a
/// one-shot request.
async fn read_control_message(
    stream: &mut wtransport::stream::RecvStream,
) -> anyhow::Result<Vec<u8>> {
    let mut first = [0_u8; 1];
    stream.read_exact(&mut first).await?;
    let varint_len = 1_usize << (first[0] >> 6);
    let mut message = first.to_vec();
    if varint_len > 1 {
        let mut rest = vec![0_u8; varint_len - 1];
        stream.read_exact(&mut rest).await?;
        message.extend_from_slice(&rest);
    }
    let mut length = [0_u8; 2];
    stream.read_exact(&mut length).await?;
    let body_len = u16::from_be_bytes(length) as usize;
    message.extend_from_slice(&length);
    let mut body = vec![0_u8; body_len];
    stream.read_exact(&mut body).await?;
    message.extend_from_slice(&body);
    Ok(message)
}

async fn read_all_stream(stream: &mut wtransport::stream::RecvStream) -> anyhow::Result<Vec<u8>> {
    let mut output = Vec::new();
    let mut buffer = vec![0_u8; 16 * 1024];
    while let Some(read) = stream.read(&mut buffer).await? {
        output.extend_from_slice(&buffer[..read]);
        if output.len() > 16 * 1024 * 1024 {
            anyhow::bail!("MOQT stream is too large");
        }
    }
    Ok(output)
}

async fn record_track_ingest(
    state: &Arc<RelayState>,
    namespace: &Namespace,
    track: &TrackName,
    bytes: u64,
) {
    let mut stats = state.stats.lock().await;
    let namespace = namespace.as_moq_path();
    let track_stats = stats
        .tracks
        .entry(format!("{namespace}/track/{}", track.0))
        .or_insert_with(|| RelayTrackStats {
            namespace,
            track: track.0.clone(),
            ..RelayTrackStats::default()
        });
    track_stats.ingested_objects += 1;
    track_stats.ingested_bytes += bytes;
}

async fn record_datagram_ingest(
    state: &Arc<RelayState>,
    namespace: &Namespace,
    track: &TrackName,
    bytes: u64,
) {
    let mut stats = state.stats.lock().await;
    stats.ingested_datagram_objects += 1;
    stats.ingested_datagram_bytes += bytes;
    let namespace = namespace.as_moq_path();
    let track_stats = stats
        .tracks
        .entry(format!("{namespace}/track/{}", track.0))
        .or_insert_with(|| RelayTrackStats {
            namespace,
            track: track.0.clone(),
            ..RelayTrackStats::default()
        });
    track_stats.ingested_datagram_objects += 1;
    track_stats.ingested_datagram_bytes += bytes;
}

async fn broadcast_object(state: &Arc<RelayState>, namespace: &Namespace, mut object: MediaObject) {
    let subscribers = state.subscribers.lock().await.clone();
    let track = object.header.track.clone();
    let priority = object.header.priority;
    let mut delivered = 0_u64;
    let mut dropped_delta = 0_u64;
    let mut dropped_non_delta = 0_u64;
    let mut slow = 0_u64;
    let mut fanout_datagrams = 0_u64;
    let mut fanout_streams = 0_u64;
    let mut disconnects = Vec::new();

    for (subscriber_id, subscriber) in subscribers {
        if subscriber.namespace != *namespace {
            continue;
        }
        if subscriber.track != track {
            continue;
        }
        object.header.timing.relay_fanout_timestamp_us = wall_clock_timestamp_us();
        let frame_result =
            if object.header.payload_kind == moqcast_core::PayloadKind::EncodedAudioBatch {
                object
                    .to_object_datagram(subscriber.track_alias)
                    .and_then(|object| moqt::encode_object_datagram(&object))
                    .map(|frame| (frame, true))
            } else {
                object
                    .to_subgroup(subscriber.track_alias)
                    .and_then(|subgroup| moqt::encode_subgroup(&subgroup))
                    .map(|frame| (frame, false))
            };
        let Ok((frame, datagram)) = frame_result else {
            continue;
        };
        let frame: Arc<[u8]> = Arc::from(frame);
        let result = subscriber
            .queue
            .push(frame.clone(), priority, datagram)
            .await;
        if result.queued {
            delivered += 1;
            if datagram {
                fanout_datagrams += 1;
            } else {
                fanout_streams += 1;
            }
        }
        dropped_delta += result.dropped_delta;
        dropped_non_delta += result.dropped_non_delta;
        if result.marked_slow {
            slow += 1;
        }
        if result.disconnect {
            disconnects.push((subscriber_id, Arc::clone(&subscriber.queue)));
        }
    }

    if !disconnects.is_empty() {
        let removed = {
            let mut subscribers = state.subscribers.lock().await;
            disconnects
                .iter()
                .filter_map(|(subscriber_id, _)| {
                    subscribers
                        .remove(subscriber_id)
                        .map(|subscriber| (*subscriber_id, subscriber.queue))
                })
                .collect::<Vec<_>>()
        };
        let removed_count = removed.len() as u64;
        for (subscriber_id, queue) in removed {
            queue.close().await;
            warn!(
                subscriber_id,
                "disconnecting slow subscriber after repeated queue pressure"
            );
        }
        if removed_count > 0 {
            let mut stats = state.stats.lock().await;
            stats.active_subscribers = stats.active_subscribers.saturating_sub(removed_count);
        }
    }

    if delivered > 0
        || dropped_delta > 0
        || dropped_non_delta > 0
        || slow > 0
        || !disconnects.is_empty()
    {
        let mut stats = state.stats.lock().await;
        stats.fanout_objects += delivered;
        let object_bytes = object.payload.len() as u64;
        stats.fanout_bytes += delivered * object_bytes;
        stats.queued_fanout_objects += delivered;
        stats.subscriber_queue_dropped_delta += dropped_delta;
        stats.subscriber_queue_dropped_non_delta += dropped_non_delta;
        stats.slow_subscribers += slow;
        stats.slow_subscriber_disconnects += disconnects.len() as u64;
        stats.fanout_datagram_objects += fanout_datagrams;
        stats.fanout_stream_objects += fanout_streams;
        let track_stats = stats
            .tracks
            .entry(format!("{}/track/{}", namespace.as_moq_path(), track.0))
            .or_insert_with(|| RelayTrackStats {
                namespace: namespace.as_moq_path(),
                track: track.0.clone(),
                ..RelayTrackStats::default()
            });
        track_stats.fanout_objects += delivered;
        track_stats.fanout_bytes += delivered * object_bytes;
        track_stats.queued_fanout_objects += delivered;
        track_stats.subscriber_queue_dropped_delta += dropped_delta;
        track_stats.subscriber_queue_dropped_non_delta += dropped_non_delta;
        track_stats.slow_subscribers += slow;
        track_stats.fanout_datagram_objects += fanout_datagrams;
        track_stats.fanout_stream_objects += fanout_streams;
    }
}

async fn load_or_generate_identity(
    cert_pem: &PathBuf,
    key_pem: &PathBuf,
) -> anyhow::Result<Identity> {
    if cert_pem.exists() && key_pem.exists() {
        info!(
            cert = %cert_pem.display(),
            key = %key_pem.display(),
            "loading relay identity"
        );
        return Ok(Identity::load_pemfiles(cert_pem, key_pem).await?);
    }

    if let Some(parent) = cert_pem.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    if let Some(parent) = key_pem.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }

    let identity = Identity::self_signed(["localhost", "127.0.0.1", "::1"])?;
    identity.certificate_chain().store_pemfile(cert_pem).await?;
    identity.private_key().store_secret_pemfile(key_pem).await?;
    info!(
        cert = %cert_pem.display(),
        key = %key_pem.display(),
        "generated relay self-signed identity"
    );
    Ok(identity)
}

#[cfg(test)]
mod tests {
    use super::*;
    use moqcast_core::{dev_media_token, sign_media_token, MediaTokenClaims};
    use uuid::Uuid;

    #[tokio::test]
    async fn stats_endpoint_keeps_its_flat_wire_contract() {
        let state = Arc::new(RelayState::default());
        {
            let mut stats = state.stats.lock().await;
            stats.publisher_connections = 1;
            stats.subscriber_connections = 2;
            stats.active_publishers = 3;
            stats.active_subscribers = 4;
            stats.ingested_objects = 5;
            stats.ingested_bytes = 6;
            stats.fanout_objects = 7;
            stats.fanout_bytes = 8;
            stats.replay_objects = 9;
            stats.replay_bytes = 10;
            stats.dropped_subscribers = 11;
            stats.queued_fanout_objects = 12;
            stats.subscriber_queue_dropped_delta = 13;
            stats.subscriber_queue_dropped_non_delta = 14;
            stats.slow_subscribers = 15;
            stats.slow_subscriber_disconnects = 16;
            stats.ingested_datagram_objects = 17;
            stats.ingested_datagram_bytes = 18;
            stats.fanout_datagram_objects = 19;
            stats.fanout_datagram_send_failures = 20;
            stats.fanout_stream_objects = 21;
            stats.tracks.insert(
                "tenant/demo/room/live_123/publisher/web_pub/track/camera/main/video".to_string(),
                RelayTrackStats {
                    namespace: "tenant/demo/room/live_123/publisher/web_pub".to_string(),
                    track: "camera/main/video".to_string(),
                    ingested_objects: 22,
                    ingested_bytes: 23,
                    fanout_objects: 24,
                    fanout_bytes: 25,
                    queued_fanout_objects: 26,
                    subscriber_queue_dropped_delta: 27,
                    subscriber_queue_dropped_non_delta: 28,
                    slow_subscribers: 29,
                    ingested_datagram_objects: 30,
                    ingested_datagram_bytes: 31,
                    fanout_datagram_objects: 32,
                    fanout_datagram_send_failures: 33,
                    fanout_stream_objects: 34,
                },
            );
        }

        let Json(response) = stats_handler(State(state)).await;
        let encoded = serde_json::to_value(response).expect("serialize relay stats response");

        assert_eq!(
            encoded,
            serde_json::json!({
                "publisher_connections": 1,
                "subscriber_connections": 2,
                "active_publishers": 3,
                "active_subscribers": 4,
                "ingested_objects": 5,
                "ingested_bytes": 6,
                "fanout_objects": 7,
                "fanout_bytes": 8,
                "replay_objects": 9,
                "replay_bytes": 10,
                "dropped_subscribers": 11,
                "queued_fanout_objects": 12,
                "subscriber_queue_dropped_delta": 13,
                "subscriber_queue_dropped_non_delta": 14,
                "slow_subscribers": 15,
                "slow_subscriber_disconnects": 16,
                "ingested_datagram_objects": 17,
                "ingested_datagram_bytes": 18,
                "fanout_datagram_objects": 19,
                "fanout_datagram_send_failures": 20,
                "fanout_stream_objects": 21,
                "replay_groups": [],
                "track_stats": [{
                    "namespace": "tenant/demo/room/live_123/publisher/web_pub",
                    "track": "camera/main/video",
                    "ingested_objects": 22,
                    "ingested_bytes": 23,
                    "fanout_objects": 24,
                    "fanout_bytes": 25,
                    "queued_fanout_objects": 26,
                    "subscriber_queue_dropped_delta": 27,
                    "subscriber_queue_dropped_non_delta": 28,
                    "slow_subscribers": 29,
                    "ingested_datagram_objects": 30,
                    "ingested_datagram_bytes": 31,
                    "fanout_datagram_objects": 32,
                    "fanout_datagram_send_failures": 33,
                    "fanout_stream_objects": 34,
                }],
                "subscriber_stats": [],
            })
        );
    }

    #[test]
    fn parses_dev_media_token_fields() {
        let namespace = Namespace {
            tenant_id: "demo".to_string(),
            room_id: moqcast_core::RoomId("live_123".to_string()),
            publisher_id: moqcast_core::UserId("web_pub".to_string()),
        };
        let raw_token = dev_media_token(Uuid::new_v4(), SessionRole::Publisher, &namespace);
        let token = SessionParams::parse(&format!("/moq?token={raw_token}"), None)
            .expect("parse token")
            .token;

        assert!(matches!(token.role, SessionRole::Publisher));
        assert_eq!(token.namespace.tenant_id, "demo");
        assert_eq!(token.namespace.room_id.0, "live_123");
        assert_eq!(token.namespace.publisher_id.0, "web_pub");
    }

    #[test]
    fn rejects_role_mismatch_between_url_and_token() {
        let error = SessionParams::parse(
            "/moq?role=subscriber&token=mcdev.role=publisher;tenant=demo;room=live_123;publisher=web_pub;session=00000000-0000-0000-0000-000000000000",
            None,
        )
        .expect_err("reject role mismatch");

        assert!(error.to_string().contains("subscriber token"));
    }

    #[test]
    fn signed_token_requires_matching_relay_secret() {
        let raw_token = sign_media_token(
            &MediaTokenClaims {
                session_id: Uuid::new_v4(),
                role: SessionRole::Publisher,
                tenant_id: "demo".to_string(),
                room_id: "live_123".to_string(),
                publisher_id: "web_pub".to_string(),
                exp: u64::MAX,
            },
            "shared-secret",
        )
        .expect("sign token");

        assert!(
            SessionParams::parse(&format!("/moq?token={raw_token}"), Some("shared-secret")).is_ok()
        );
        assert!(
            SessionParams::parse(&format!("/moq?token={raw_token}"), Some("wrong-secret")).is_err()
        );
    }

    fn namespace(room_id: &str, publisher_id: &str) -> Namespace {
        Namespace {
            tenant_id: "demo".to_string(),
            room_id: moqcast_core::RoomId(room_id.to_string()),
            publisher_id: moqcast_core::UserId(publisher_id.to_string()),
        }
    }

    #[tokio::test]
    async fn publisher_lock_is_scoped_to_namespace() {
        let state = RelayState::default();
        let first = namespace("room-a", "publisher-a");
        let other_room = namespace("room-b", "publisher-a");
        let duplicate = namespace("room-a", "publisher-a");

        assert!(try_acquire_publisher(&state, &first).await);
        assert!(try_acquire_publisher(&state, &other_room).await);
        assert!(!try_acquire_publisher(&state, &duplicate).await);
        release_publisher(&state, &first).await;
        assert!(try_acquire_publisher(&state, &duplicate).await);
    }

    #[tokio::test]
    async fn fanout_is_isolated_by_namespace() {
        let state = Arc::new(RelayState::default());
        let first_namespace = namespace("room-a", "publisher-a");
        let other_namespace = namespace("room-b", "publisher-b");
        let track = TrackName("camera/main/video".to_string());
        let first_queue = Arc::new(SubscriberQueue::new());
        let other_queue = Arc::new(SubscriberQueue::new());
        state.subscribers.lock().await.extend([
            (
                1,
                SubscriberHandle {
                    queue: Arc::clone(&first_queue),
                    namespace: first_namespace.clone(),
                    track: track.clone(),
                    track_alias: 1,
                    connected_at: Instant::now(),
                },
            ),
            (
                2,
                SubscriberHandle {
                    queue: Arc::clone(&other_queue),
                    namespace: other_namespace,
                    track: track.clone(),
                    track_alias: 1,
                    connected_at: Instant::now(),
                },
            ),
        ]);

        broadcast_object(
            &state,
            &first_namespace,
            MediaObject {
                header: moqcast_core::MediaObjectHeader {
                    track,
                    group_id: 1,
                    object_id: 0,
                    sequence: 1,
                    timing: moqcast_core::MediaObjectTiming::legacy(1),
                    duration_us: None,
                    priority: ObjectPriority::VideoDelta,
                    payload_kind: moqcast_core::PayloadKind::EncodedVideoChunk,
                },
                payload: vec![1, 2, 3],
            },
        )
        .await;

        assert!(first_queue.try_pop().await.is_some());
        assert!(other_queue.try_pop().await.is_none());
    }

    #[tokio::test]
    async fn keyframe_evicts_queued_deltas_from_previous_gop() {
        let queue = SubscriberQueue::new();
        let delta: Arc<[u8]> = Arc::from(vec![1_u8]);
        let audio: Arc<[u8]> = Arc::from(vec![2_u8]);
        let keyframe: Arc<[u8]> = Arc::from(vec![3_u8]);

        assert!(
            queue
                .push(delta, ObjectPriority::VideoDelta, false)
                .await
                .queued
        );
        assert!(queue.push(audio, ObjectPriority::Audio, true).await.queued);
        let result = queue
            .push(keyframe, ObjectPriority::VideoKeyframe, false)
            .await;

        assert!(result.queued);
        assert_eq!(result.dropped_delta, 1);
        assert_eq!(
            queue.try_pop().await.unwrap().priority,
            ObjectPriority::Audio
        );
        let queued_keyframe = queue.try_pop().await.unwrap();
        assert_eq!(queued_keyframe.priority, ObjectPriority::VideoKeyframe);
        assert!(queue.try_pop().await.is_none());
    }

    #[test]
    fn video_delta_uses_reliable_stream_delivery() {
        let object = MediaObject {
            header: moqcast_core::MediaObjectHeader {
                track: TrackName("camera/main/video".to_string()),
                group_id: 1,
                object_id: 0,
                sequence: 1,
                timing: moqcast_core::MediaObjectTiming::legacy(1),
                duration_us: None,
                priority: ObjectPriority::VideoDelta,
                payload_kind: moqcast_core::PayloadKind::EncodedVideoChunk,
            },
            payload: vec![1, 2, 3],
        };

        assert_eq!(
            object.header.priority.delivery(),
            moqcast_core::ObjectDelivery::ReliableStream
        );
    }
}
