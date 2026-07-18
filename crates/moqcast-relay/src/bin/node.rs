use axum::{
    extract::State,
    http::{HeaderValue, Method},
    routing::get,
    Json, Router,
};
use clap::Parser;
use moqcast_core::{Namespace, RoomId, TrackName, UserId};
use moqcast_relay::RelayCatalog;
use moqcast_transport::{encode_stream_frame, StreamFrameDecoder};
use std::{collections::HashMap, net::SocketAddr, path::PathBuf, sync::Arc, time::Instant};
use tokio::{
    net::TcpListener,
    sync::{mpsc, Mutex},
};
use tower_http::cors::CorsLayer;
use tracing::{error, info, warn};
use wtransport::{
    tls::{Identity, Sha256DigestFmt},
    Endpoint, ServerConfig,
};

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
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "moqcast_relay=info".into()),
        )
        .init();

    let args = Args::parse();
    let identity = load_or_generate_identity(&args.cert_pem, &args.key_pem).await?;
    let certificate = identity
        .certificate_chain()
        .as_slice()
        .first()
        .ok_or_else(|| anyhow::anyhow!("relay identity has no certificate"))?;
    let digest = certificate.hash();

    println!(
        "MoqCast relay certificate SHA-256 bytes: {:?}",
        digest.as_ref()
    );
    println!(
        "MoqCast relay certificate SHA-256 dotted hex: {}",
        digest.fmt(Sha256DigestFmt::DottedHex)
    );

    let config = ServerConfig::builder()
        .with_bind_address(args.addr)
        .with_identity(identity)
        .build();
    let endpoint = Endpoint::server(config)?;
    let state = Arc::new(RelayState::default());
    tokio::spawn(run_stats_server(
        args.stats_addr,
        args.web_origin.clone(),
        Arc::clone(&state),
    ));

    info!(
        "MoqCast relay WebTransport server listening on https://{}",
        args.addr
    );
    println!(
        "MoqCast relay WebTransport server listening on https://{}",
        args.addr
    );
    println!(
        "MoqCast relay stats server listening on http://{}",
        args.stats_addr
    );

    loop {
        let incoming_session = endpoint.accept().await;
        let state = Arc::clone(&state);
        tokio::spawn(async move {
            match incoming_session.await {
                Ok(request) => {
                    let session = match SessionParams::parse(request.path()) {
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

#[derive(Debug, Clone, Copy)]
enum SessionRole {
    Publisher,
    Subscriber,
}

#[derive(Debug)]
struct SessionParams {
    role: SessionRole,
    track: Option<TrackName>,
}

#[derive(Default)]
struct RelayState {
    catalog: Mutex<RelayCatalog>,
    subscribers: Mutex<HashMap<u64, SubscriberHandle>>,
    next_subscriber_id: Mutex<u64>,
    publisher_active: Mutex<bool>,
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
}

#[derive(Clone)]
struct SubscriberHandle {
    tx: mpsc::Sender<Arc<[u8]>>,
    track: TrackName,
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
    replay_groups: Vec<moqcast_relay::ReplayGroupStats>,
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

async fn stats_handler(State(state): State<Arc<RelayState>>) -> Json<RelayStatsResponse> {
    let stats = state.stats.lock().await.clone();
    let replay_groups = state.catalog.lock().await.replay_group_stats();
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
        replay_groups,
    })
}

impl SessionParams {
    fn parse(path: &str) -> anyhow::Result<Self> {
        let query = path.split_once('?').map(|(_, query)| query).unwrap_or("");
        let params = query_params(query);
        let token = params
            .get("token")
            .ok_or_else(|| anyhow::anyhow!("missing media token"))?;
        validate_dev_token(token)?;

        let role = if params.get("role").map(String::as_str) == Some("subscriber") {
            SessionRole::Subscriber
        } else {
            SessionRole::Publisher
        };
        let track = params
            .get("track")
            .map(|track| TrackName(percent_decode(track)));

        Ok(Self { role, track })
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

fn validate_dev_token(token: &str) -> anyhow::Result<()> {
    if token.starts_with("mcdev.") {
        Ok(())
    } else {
        Err(anyhow::anyhow!("invalid dev media token"))
    }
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
    if matches!(session.role, SessionRole::Subscriber) {
        return handle_subscriber(connection, state, session.track).await;
    }

    let namespace = demo_namespace();
    {
        let mut stats = state.stats.lock().await;
        stats.publisher_connections += 1;
    }
    if !try_acquire_publisher(&state).await {
        warn!("rejecting publisher because MVP relay already has an active publisher");
        return Err(anyhow::anyhow!(
            "MVP relay already has an active publisher connection"
        ));
    }

    {
        let mut stats = state.stats.lock().await;
        stats.active_publishers += 1;
    }

    let result =
        handle_publisher_connection(connection, Arc::clone(&state), namespace.clone()).await;

    {
        let mut stats = state.stats.lock().await;
        stats.active_publishers = stats.active_publishers.saturating_sub(1);
    }
    let cleared = state.catalog.lock().await.clear_namespace(&namespace);
    *state.publisher_active.lock().await = false;
    info!(cleared, "publisher disconnected; cleared replay groups");
    result
}

async fn try_acquire_publisher(state: &RelayState) -> bool {
    let mut active = state.publisher_active.lock().await;
    if *active {
        return false;
    }
    *active = true;
    true
}

async fn handle_publisher_connection(
    connection: wtransport::Connection,
    state: Arc<RelayState>,
    namespace: Namespace,
) -> anyhow::Result<()> {
    let recv_stream = connection.accept_uni().await?;
    handle_publisher_stream(recv_stream, state, namespace).await
}

async fn handle_subscriber(
    connection: wtransport::Connection,
    state: Arc<RelayState>,
    track: Option<TrackName>,
) -> anyhow::Result<()> {
    let mut send_stream = connection.open_uni().await?.await?;
    let track = track.unwrap_or_else(|| TrackName("camera/main/video".to_string()));
    let (tx, mut rx) = mpsc::channel::<Arc<[u8]>>(256);
    let subscriber_id = {
        let mut next = state.next_subscriber_id.lock().await;
        let id = *next;
        *next += 1;
        id
    };
    state.subscribers.lock().await.insert(
        subscriber_id,
        SubscriberHandle {
            tx,
            track: track.clone(),
        },
    );
    println!(
        "Relay subscriber {subscriber_id} connected, track={}",
        track.0
    );
    {
        let mut stats = state.stats.lock().await;
        stats.subscriber_connections += 1;
        stats.active_subscribers += 1;
    }

    let namespace = demo_namespace();
    let replay_frames = {
        let catalog = state.catalog.lock().await;
        catalog
            .latest_group(&namespace, &track)
            .into_iter()
            .filter_map(|object| {
                object
                    .encode_wire()
                    .and_then(|wire| encode_stream_frame(&wire))
                    .ok()
            })
            .collect::<Vec<_>>()
    };
    {
        let mut stats = state.stats.lock().await;
        stats.replay_objects += replay_frames.len() as u64;
        stats.replay_bytes += replay_frames
            .iter()
            .map(|frame| frame.len() as u64)
            .sum::<u64>();
    }
    for frame in replay_frames {
        if let Err(error) = send_stream.write_all(&frame).await {
            warn!(subscriber_id, %error, "subscriber latest group replay failed");
            break;
        }
    }

    while let Some(frame) = rx.recv().await {
        if let Err(error) = send_stream.write_all(frame.as_ref()).await {
            warn!(subscriber_id, %error, "subscriber stream write failed");
            break;
        }
    }

    state.subscribers.lock().await.remove(&subscriber_id);
    {
        let mut stats = state.stats.lock().await;
        stats.active_subscribers = stats.active_subscribers.saturating_sub(1);
    }
    println!("Relay subscriber {subscriber_id} disconnected");
    Ok(())
}

fn demo_namespace() -> Namespace {
    Namespace {
        tenant_id: "demo".to_string(),
        room_id: RoomId("live_123".to_string()),
        publisher_id: UserId("web_publisher".to_string()),
    }
}

async fn handle_publisher_stream(
    mut stream: wtransport::stream::RecvStream,
    state: Arc<RelayState>,
    namespace: Namespace,
) -> anyhow::Result<()> {
    let mut decoder = StreamFrameDecoder::default();
    let mut buf = vec![0_u8; 64 * 1024];
    let mut total_objects = 0_usize;
    let mut total_bytes = 0_usize;
    let mut last_log_at = Instant::now();
    let mut interval_objects = 0_usize;
    let mut interval_bytes = 0_usize;

    loop {
        let read = stream.read(&mut buf).await?;
        let Some(read) = read else {
            break;
        };
        total_bytes += read;
        interval_bytes += read;
        {
            let mut stats = state.stats.lock().await;
            stats.ingested_bytes += read as u64;
        }

        let frames = decoder.push_frames(&buf[..read])?;
        let ingested = frames.len();

        {
            let mut catalog = state.catalog.lock().await;
            for decoded in &frames {
                catalog.ingest_object(&namespace, decoded.object.clone());
            }
        }

        for decoded in frames {
            broadcast_frame(&state, decoded.object.header.track, decoded.frame).await;
        }

        total_objects += ingested;
        interval_objects += ingested;
        if ingested > 0 {
            let mut stats = state.stats.lock().await;
            stats.ingested_objects += ingested as u64;
        }
        if ingested > 0 && last_log_at.elapsed().as_secs_f32() >= 1.0 {
            info!(
                ingested = interval_objects,
                total_objects,
                total_bytes,
                buffered = decoder.buffered_len(),
                "ingested WebTransport media objects"
            );
            println!(
                "Relay ingested {interval_objects} objects/s, {interval_bytes} bytes/s; total_objects={total_objects}, total_bytes={total_bytes}"
            );
            interval_objects = 0;
            interval_bytes = 0;
            last_log_at = Instant::now();
        }
    }

    info!(
        total_objects,
        total_bytes,
        buffered = decoder.buffered_len(),
        "unidirectional media stream closed"
    );
    println!(
        "Relay media stream closed; total_objects={total_objects}, total_bytes={total_bytes}, buffered={}",
        decoder.buffered_len()
    );
    Ok(())
}

async fn broadcast_frame(state: &Arc<RelayState>, track: TrackName, frame: Vec<u8>) {
    let subscribers = state.subscribers.lock().await.clone();
    let mut stale = Vec::new();
    let frame: Arc<[u8]> = Arc::from(frame);
    let mut delivered = 0_u64;

    for (subscriber_id, subscriber) in subscribers {
        if subscriber.track != track {
            continue;
        }
        if subscriber.tx.try_send(frame.clone()).is_err() {
            stale.push(subscriber_id);
        } else {
            delivered += 1;
        }
    }

    if delivered > 0 {
        let mut stats = state.stats.lock().await;
        stats.fanout_objects += delivered;
        stats.fanout_bytes += delivered * frame.len() as u64;
    }

    if !stale.is_empty() {
        let dropped = stale.len() as u64;
        let mut subscribers = state.subscribers.lock().await;
        for subscriber_id in stale {
            subscribers.remove(&subscriber_id);
        }
        let mut stats = state.stats.lock().await;
        stats.dropped_subscribers += dropped;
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
