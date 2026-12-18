use anyhow::Context;
use axum::{
    routing::{delete, get, post},
    Router,
};
use std::{
    net::SocketAddr,
    sync::{Arc, Mutex, RwLock},
    time::{Duration, Instant},
};
use tokio::{net::TcpListener, sync::watch};
use tower_http::trace::TraceLayer;
use tracing::{info, warn};

mod adaptation;
mod admin;
mod catalog;
mod config;
mod events;
mod relay;
mod room;
mod session;
mod signaling;
mod state;

use adaptation::qoe_controller::QoeController;
use adaptation::relay_pressure_adapter::RelayPressureAdapter;
use adaptation::relay_pressure_window::RelayPressureWindow;
use admin::admin_api::{admin_overview, AdminConfig};
use admin::observability::{healthz, metrics, readyz};
use catalog::catalog_api::room_catalog;
use catalog::catalog_service::CatalogService;
use catalog::room_registry::RoomRegistry;
use catalog::room_revision_persistence::{RoomRevisionPersistence, RoomRevisionStore};
use clap::Parser;
use config::{parse_http_url, parse_secret_header, validate_optional_secret, Config};
use events::RoomEventHub;
use moqcast_base::{logging::init_logging_configured, server_config::ServerArgs};
use relay::certificate_hash::{
    parse_certificate_hash, RelayCertificateHash, RelayCertificateHashPoller,
};
use relay::stats::RelayStatsService;
use session::auth::SessionCreationAuthConfig;
use session::session_api::{create_session, delete_session, SessionApi};
use session::session_cleanup::SessionCleanup;
use session::session_registry::SessionRegistry;
use session::session_service::{SessionService, VideoProfilePolicy};
use signaling::ws_connection::ws_handler;
use state::AppState;

const STATE_JANITOR_INTERVAL: Duration = Duration::from_secs(30);

struct SignalingServer {
    listener: TcpListener,
    app: Router,
    state: AppState,
    max_connections: usize,
    certificate_hash_poller: Option<RelayCertificateHashPoller>,
    session_cleanup: Arc<SessionCleanup>,
}

fn main() -> anyhow::Result<()> {
    let runtime = tokio::runtime::Runtime::new().context("failed to initialize Tokio runtime")?;
    runtime.block_on(async {
        let server = initialize().await?;
        serve(server).await
    })
}

async fn initialize() -> anyhow::Result<SignalingServer> {
    let args = Config::load(&ServerArgs::parse().config)?;
    init_logging_configured(
        "signaling",
        args.logging
            .filter
            .as_deref()
            .unwrap_or("moqcast_signaling=info,moqcast_signaling_server=info,tower_http=info"),
        args.logging.directory.as_deref(),
    )?;
    let admin = validate_optional_secret("auth.admin_secret", args.auth.admin_secret)?
        .map(|secret| AdminConfig { secret });
    let session_creation_auth = validate_optional_secret(
        "auth.session_creation_secret",
        args.auth.session_creation_secret,
    )?
    .map(|secret| SessionCreationAuthConfig { secret });
    let stats_url = parse_http_url("relay.stats_url", &args.relay.stats_url)?;
    let stats_token = args
        .relay
        .stats_token
        .as_deref()
        .filter(|token| !token.trim().is_empty())
        .map(|token| parse_secret_header("relay.stats_token", token))
        .transpose()?;
    let configured_hash = args
        .relay
        .certificate_hash
        .as_deref()
        .filter(|hash| !hash.trim().is_empty());
    let (media_certificate_hash, certificate_hash_poller) =
        match (args.relay.certificate_hash_enabled, configured_hash) {
            (false, _) => (RelayCertificateHash::Disabled, None),
            (true, Some(hash)) => (
                RelayCertificateHash::Configured(parse_certificate_hash(hash)?),
                None,
            ),
            (true, None) => {
                let token = stats_token.clone().context(
                    "relay.stats_token is required for automatic certificate fingerprint discovery",
                )?;
                let (hash, poller) = RelayCertificateHashPoller::new(&stats_url, token)?;
                (hash, Some(poller))
            }
        };
    let relay_stats = Some(RelayStatsService::new(
        stats_url,
        stats_token,
        reqwest::Client::builder()
            .timeout(Duration::from_secs(2))
            .build()?,
    ));
    let room_revision_persistence = args.room_revision_path.map(|path| {
        let registry = RoomRevisionStore::load(&path);
        let store = Arc::new(RoomRevisionStore {
            path,
            write_lock: Mutex::new(()),
        });
        (RoomRevisionPersistence::start(store), registry)
    });
    let (room_revision_persistence, rooms) = room_revision_persistence
        .map(|(persistence, rooms)| (Some(persistence), rooms))
        .unwrap_or_else(|| (None, RoomRegistry::default()));
    let (shutdown, _) = tokio::sync::watch::channel(false);
    let events = Arc::new(RoomEventHub::new(256));
    let state = AppState {
        media_certificate_hash,
        session_service: Arc::new(SessionService {
            media_endpoint: args.relay.media_endpoint,
            token_secret: args.auth.media_token_secret,
            token_ttl_seconds: args.auth.media_token_ttl_seconds,
            max_video_profile: VideoProfilePolicy {
                max_width: args.video.max_width,
                max_height: args.video.max_height,
                max_fps: args.video.max_fps,
                max_bitrate_bps: args.video.max_bitrate_bps,
            },
        }),
        sessions: Arc::new(RwLock::new(SessionRegistry::default())),
        events: Arc::clone(&events),
        catalog: Arc::new(CatalogService::new(
            rooms,
            events,
            room_revision_persistence,
        )),
        qoe_controller: Arc::new(Mutex::new(QoeController::default())),
        session_creation_auth,
        admin,
        relay_stats,
        relay_pressure_window: Arc::new(Mutex::new(RelayPressureWindow::default())),
        shutdown,
    };
    let session_cleanup = Arc::new(SessionCleanup::new(
        Arc::clone(&state.sessions),
        Arc::clone(&state.catalog),
        Arc::clone(&state.events),
    ));
    let app = build_router_with_cleanup(state.clone(), Arc::clone(&session_cleanup));
    let addr = SocketAddr::from(([0, 0, 0, 0], args.listen.port));
    let listener = TcpListener::bind(addr).await?;
    info!("MoqCast signaling server listening on http://{}", addr);
    Ok(SignalingServer {
        listener,
        app,
        state,
        max_connections: args.listen.max_connections as usize,
        certificate_hash_poller,
        session_cleanup,
    })
}

async fn serve(server: SignalingServer) -> anyhow::Result<()> {
    let SignalingServer {
        listener,
        app,
        state,
        max_connections,
        certificate_hash_poller,
        session_cleanup,
    } = server;
    let relay_pressure_task = RelayPressureAdapter::from_state(&state).map(|adapter| {
        let shutdown = state.shutdown.subscribe();
        tokio::spawn(adapter.run(shutdown))
    });
    let relay_stats_task = state.relay_stats.clone().map(|relay_stats| {
        let shutdown = state.shutdown.subscribe();
        tokio::spawn(async move { relay_stats.run(shutdown).await })
    });
    let certificate_hash_task = certificate_hash_poller.map(|poller| {
        let shutdown = state.shutdown.subscribe();
        tokio::spawn(poller.run(shutdown))
    });
    let janitor_task = tokio::spawn(run_state_janitor(
        state.clone(),
        Arc::clone(&session_cleanup),
    ));
    let server_result = moqcast_base::http_server::serve(
        listener,
        app,
        max_connections,
        Duration::from_secs(10),
        Duration::from_secs(30),
        shutdown_signal(state.shutdown.clone()),
    )
    .await;
    state.shutdown.send_replace(true);
    if let Some(task) = relay_pressure_task {
        if let Err(error) = task.await {
            tracing::warn!(%error, "relay pressure task failed during shutdown");
        }
    }
    if let Some(task) = relay_stats_task {
        if let Err(error) = task.await {
            tracing::warn!(%error, "relay stats task failed during shutdown");
        }
    }
    if let Some(task) = certificate_hash_task {
        if let Err(error) = task.await {
            tracing::warn!(%error, "Relay certificate fingerprint task failed during shutdown");
        }
    }
    if let Err(error) = janitor_task.await {
        tracing::warn!(%error, "state janitor task failed during shutdown");
    }
    state.catalog.shutdown_and_flush().await?;
    server_result?;
    info!("MoqCast signaling server stopped");
    Ok(())
}

async fn run_state_janitor(state: AppState, session_cleanup: Arc<SessionCleanup>) {
    let mut interval = tokio::time::interval(STATE_JANITOR_INTERVAL);
    let mut shutdown = state.shutdown.subscribe();
    if *shutdown.borrow() {
        return;
    }
    loop {
        tokio::select! {
            _ = interval.tick() => {
                let now = Instant::now();
                session_cleanup.prune_stale_sessions(now);
                if let Ok(mut controller) = state.qoe_controller.lock() {
                    controller.prune_stale(now);
                }
            }
            result = shutdown.changed() => {
                if result.is_err() || *shutdown.borrow() {
                    break;
                }
            }
        }
    }
}

async fn shutdown_signal(shutdown: watch::Sender<bool>) {
    let ctrl_c = async {
        if let Err(error) = tokio::signal::ctrl_c().await {
            warn!(%error, "could not install Ctrl+C handler");
        }
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(error) => warn!(%error, "could not install SIGTERM handler"),
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => info!("received Ctrl+C; shutting down signaling server"),
        _ = terminate => info!("received SIGTERM; shutting down signaling server"),
    }
    shutdown.send_replace(true);
}

#[cfg(test)]
fn build_router(state: AppState) -> Router {
    let session_cleanup = Arc::new(SessionCleanup::new(
        Arc::clone(&state.sessions),
        Arc::clone(&state.catalog),
        Arc::clone(&state.events),
    ));
    build_router_with_cleanup(state, session_cleanup)
}

fn build_router_with_cleanup(state: AppState, session_cleanup: Arc<SessionCleanup>) -> Router {
    let session_api = Arc::new(SessionApi::new(
        Arc::clone(&state.session_service),
        state.media_certificate_hash.clone(),
        Arc::clone(&state.sessions),
        state.session_creation_auth.clone(),
        state.admin.as_ref().map(|admin| admin.secret.clone()),
        Arc::clone(&session_cleanup),
    ));
    let admin_routes = Router::new().route("/v1/admin/overview", get(admin_overview));

    Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics))
        .route("/v1/session", post(create_session))
        .route("/v1/session/:session_id", delete(delete_session))
        .route("/v1/catalog", get(room_catalog))
        .route("/v1/ws", get(ws_handler))
        .merge(admin_routes)
        .layer(axum::extract::DefaultBodyLimit::max(64 * 1024))
        .layer(axum::middleware::from_fn(request_deadline))
        .layer(TraceLayer::new_for_http())
        .layer(axum::Extension(Arc::clone(&state.catalog)))
        .layer(axum::Extension(session_cleanup))
        .layer(axum::Extension(session_api))
        .with_state(state)
}

async fn request_deadline(
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    match tokio::time::timeout(Duration::from_secs(15), next.run(request)).await {
        Ok(response) => response,
        Err(_) => (
            axum::http::StatusCode::REQUEST_TIMEOUT,
            [(axum::http::header::CONNECTION, "close")],
        )
            .into_response(),
    }
}

#[cfg(test)]
mod tests;
