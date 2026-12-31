use crate::{
    adaptation::{AdaptationService, RelayPressureAdapter},
    admin::AdminConfig,
    catalog::CatalogService,
    config::{parse_http_url, parse_secret_header, validate_optional_secret, Config},
    events::RoomEventHub,
    relay::{
        parse_certificate_hash, RelayCertificateHash, RelayCertificateHashPoller, RelayStatsService,
    },
    router::build_router,
    session::{
        SessionCleanup, SessionCreationAuthConfig, SessionFactory, SessionManager,
        VideoProfilePolicy,
    },
    state::AppState,
};
use anyhow::Context;
use axum::Router;
use clap::Parser;
use moqcast_base::{logging::init_logging_configured, server_config::ServerArgs};
use std::{
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{net::TcpListener, sync::watch};
use tracing::{info, warn};

mod adaptation;
mod admin;
mod catalog;
mod config;
mod events;
mod relay;
mod room;
mod router;
mod session;
mod signaling;
mod state;

const STATE_JANITOR_INTERVAL: Duration = Duration::from_secs(30);

struct SignalingServer {
    listener: TcpListener,
    app: Router,
    state: AppState,
    max_connections: usize,
    certificate_hash_poller: Option<RelayCertificateHashPoller>,
}

fn main() -> anyhow::Result<()> {
    let runtime = tokio::runtime::Runtime::new().context("failed to initialize Tokio runtime")?;
    runtime.block_on(async {
        let server = initialize().await?;
        serve(server).await
    })
}

async fn initialize() -> anyhow::Result<SignalingServer> {
    let config = Config::load(&ServerArgs::parse().config)?;
    init_logging_configured(
        "signaling",
        config
            .logging
            .filter
            .as_deref()
            .unwrap_or("moqcast_signaling=info,moqcast_signaling_server=info,tower_http=info"),
        config.logging.directory.as_deref(),
    )?;
    let admin = validate_optional_secret("auth.admin_secret", config.auth.admin_secret)?
        .map(|secret| AdminConfig { secret });
    let session_creation_auth = validate_optional_secret(
        "auth.session_creation_secret",
        config.auth.session_creation_secret,
    )?
    .map(|secret| SessionCreationAuthConfig { secret });
    let stats_url = parse_http_url("relay.stats_url", &config.relay.stats_url)?;
    let stats_token = config
        .relay
        .stats_token
        .as_deref()
        .filter(|token| !token.trim().is_empty())
        .map(|token| parse_secret_header("relay.stats_token", token))
        .transpose()?;
    let configured_hash = config
        .relay
        .certificate_hash
        .as_deref()
        .filter(|hash| !hash.trim().is_empty());
    let (media_certificate_hash, certificate_hash_poller) =
        match (config.relay.certificate_hash_enabled, configured_hash) {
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
    let (shutdown, _) = tokio::sync::watch::channel(false);
    let events = Arc::new(RoomEventHub::new(256));
    let catalog = Arc::new(CatalogService::new(
        Arc::clone(&events),
        config.room_revision_path,
    ));
    let factory = SessionFactory {
        media_endpoint: config.relay.media_endpoint,
        token_secret: config.auth.media_token_secret,
        token_ttl_seconds: config.auth.media_token_ttl_seconds,
        max_video_profile: VideoProfilePolicy {
            max_width: config.video.max_width,
            max_height: config.video.max_height,
            max_fps: config.video.max_fps,
            max_bitrate_bps: config.video.max_bitrate_bps,
        },
    };
    let cleanup = SessionCleanup::new(Arc::clone(&catalog), Arc::clone(&events));
    let state = AppState {
        media_certificate_hash,
        sessions: Arc::new(SessionManager::new(factory, cleanup)),
        events,
        catalog,
        adaptation: Arc::new(AdaptationService::default()),
        session_creation_auth,
        admin,
        relay_stats,
        shutdown,
    };
    let app = build_router(&state);
    let addr = SocketAddr::from(([0, 0, 0, 0], config.listen.port));
    let listener = TcpListener::bind(addr).await?;
    info!("MoqCast signaling server listening on http://{}", addr);
    Ok(SignalingServer {
        listener,
        app,
        state,
        max_connections: config.listen.max_connections as usize,
        certificate_hash_poller,
    })
}

async fn serve(server: SignalingServer) -> anyhow::Result<()> {
    let SignalingServer {
        listener,
        app,
        state,
        max_connections,
        certificate_hash_poller,
    } = server;
    let relay_pressure_task = state.relay_stats.as_ref().map(|stats| {
        let adapter = RelayPressureAdapter::new(
            Arc::clone(&state.catalog),
            Arc::clone(&state.adaptation),
            Arc::clone(&state.events),
        );
        tokio::spawn(adapter.run(stats.subscribe(), state.shutdown.subscribe()))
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
        Arc::clone(&state.sessions),
        Arc::clone(&state.adaptation),
        state.shutdown.subscribe(),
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
    // HTTP and background tasks have released their receivers. Each remaining
    // WebSocket holds one through session cleanup, which advances room revisions.
    state.shutdown.closed().await;
    state.catalog.shutdown_and_flush().await?;
    server_result?;
    info!("MoqCast signaling server stopped");
    Ok(())
}

async fn run_state_janitor(
    sessions: Arc<SessionManager>,
    adaptation: Arc<AdaptationService>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut interval = tokio::time::interval(STATE_JANITOR_INTERVAL);
    if *shutdown.borrow() {
        return;
    }
    loop {
        tokio::select! {
            _ = interval.tick() => {
                let now = Instant::now();
                sessions.prune_stale_sessions(now);
                adaptation.prune_stale(now);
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
mod tests;
