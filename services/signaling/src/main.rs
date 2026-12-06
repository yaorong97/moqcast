use anyhow::Context;
use axum::{
    http::{HeaderValue, Method},
    routing::{delete, get, post},
    Router,
};
use std::{
    sync::{Arc, Mutex, RwLock},
    time::Duration,
};
use tokio::net::TcpListener;
use tower_http::{cors::CorsLayer, trace::TraceLayer};
use tracing::info;

mod adaptation;
mod admin;
mod catalog;
mod relay_stats;
mod runtime;
mod session;
mod signaling;
mod state;

use adaptation::qoe_controller::QoeController;
use adaptation::relay_pressure_controller::run_relay_pressure_controller;
use admin::admin_api::{admin_overview, AdminConfig};
use catalog::catalog_api::room_catalog;
use catalog::catalog_service::CatalogService;
use catalog::room_registry::RoomRegistry;
use catalog::room_revision_persistence::{RoomRevisionPersistence, RoomRevisionStore};
use moqcast_base::logging::init_logging;
use relay_stats::RelayStatsService;
use runtime::config::{
    parse_cors_origin, parse_http_url, parse_secret_header, validate_optional_secret, Args,
};
use runtime::media_certificate_hash::load_media_certificate_hash;
use runtime::observability::{healthz, metrics, readyz};
use runtime::process_lifecycle::{run_state_janitor, shutdown_signal};
use session::auth::SessionCreationAuthConfig;
use session::session_api::{create_session, delete_session};
use session::session_registry::SessionRegistry;
use session::session_service::{SessionService, VideoProfilePolicy};
use signaling::event_hub::RoomEventHub;
use signaling::ws_connection::ws_handler;
use state::AppState;

struct SignalingServer {
    listener: TcpListener,
    app: Router,
    state: AppState,
    max_connections: usize,
}

fn main() -> anyhow::Result<()> {
    let runtime = tokio::runtime::Runtime::new().context("failed to initialize Tokio runtime")?;
    runtime.block_on(async {
        let server = initialize().await?;
        serve(server).await
    })
}

async fn initialize() -> anyhow::Result<SignalingServer> {
    init_logging(
        "signaling",
        "moqcast_signaling=info,moqcast_signaling_server=info,tower_http=info",
    )?;
    let args = Args::parse();
    let web_origin = parse_cors_origin("MOQCAST_WEB_ORIGIN", &args.web_origin)?;
    let admin_origin = parse_cors_origin("MOQCAST_ADMIN_ORIGIN", &args.admin_origin)?;
    let media_endpoint = parse_http_url("MOQCAST_MEDIA_ENDPOINT", &args.media_endpoint)?;
    anyhow::ensure!(
        media_endpoint.scheme() == "https" && media_endpoint.fragment().is_none(),
        "MOQCAST_MEDIA_ENDPOINT must be an HTTPS URL without a fragment"
    );
    let admin = validate_optional_secret("MOQCAST_ADMIN_SECRET", args.admin_secret)?
        .map(|secret| AdminConfig { secret });
    let session_creation_auth = validate_optional_secret(
        "MOQCAST_SESSION_CREATION_SECRET",
        args.session_creation_secret,
    )?
    .map(|secret| SessionCreationAuthConfig { secret });
    let relay_pressure_url = args
        .relay_pressure_url
        .as_deref()
        .filter(|url| !url.trim().is_empty());
    let relay_pressure_enabled = relay_pressure_url.is_some();
    let relay_stats = if admin.is_some() || relay_pressure_enabled {
        let (url_name, url) = match relay_pressure_url {
            Some(url) => ("MOQCAST_RELAY_PRESSURE_URL", url),
            None => ("MOQCAST_RELAY_STATS_URL", args.relay_stats_url.as_str()),
        };
        let url = parse_http_url(url_name, url)?;
        let access_token = args
            .relay_stats_token
            .as_deref()
            .filter(|token| !token.trim().is_empty())
            .map(|token| parse_secret_header("MOQCAST_RELAY_STATS_TOKEN", token))
            .transpose()?;
        Some(RelayStatsService::new(
            url,
            access_token,
            reqwest::Client::builder()
                .timeout(Duration::from_secs(2))
                .build()?,
        ))
    } else {
        None
    };

    let media_certificate_hash = if args.media_certificate_hash_enabled {
        load_media_certificate_hash(args.media_certificate_hash.as_deref(), &args.media_cert_pem)?
    } else {
        None
    };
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
        relay_pressure_enabled,
        shutdown,
    };
    let app = build_router(state.clone(), web_origin, admin_origin);
    let listener = TcpListener::bind(args.addr).await?;
    info!("MoqCast signaling server listening on http://{}", args.addr);
    Ok(SignalingServer {
        listener,
        app,
        state,
        max_connections: args.max_connections as usize,
    })
}

async fn serve(server: SignalingServer) -> anyhow::Result<()> {
    let SignalingServer {
        listener,
        app,
        state,
        max_connections,
    } = server;
    let relay_pressure_task = state
        .relay_pressure_enabled
        .then(|| tokio::spawn(run_relay_pressure_controller(state.clone())));
    let relay_stats_task = state.relay_stats.clone().map(|relay_stats| {
        let shutdown = state.shutdown.subscribe();
        tokio::spawn(async move { relay_stats.run(shutdown).await })
    });
    let janitor_task = tokio::spawn(run_state_janitor(state.clone()));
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
    if let Err(error) = janitor_task.await {
        tracing::warn!(%error, "state janitor task failed during shutdown");
    }
    state.catalog.shutdown_and_flush().await?;
    server_result?;
    info!("MoqCast signaling server stopped");
    Ok(())
}

fn build_router(state: AppState, web_origin: HeaderValue, admin_origin: HeaderValue) -> Router {
    let cors = CorsLayer::new()
        .allow_origin([web_origin, admin_origin])
        .allow_methods([Method::DELETE, Method::GET, Method::POST])
        .allow_headers(tower_http::cors::Any);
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
        .layer(cors)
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
