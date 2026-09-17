use axum::{
    http::{HeaderValue, Method},
    routing::{delete, get, post},
    Router,
};
use moqcast_signaling::{SessionService, VideoProfilePolicy};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::net::TcpListener;
use tower_http::{cors::CorsLayer, trace::TraceLayer};
use tracing::info;

#[path = "server/admin_api.rs"]
mod admin_api;
#[path = "server/auth.rs"]
mod auth;
#[path = "server/config.rs"]
mod config;
#[path = "server/event_dispatch.rs"]
mod event_dispatch;
#[path = "server/event_hub.rs"]
mod event_hub;
#[path = "server/lifecycle.rs"]
mod lifecycle;
#[path = "server/observability.rs"]
mod observability;
#[path = "server/qoe_controller.rs"]
mod qoe_controller;
#[path = "server/relay_pressure.rs"]
mod relay_pressure;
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
#[path = "server/telemetry.rs"]
mod telemetry;
#[path = "server/ws_connection.rs"]
mod ws_connection;
#[path = "server/ws_events.rs"]
mod ws_events;

use admin_api::{admin_overview, AdminConfig};
use auth::SessionCreationAuth;
use config::{init_logging, Args};
use event_hub::RoomEventHub;
use lifecycle::{run_state_janitor, shutdown_signal};
use observability::{healthz, metrics, readyz};
use qoe_controller::QoeController;
use relay_pressure::run_relay_pressure_controller;
use relay_stats_client::RelayStatsService;
use room_registry::{RegistryPersistence, RegistryStore, RoomRegistry};
use session_api::{create_session, delete_session, load_media_certificate_hash};
use session_registry::SessionRegistry;
use state::AppState;
use ws_connection::ws_handler;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    init_logging(
        "signaling",
        "moqcast_signaling=info,moqcast_signaling_server=info,tower_http=info",
    )?;
    let args = Args::parse();
    let media_certificate_hash =
        load_media_certificate_hash(args.media_certificate_hash.as_deref(), &args.media_cert_pem)
            .await?;
    let registry_persistence = args.registry_path.map(|path| {
        let registry = RegistryStore::load(&path);
        let store = Arc::new(RegistryStore {
            path,
            write_lock: Mutex::new(()),
        });
        (RegistryPersistence::start(store), registry)
    });
    let (registry_persistence, rooms) = registry_persistence
        .map(|(persistence, rooms)| (Some(persistence), rooms))
        .unwrap_or_else(|| (None, RoomRegistry::default()));
    let admin = args
        .admin_secret
        .filter(|secret| !secret.trim().is_empty())
        .map(|secret| AdminConfig { secret });
    let relay_pressure_url = args.relay_pressure_url.filter(|url| !url.trim().is_empty());
    let relay_pressure_enabled = relay_pressure_url.is_some();
    let relay_stats_url = relay_pressure_url.unwrap_or(args.relay_stats_url);
    let relay_stats = if admin.is_some() || relay_pressure_enabled {
        Some(RelayStatsService::new(
            relay_stats_url,
            reqwest::Client::builder()
                .timeout(Duration::from_secs(2))
                .build()?,
        ))
    } else {
        None
    };
    let (shutdown, _) = tokio::sync::watch::channel(false);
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
        events: Arc::new(RoomEventHub::new(256)),
        rooms: Arc::new(Mutex::new(rooms)),
        registry_persistence,
        qoe_controller: Arc::new(Mutex::new(QoeController::default())),
        session_creation_auth: args
            .session_creation_secret
            .filter(|secret| !secret.trim().is_empty())
            .map(|secret| SessionCreationAuth { secret }),
        admin,
        relay_stats,
        relay_pressure_enabled,
        shutdown: shutdown.clone(),
    };
    let web_origin = args.web_origin.parse::<HeaderValue>()?;
    let admin_origin = args.admin_origin.parse::<HeaderValue>()?;
    let app = build_router(state.clone(), web_origin, admin_origin);
    let listener = TcpListener::bind(args.addr).await?;
    let relay_pressure_task = state
        .relay_pressure_enabled
        .then(|| tokio::spawn(run_relay_pressure_controller(state.clone())));
    let relay_stats_task = state.relay_stats.clone().map(|relay_stats| {
        let shutdown = state.shutdown.subscribe();
        tokio::spawn(async move { relay_stats.run(shutdown).await })
    });
    let janitor_task = tokio::spawn(run_state_janitor(state.clone()));
    info!("MoqCast signaling server listening on http://{}", args.addr);
    let server_result = axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal(shutdown.clone()))
        .await;
    shutdown.send_replace(true);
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
    if let Some(persistence) = state.registry_persistence.as_ref() {
        let snapshot = state
            .rooms
            .lock()
            .map_err(|_| anyhow::anyhow!("room registry lock poisoned during shutdown"))?
            .clone();
        persistence.shutdown_and_flush(snapshot).await?;
    }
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
        .route("/v1/ws", get(ws_handler))
        .merge(admin_routes)
        .layer(TraceLayer::new_for_http())
        .layer(cors)
        .with_state(state)
}

#[cfg(test)]
#[path = "server/tests.rs"]
mod tests;
