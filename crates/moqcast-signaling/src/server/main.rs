use axum::{
    http::{HeaderValue, Method},
    routing::{delete, get, post},
    Router,
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::net::TcpListener;
use tower_http::{cors::CorsLayer, trace::TraceLayer};
use tracing::info;

mod adaptation;
mod admin_api;
mod auth;
mod catalog_service;
mod config;
mod event_dispatch;
mod event_hub;
mod media_certificate_hash;
mod observability;
mod process_lifecycle;
mod qoe_controller;
mod qoe_signal;
mod relay_pressure_controller;
mod relay_pressure_policy;
mod relay_stats_service;
mod room_registry;
mod room_revision_persistence;
mod session_api;
mod session_cleanup;
mod session_registry;
mod session_service;
mod state;
mod telemetry;
mod ws_connection;
mod ws_protocol;

use admin_api::{admin_overview, AdminConfig};
use auth::SessionCreationAuthConfig;
use catalog_service::CatalogService;
use config::Args;
use event_hub::RoomEventHub;
use media_certificate_hash::load_media_certificate_hash;
use moqcast_observability::init_logging;
use observability::{healthz, metrics, readyz};
use process_lifecycle::{run_state_janitor, shutdown_signal};
use qoe_controller::QoeController;
use relay_pressure_controller::run_relay_pressure_controller;
use relay_stats_service::RelayStatsService;
use room_registry::RoomRegistry;
use room_revision_persistence::{RoomRevisionPersistence, RoomRevisionStore};
use session_api::{create_session, delete_session};
use session_registry::SessionRegistry;
use session_service::{SessionService, VideoProfilePolicy};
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
        load_media_certificate_hash(args.media_certificate_hash.as_deref(), &args.media_cert_pem)?;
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
    let admin = args
        .admin_secret
        .filter(|secret| !secret.trim().is_empty())
        .map(|secret| AdminConfig { secret });
    let relay_pressure_url = args.relay_pressure_url.filter(|url| !url.trim().is_empty());
    let relay_pressure_enabled = relay_pressure_url.is_some();
    let relay_stats_url = relay_pressure_url.unwrap_or(args.relay_stats_url);
    let relay_stats = if admin.is_some() || relay_pressure_enabled {
        Some(
            RelayStatsService::new(
                relay_stats_url,
                reqwest::Client::builder()
                    .timeout(Duration::from_secs(2))
                    .build()?,
            )
            .with_access_token(args.relay_stats_token),
        )
    } else {
        None
    };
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
        sessions: Arc::new(Mutex::new(SessionRegistry::default())),
        events: Arc::clone(&events),
        catalog: Arc::new(CatalogService::new(
            rooms,
            events,
            room_revision_persistence,
        )),
        qoe_controller: Arc::new(Mutex::new(QoeController::default())),
        session_creation_auth: args
            .session_creation_secret
            .filter(|secret| !secret.trim().is_empty())
            .map(|secret| SessionCreationAuthConfig { secret }),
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
        .route("/v1/ws", get(ws_handler))
        .merge(admin_routes)
        .layer(TraceLayer::new_for_http())
        .layer(cors)
        .with_state(state)
}

#[cfg(test)]
mod tests;
