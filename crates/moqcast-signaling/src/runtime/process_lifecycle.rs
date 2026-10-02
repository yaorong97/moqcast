//! Process shutdown handling and periodic in-memory state cleanup.

use crate::{
    adaptation::qoe_controller::QOE_SAMPLE_TTL, session::session_cleanup::cleanup_removed_session,
    state::AppState,
};
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tracing::{info, warn};

const STATE_JANITOR_INTERVAL: Duration = Duration::from_secs(30);

pub(crate) async fn run_state_janitor(state: AppState) {
    let mut interval = tokio::time::interval(STATE_JANITOR_INTERVAL);
    let mut shutdown = state.shutdown.subscribe();
    if *shutdown.borrow() {
        return;
    }
    loop {
        tokio::select! {
            _ = interval.tick() => prune_expired_state(&state),
            result = shutdown.changed() => {
                if result.is_err() || *shutdown.borrow() {
                    break;
                }
            }
        }
    }
}

pub(crate) async fn shutdown_signal(shutdown: watch::Sender<bool>) {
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

fn prune_expired_state(state: &AppState) {
    let now = Instant::now();
    let expired_sessions = state
        .sessions
        .lock()
        .map(|mut sessions| sessions.drain_expired(now))
        .unwrap_or_default();
    for record in expired_sessions {
        cleanup_removed_session(state, &record);
    }
    if let Ok(mut controller) = state.qoe_controller.lock() {
        controller.prune_stale(now, QOE_SAMPLE_TTL);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::session_service::{SessionService, VideoProfilePolicy};
    use crate::{
        adaptation::qoe_controller::QoeController, catalog::catalog_service::CatalogService,
        catalog::room_registry::RoomRegistry, session::session_registry::SessionRegistry,
        signaling::event_hub::RoomEventHub, state::AppState,
    };
    use std::{
        sync::{Arc, Mutex},
        time::Duration,
    };

    #[tokio::test]
    async fn state_janitor_stops_on_shutdown() {
        let events = Arc::new(RoomEventHub::new(1));
        let state = AppState {
            session_service: Arc::new(SessionService {
                media_endpoint: "https://relay.example.test/moq".to_string(),
                media_certificate_hash: None,
                token_secret: None,
                token_ttl_seconds: 3600,
                max_video_profile: VideoProfilePolicy::default(),
            }),
            sessions: Arc::new(Mutex::new(SessionRegistry::default())),
            events: Arc::clone(&events),
            catalog: Arc::new(CatalogService::new(RoomRegistry::default(), events, None)),
            qoe_controller: Arc::new(Mutex::new(QoeController::default())),
            session_creation_auth: None,
            admin: None,
            relay_stats: None,
            relay_pressure_enabled: false,
            shutdown: tokio::sync::watch::channel(false).0,
        };
        let task = tokio::spawn(run_state_janitor(state.clone()));
        tokio::task::yield_now().await;
        state.shutdown.send_replace(true);

        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .expect("janitor stops promptly")
            .expect("janitor task completes");
    }
}
