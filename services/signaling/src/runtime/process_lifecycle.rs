//! Process shutdown handling and periodic in-memory state cleanup.

use crate::{
    adaptation::qoe_controller::QOE_SAMPLE_TTL, session::session_cleanup::cleanup_removed_session,
    state::AppState,
};
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tracing::{info, warn};

const STATE_JANITOR_INTERVAL: Duration = Duration::from_secs(30);
/// Live signaling connections that have not produced a frame
/// (Text/Binary/Ping/Pong) for at least this long are reaped.
/// Pairs with the 15s application-level heartbeat in
/// `ws_connection::handle_socket` (4 missed heartbeats). Tuned
/// to be lenient for low-frequency signaling (still-image
/// publishers, 1 fps bursts); a false positive triggers the
/// client's reconnect loop.
const IDLE_CONNECTION_THRESHOLD: Duration = Duration::from_secs(60);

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
        .write()
        .map(|mut sessions| sessions.drain_expired(now))
        .unwrap_or_default();
    if !expired_sessions.is_empty() {
        info!(
            count = expired_sessions.len(),
            "evicted expired idle signaling sessions"
        );
    }
    for record in expired_sessions {
        cleanup_removed_session(state, &record);
    }

    // Drop half-open connections whose `last_seen_at` is older
    // than `IDLE_CONNECTION_THRESHOLD`. The catalog and
    // SessionClosed broadcast are handled by
    // `cleanup_removed_session`. Disjoint with `drain_expired`:
    // this pass requires `active_connection_id.is_some()`.
    let idle_sessions = state
        .sessions
        .write()
        .map(|mut sessions| sessions.drain_idle(now, IDLE_CONNECTION_THRESHOLD))
        .unwrap_or_default();
    if !idle_sessions.is_empty() {
        info!(
            count = idle_sessions.len(),
            threshold_seconds = IDLE_CONNECTION_THRESHOLD.as_secs(),
            "evicted idle signaling connections"
        );
    }
    for record in idle_sessions {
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
        sync::{Arc, Mutex, RwLock},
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
            sessions: Arc::new(RwLock::new(SessionRegistry::default())),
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

    /// P2 #2 fix: a half-open connection (live in the registry
    /// but the client process is gone, no FIN/RST reached the
    /// server) is reaped by `drain_idle` after
    /// `IDLE_CONNECTION_THRESHOLD`. Pre-fix, the liveness-skip
    /// introduced by the previous round left such records
    /// forever.
    #[tokio::test]
    async fn janitor_drains_a_half_open_connection() {
        use crate::session::session_registry::SessionRecord;
        use moqcast_core::SessionRole;
        use std::time::Instant;
        use uuid::Uuid;

        let events = Arc::new(RoomEventHub::new(1));
        let state = AppState {
            session_service: Arc::new(SessionService {
                media_endpoint: "https://relay.example.test/moq".to_string(),
                media_certificate_hash: None,
                token_secret: None,
                token_ttl_seconds: 3600,
                max_video_profile: VideoProfilePolicy::default(),
            }),
            sessions: Arc::new(RwLock::new(SessionRegistry::default())),
            events: Arc::clone(&events),
            catalog: Arc::new(CatalogService::new(RoomRegistry::default(), events, None)),
            qoe_controller: Arc::new(Mutex::new(QoeController::default())),
            session_creation_auth: None,
            admin: None,
            relay_stats: None,
            relay_pressure_enabled: false,
            shutdown: tokio::sync::watch::channel(false).0,
        };
        let session_id = Uuid::new_v4();
        let now = Instant::now();
        let stale = now - IDLE_CONNECTION_THRESHOLD - Duration::from_secs(1);

        // Plant a live-but-stale record: connection_id set,
        // last_seen_at well past the threshold. This is the state
        // that would arise from a network drop without FIN/RST.
        state
            .sessions
            .write()
            .expect("registry lock")
            .sessions
            .insert(
                session_id,
                SessionRecord {
                    session_id,
                    room: crate::tests::room("live_123"),
                    role: SessionRole::Publisher,
                    publisher_id: "publisher-1".to_string(),
                    user_id: "test-user".into(),
                    signaling_ticket: None,
                    active_connection_id: Some(Uuid::new_v4()),
                    expires_at: now + Duration::from_secs(3600),
                    last_seen_at: std::sync::Mutex::new(stale),
                },
            );

        prune_expired_state(&state);

        assert!(
            !state
                .sessions
                .read()
                .expect("registry lock")
                .sessions
                .contains_key(&session_id),
            "stale record is reaped by drain_idle"
        );
    }
}
