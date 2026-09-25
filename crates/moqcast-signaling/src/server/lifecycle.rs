use super::{
    event_dispatch::server_event_json,
    qoe_controller::QOE_SAMPLE_TTL,
    room_registry::persist_room_registry,
    session_registry::SessionRecord,
    state::AppState,
    ws_events::{
        ConnectionInfo, ServerSignalingEvent, SessionClosed, SignalingEnvelope, TrackEvent,
    },
};
use moqcast_core::SessionRole;
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tracing::{info, warn};

const STATE_JANITOR_INTERVAL: Duration = Duration::from_secs(30);

pub(super) async fn run_state_janitor(state: AppState) {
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

pub(super) async fn shutdown_signal(shutdown: watch::Sender<bool>) {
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
        finalize_removed_session(state, &record);
    }
    if let Ok(mut controller) = state.qoe_controller.lock() {
        controller.prune_stale(now, QOE_SAMPLE_TTL);
    }
}

pub(super) fn finalize_socket(state: &AppState, connection: &ConnectionInfo) {
    let Some(record) = remove_session_by_connection(state, connection) else {
        return;
    };
    finalize_removed_session(state, &record);
}

fn finalize_removed_session(state: &AppState, record: &SessionRecord) {
    if record.role != SessionRole::Publisher {
        return;
    }
    let removed_tracks = state
        .rooms
        .lock()
        .ok()
        .map(|mut registry| registry.remove_publisher_tracks(&record.room, &record.publisher_id))
        .unwrap_or_default();

    if !removed_tracks.is_empty() {
        persist_room_registry(state);
    }

    for track in removed_tracks {
        let text = server_event_json(ServerSignalingEvent::TrackUnpublished(TrackEvent { track }));
        let _ = state.events.send(SignalingEnvelope {
            room: record.room.clone(),
            target_publisher_id: None,
            text,
        });
    }

    let text = server_event_json(ServerSignalingEvent::SessionClosed(SessionClosed {
        session_id: record.session_id.to_string(),
        role: SessionRole::Publisher,
    }));
    let _ = state.events.send(SignalingEnvelope {
        room: record.room.clone(),
        target_publisher_id: None,
        text,
    });
}

fn remove_session_by_connection(
    state: &AppState,
    connection: &ConnectionInfo,
) -> Option<SessionRecord> {
    state.sessions.lock().ok().and_then(|mut sessions| {
        sessions.remove_if_connection(&connection.session_id, connection.connection_id)
    })
}

pub(super) fn finalize_session_record(state: &AppState, record: &SessionRecord) {
    let removed = state
        .sessions
        .lock()
        .ok()
        .and_then(|mut sessions| sessions.remove(&record.session_id));
    if let Some(record) = removed {
        finalize_removed_session(state, &record);
    }
}
