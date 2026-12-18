//! Session and WebSocket cleanup at their shared ownership boundary.

use crate::{
    session::session_registry::SessionRecord,
    signaling::{event_hub::SignalingEnvelope, ws_protocol::server_event_json},
    state::AppState,
};
use moqcast_core::{
    protocol::{ServerSignalingEvent, SessionClosed},
    SessionRole,
};
use std::time::{Duration, Instant};
use tracing::info;
use uuid::Uuid;

/// Four missed 15-second WebSocket heartbeats indicate a stale connection.
const IDLE_CONNECTION_THRESHOLD: Duration = Duration::from_secs(60);

pub(crate) fn cleanup_socket_session(state: &AppState, session_id: Uuid, connection_id: Uuid) {
    let Some(record) = state
        .sessions
        .write()
        .ok()
        .and_then(|mut sessions| sessions.remove_if_connection(&session_id, connection_id))
    else {
        return;
    };
    cleanup_removed_session(state, &record);
}

pub(crate) fn cleanup_session_record(state: &AppState, record: &SessionRecord) {
    let removed = state
        .sessions
        .write()
        .ok()
        .and_then(|mut sessions| sessions.remove(&record.session_id));
    if let Some(record) = removed {
        cleanup_removed_session(state, &record);
    }
}

pub(crate) fn prune_stale_sessions(state: &AppState, now: Instant) {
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

    // The expiration pass handles sessions without a connection. This pass
    // also reaps half-open connections whose last frame is too old.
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
}

fn cleanup_removed_session(state: &AppState, record: &SessionRecord) {
    if record.role != SessionRole::Publisher {
        return;
    }
    state
        .catalog
        .remove_session_tracks(&record.room, &record.publisher_id, record.session_id);

    let Some(text) = server_event_json(ServerSignalingEvent::SessionClosed(SessionClosed {
        session_id: record.session_id.to_string(),
        role: SessionRole::Publisher,
    })) else {
        return;
    };
    let _ = state.events.send(SignalingEnvelope {
        room: record.room.clone(),
        target_publisher_id: None,
        text,
    });
}
