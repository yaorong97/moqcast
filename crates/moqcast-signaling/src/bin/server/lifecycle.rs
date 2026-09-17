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
use uuid::Uuid;

const STATE_JANITOR_INTERVAL: Duration = Duration::from_secs(30);

pub(super) async fn run_state_janitor(state: AppState) {
    let mut interval = tokio::time::interval(STATE_JANITOR_INTERVAL);
    loop {
        interval.tick().await;
        prune_expired_state(&state);
    }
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
    let session_id = connection
        .session_id
        .as_deref()
        .and_then(|session_id| Uuid::parse_str(session_id).ok())?;
    let connection_id = connection.connection_id?;
    state
        .sessions
        .lock()
        .ok()
        .and_then(|mut sessions| sessions.remove_if_connection(&session_id, connection_id))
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
