//! Session and WebSocket cleanup at their shared ownership boundary.

use super::{
    session_registry::SessionRecord,
    state::AppState,
    ws_events::{
        server_event_json, ConnectionInfo, ServerSignalingEvent, SessionClosed, SignalingEnvelope,
    },
};
use moqcast_core::SessionRole;

pub(super) fn finalize_socket(state: &AppState, connection: &ConnectionInfo) {
    let Some(record) = state.sessions.lock().ok().and_then(|mut sessions| {
        sessions.remove_if_connection(&connection.session_id, connection.connection_id)
    }) else {
        return;
    };
    finalize_removed_session(state, &record);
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

pub(super) fn finalize_removed_session(state: &AppState, record: &SessionRecord) {
    if record.role != SessionRole::Publisher {
        return;
    }
    state
        .catalog
        .remove_session_tracks(&record.room, &record.publisher_id, record.session_id);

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
