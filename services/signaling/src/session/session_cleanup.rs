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
use uuid::Uuid;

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

pub(crate) fn cleanup_removed_session(state: &AppState, record: &SessionRecord) {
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
