use super::{
    session_registry::SessionRecord,
    state::AppState,
    ws_events::{
        server_event_json, ConnectionInfo, ServerSignalingEvent, SessionClosed, SignalingEnvelope,
        TrackEvent,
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
    let removed_tracks = state
        .rooms
        .lock()
        .ok()
        .map(|mut registry| registry.remove_publisher_tracks(&record.room, &record.publisher_id))
        .unwrap_or_default();

    if !removed_tracks.is_empty() {
        state.persist_room_registry();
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
