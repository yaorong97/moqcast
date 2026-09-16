use super::RoomKey;
use moqcast_core::{CreateSessionRequest, CreateSessionResponse, SessionRole};
use std::collections::HashMap;
use uuid::Uuid;

#[derive(Clone)]
pub(super) struct SessionRecord {
    pub(super) session_id: Uuid,
    pub(super) room: RoomKey,
    pub(super) role: SessionRole,
    pub(super) publisher_id: String,
}

#[derive(Default)]
pub(super) struct SessionRegistry {
    pub(super) sessions: HashMap<Uuid, SessionRecord>,
}

impl SessionRegistry {
    pub(super) fn insert(
        &mut self,
        request: &CreateSessionRequest,
        response: &CreateSessionResponse,
    ) {
        self.sessions.insert(
            response.session_id,
            SessionRecord {
                session_id: response.session_id,
                room: RoomKey {
                    tenant_id: request.tenant_id.clone(),
                    room_id: request.room_id.0.clone(),
                },
                role: request.role,
                publisher_id: response.namespace.publisher_id.0.clone(),
            },
        );
    }

    pub(super) fn get(&self, session_id: &Uuid) -> Option<SessionRecord> {
        self.sessions.get(session_id).cloned()
    }

    pub(super) fn remove(&mut self, session_id: &Uuid) -> Option<SessionRecord> {
        self.sessions.remove(session_id)
    }
}
