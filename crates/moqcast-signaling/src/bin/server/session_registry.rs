use super::room_registry::RoomKey;
use moqcast_core::{CreateSessionRequest, CreateSessionResponse, SessionRole};
use std::{collections::HashMap, time::Instant};
use uuid::Uuid;

#[derive(Clone)]
pub(super) struct SessionRecord {
    pub(super) session_id: Uuid,
    pub(super) room: RoomKey,
    pub(super) role: SessionRole,
    pub(super) publisher_id: String,
    pub(super) active_connection_id: Option<Uuid>,
    pub(super) expires_at: Instant,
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
        expires_at: Instant,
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
                active_connection_id: None,
                expires_at,
            },
        );
    }

    pub(super) fn get(&self, session_id: &Uuid) -> Option<SessionRecord> {
        self.sessions
            .get(session_id)
            .filter(|record| record.expires_at > Instant::now())
            .cloned()
    }

    pub(super) fn remove(&mut self, session_id: &Uuid) -> Option<SessionRecord> {
        self.sessions.remove(session_id)
    }

    pub(super) fn claim_connection(
        &mut self,
        session_id: &Uuid,
        connection_id: Uuid,
    ) -> Option<SessionRecord> {
        let record = self.sessions.get_mut(session_id)?;
        if record.expires_at <= Instant::now() {
            return None;
        }
        record.active_connection_id = Some(connection_id);
        Some(record.clone())
    }

    pub(super) fn remove_if_connection(
        &mut self,
        session_id: &Uuid,
        connection_id: Uuid,
    ) -> Option<SessionRecord> {
        let is_owner = self
            .sessions
            .get(session_id)
            .is_some_and(|record| record.active_connection_id == Some(connection_id));
        is_owner.then(|| self.sessions.remove(session_id)).flatten()
    }

    pub(super) fn drain_expired(&mut self, now: Instant) -> Vec<SessionRecord> {
        let expired = self
            .sessions
            .iter()
            .filter_map(|(session_id, record)| (record.expires_at <= now).then_some(*session_id))
            .collect::<Vec<_>>();
        expired
            .into_iter()
            .filter_map(|session_id| self.sessions.remove(&session_id))
            .collect()
    }
}
