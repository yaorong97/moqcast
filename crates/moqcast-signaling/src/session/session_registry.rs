use crate::catalog::room_registry::RoomKey;
use moqcast_core::{CreateSessionRequest, CreateSessionResponse, SessionRole};
use std::{collections::HashMap, time::Instant};
use uuid::Uuid;

#[derive(Clone)]
pub(crate) struct SessionRecord {
    pub(crate) session_id: Uuid,
    pub(crate) room: RoomKey,
    pub(crate) role: SessionRole,
    pub(crate) publisher_id: String,
    pub(crate) signaling_ticket: Option<String>,
    pub(crate) active_connection_id: Option<Uuid>,
    pub(crate) expires_at: Instant,
}

#[derive(Default)]
pub(crate) struct SessionRegistry {
    pub(crate) sessions: HashMap<Uuid, SessionRecord>,
}

impl SessionRegistry {
    pub(crate) fn insert(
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
                signaling_ticket: Some(response.signaling_ticket.clone()),
                active_connection_id: None,
                expires_at,
            },
        );
    }

    pub(crate) fn get(&self, session_id: &Uuid) -> Option<SessionRecord> {
        self.sessions
            .get(session_id)
            .filter(|record| record.expires_at > Instant::now())
            .cloned()
    }

    pub(crate) fn remove(&mut self, session_id: &Uuid) -> Option<SessionRecord> {
        self.sessions.remove(session_id)
    }

    pub(crate) fn claim_connection_with_ticket(
        &mut self,
        session_id: &Uuid,
        signaling_ticket: &str,
        connection_id: Uuid,
    ) -> Option<SessionRecord> {
        let record = self.sessions.get_mut(session_id)?;
        if record.expires_at <= Instant::now()
            || record.signaling_ticket.as_deref() != Some(signaling_ticket)
        {
            return None;
        }
        record.signaling_ticket = None;
        record.active_connection_id = Some(connection_id);
        Some(record.clone())
    }

    pub(crate) fn remove_if_connection(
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

    pub(crate) fn drain_expired(&mut self, now: Instant) -> Vec<SessionRecord> {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::session_record;

    #[test]
    fn session_registry_removes_session_once() {
        let session_id = Uuid::new_v4();
        let mut registry = SessionRegistry::default();
        registry.sessions.insert(
            session_id,
            session_record(session_id, SessionRole::Publisher, "publisher-1"),
        );

        assert!(registry.remove(&session_id).is_some());
        assert!(registry.remove(&session_id).is_none());
    }

    #[test]
    fn signaling_ticket_is_single_use() {
        let session_id = Uuid::new_v4();
        let first_connection = Uuid::new_v4();
        let second_connection = Uuid::new_v4();
        let mut registry = SessionRegistry::default();
        registry.sessions.insert(
            session_id,
            session_record(session_id, SessionRole::Publisher, "publisher-1"),
        );

        registry
            .claim_connection_with_ticket(&session_id, "test-ticket", first_connection)
            .expect("claim first connection with ticket");
        assert!(registry
            .claim_connection_with_ticket(&session_id, "test-ticket", second_connection)
            .is_none());

        assert_eq!(
            registry
                .get(&session_id)
                .and_then(|record| record.active_connection_id),
            Some(first_connection)
        );
        assert!(registry
            .remove_if_connection(&session_id, first_connection)
            .is_some());
    }

    #[test]
    fn session_registry_drains_expired_sessions() {
        let session_id = Uuid::new_v4();
        let mut record = session_record(session_id, SessionRole::Publisher, "publisher-1");
        record.expires_at = Instant::now();
        let mut registry = SessionRegistry::default();
        registry.sessions.insert(session_id, record);

        assert!(registry.get(&session_id).is_none());
        let expired = registry.drain_expired(Instant::now());
        assert_eq!(expired.len(), 1);
        assert!(registry.sessions.is_empty());
    }
}
