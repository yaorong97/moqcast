use crate::room::RoomKey;
use moqcast_base::rate_limit::TokenBucket;
use moqcast_core::{CreateSessionRequest, CreateSessionResponse, SessionRole};
use std::{
    collections::HashMap,
    sync::Mutex,
    time::{Duration, Instant},
};
use uuid::Uuid;

const MAX_SESSIONS: usize = 16_384;
const MAX_TENANT_SESSIONS: usize = 4096;
const MAX_ROOM_SESSIONS: usize = 1024;
const MAX_USER_SESSIONS: usize = 16;

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum AdmissionError {
    RateLimited,
    CapacityExceeded,
    TenantQuotaExceeded,
    RoomQuotaExceeded,
    UserQuotaExceeded,
}

pub(super) struct SessionRecord {
    pub(super) session_id: Uuid,
    pub(super) room: RoomKey,
    pub(super) role: SessionRole,
    pub(super) publisher_id: String,
    user_id: String,
    signaling_ticket: Option<String>,
    active_connection_id: Option<Uuid>,
    expires_at: Instant,
    /// Per-record locking lets independent connections refresh liveness under
    /// a shared registry read lock.
    last_seen_at: Mutex<Instant>,
}

pub(super) struct SessionRegistry {
    sessions: HashMap<Uuid, SessionRecord>,
    creation_rate: TokenBucket,
}

impl Default for SessionRegistry {
    fn default() -> Self {
        Self {
            sessions: HashMap::new(),
            creation_rate: TokenBucket::new(200, 100),
        }
    }
}

impl SessionRegistry {
    pub(super) fn session_count(&self) -> usize {
        self.sessions.len()
    }

    /// Caller holds the registry lock through token creation and insert.
    pub(super) fn admit(
        &mut self,
        request: &CreateSessionRequest,
        now: Instant,
    ) -> Result<(), AdmissionError> {
        if !self.creation_rate.take(1, now) {
            return Err(AdmissionError::RateLimited);
        }
        if self.sessions.len() >= MAX_SESSIONS {
            return Err(AdmissionError::CapacityExceeded);
        }
        let tenant = self
            .sessions
            .values()
            .filter(|s| s.room.tenant_id == request.tenant_id);
        let tenant_count = tenant.clone().count();
        let room_count = tenant
            .clone()
            .filter(|s| s.room.room_id == request.room_id.0)
            .count();
        let user_count = tenant.filter(|s| s.user_id == request.user_id.0).count();
        if tenant_count >= MAX_TENANT_SESSIONS {
            return Err(AdmissionError::TenantQuotaExceeded);
        }
        if room_count >= MAX_ROOM_SESSIONS {
            return Err(AdmissionError::RoomQuotaExceeded);
        }
        if user_count >= MAX_USER_SESSIONS {
            return Err(AdmissionError::UserQuotaExceeded);
        }
        Ok(())
    }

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
                user_id: request.user_id.0.clone(),
                signaling_ticket: Some(response.signaling_ticket.clone()),
                active_connection_id: None,
                expires_at,
                last_seen_at: Mutex::new(Instant::now()),
            },
        );
    }

    #[cfg(test)]
    fn get(&self, session_id: &Uuid) -> Option<&SessionRecord> {
        self.get_raw(session_id)
            .filter(|record| record.expires_at > Instant::now())
    }

    #[cfg(test)]
    pub(super) fn expire(&mut self, session_id: &Uuid) {
        self.sessions
            .get_mut(session_id)
            .expect("registered session")
            .expires_at = Instant::now();
        assert!(self.get(session_id).is_none());
    }

    /// Deletion must also find live sessions past their ticket TTL.
    pub(super) fn get_raw(&self, session_id: &Uuid) -> Option<&SessionRecord> {
        self.sessions.get(session_id)
    }

    /// A claimed connection remains current past the initial ticket TTL.
    pub(super) fn is_current_connection(&self, session_id: &Uuid, connection_id: Uuid) -> bool {
        self.sessions
            .get(session_id)
            .is_some_and(|record| record.active_connection_id == Some(connection_id))
    }

    pub(super) fn remove(&mut self, session_id: &Uuid) -> Option<SessionRecord> {
        self.sessions.remove(session_id)
    }

    pub(super) fn claim_connection_with_ticket(
        &mut self,
        session_id: &Uuid,
        signaling_ticket: &str,
        connection_id: Uuid,
    ) -> Option<&SessionRecord> {
        let record = self.sessions.get_mut(session_id)?;
        if record.expires_at <= Instant::now()
            || record.signaling_ticket.as_deref() != Some(signaling_ticket)
        {
            return None;
        }
        record.signaling_ticket = None;
        record.active_connection_id = Some(connection_id);
        if let Ok(mut last_seen) = record.last_seen_at.lock() {
            *last_seen = Instant::now();
        }
        Some(record)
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

    /// Remove and return records whose `expires_at` has passed AND that
    /// have no active signaling connection. A live connection
    /// (`active_connection_id.is_some()`) keeps the entry in the registry
    /// even past `expires_at`; the relay-side media-token expiry plus the
    /// client's reconnect loop cover eventual teardown. The
    /// `expires_at == now` boundary is preserved (matches the existing
    /// test).
    pub(super) fn drain_expired(&mut self, now: Instant) -> Vec<SessionRecord> {
        let expired = self
            .sessions
            .iter()
            .filter_map(|(session_id, record)| {
                (record.expires_at <= now && record.active_connection_id.is_none())
                    .then_some(*session_id)
            })
            .collect::<Vec<_>>();
        expired
            .into_iter()
            .filter_map(|session_id| self.sessions.remove(&session_id))
            .collect()
    }

    /// Update the liveness timestamp for a record. No-op if
    /// missing. Called from the WS handler on every received
    /// frame and on every Pong response.
    pub(super) fn touch(&self, session_id: &Uuid) {
        if let Some(record) = self.sessions.get(session_id) {
            if let Ok(mut last_seen) = record.last_seen_at.lock() {
                *last_seen = Instant::now();
            }
        }
    }

    /// Remove and return live records whose `last_seen_at` is
    /// older than `idle_threshold`. Symmetric to `drain_expired`.
    /// The janitor follows up with `cleanup_removed_session` to
    /// clear the catalog and broadcast a `SessionClosed` event
    /// for publishers.
    pub(super) fn drain_idle(
        &mut self,
        now: Instant,
        idle_threshold: Duration,
    ) -> Vec<SessionRecord> {
        let idle = self
            .sessions
            .iter()
            .filter_map(|(session_id, record)| {
                let last_seen = record
                    .last_seen_at
                    .lock()
                    .ok()
                    .map(|guard| *guard)
                    .unwrap_or(now);
                (record.active_connection_id.is_some()
                    && now.duration_since(last_seen) >= idle_threshold)
                    .then_some(*session_id)
            })
            .collect::<Vec<_>>();
        idle.into_iter()
            .filter_map(|session_id| self.sessions.remove(&session_id))
            .collect()
    }
}

#[cfg(test)]
pub(super) fn session_record(
    session_id: Uuid,
    role: SessionRole,
    publisher_id: &str,
) -> SessionRecord {
    SessionRecord {
        session_id,
        room: crate::tests::room("live_123"),
        role,
        publisher_id: publisher_id.to_string(),
        user_id: "test-user".into(),
        signaling_ticket: Some("test-ticket".to_string()),
        active_connection_id: None,
        expires_at: Instant::now() + Duration::from_secs(3_600),
        last_seen_at: std::sync::Mutex::new(Instant::now()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_admission_enforces_user_room_tenant_and_global_quotas() {
        let request = crate::tests::valid_session_request();
        for (count, expected) in [
            (MAX_USER_SESSIONS, AdmissionError::UserQuotaExceeded),
            (MAX_ROOM_SESSIONS, AdmissionError::RoomQuotaExceeded),
            (MAX_TENANT_SESSIONS, AdmissionError::TenantQuotaExceeded),
            (MAX_SESSIONS, AdmissionError::CapacityExceeded),
        ] {
            let mut registry = SessionRegistry::default();
            for i in 0..count {
                let id = Uuid::new_v4();
                let mut record = session_record(id, SessionRole::Subscriber, "publisher-1");
                record.user_id = if count == MAX_USER_SESSIONS {
                    request.user_id.0.clone()
                } else {
                    format!("user-{i}")
                };
                if count >= MAX_TENANT_SESSIONS {
                    record.room.room_id = format!("room-{i}");
                }
                if count == MAX_SESSIONS {
                    record.room.tenant_id = format!("tenant-{i}");
                }
                registry.sessions.insert(id, record);
            }
            assert_eq!(registry.admit(&request, Instant::now()), Err(expected));
            if count == MAX_USER_SESSIONS {
                let id = *registry.sessions.keys().next().unwrap();
                assert!(registry.remove(&id).is_some());
                assert!(registry.remove(&id).is_none());
                assert!(registry.admit(&request, Instant::now()).is_ok());
            }
        }
    }

    #[test]
    fn session_creation_burst_is_limited_and_refills() {
        let mut registry = SessionRegistry::default();
        let request = crate::tests::valid_session_request();
        let now = Instant::now();
        for _ in 0..200 {
            assert!(registry.admit(&request, now).is_ok());
        }
        assert_eq!(
            registry.admit(&request, now),
            Err(AdmissionError::RateLimited)
        );
        assert!(registry
            .admit(&request, now + Duration::from_secs(1))
            .is_ok());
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
    fn drain_expired_removes_only_expired_sessions_without_a_connection() {
        let mut registry = SessionRegistry::default();
        let now = Instant::now();
        let mut expected = Vec::new();
        for expired in [false, true] {
            for connected in [false, true] {
                let id = Uuid::new_v4();
                let mut record = session_record(id, SessionRole::Publisher, "publisher-1");
                record.expires_at = if expired {
                    now
                } else {
                    now + Duration::from_secs(60)
                };
                record.active_connection_id = connected.then(Uuid::new_v4);
                registry.sessions.insert(id, record);
                if expired {
                    assert!(registry.get(&id).is_none());
                    assert_eq!(registry.get_raw(&id).unwrap().session_id, id);
                }
                if expired && !connected {
                    expected.push(id);
                }
            }
        }

        let removed = registry.drain_expired(now);
        assert_eq!(
            removed
                .iter()
                .map(|record| record.session_id)
                .collect::<Vec<_>>(),
            expected
        );
        assert_eq!(registry.sessions.len(), 3);
        assert!(!registry.sessions.contains_key(&expected[0]));
        assert!(registry.drain_expired(now).is_empty());
    }

    #[test]
    fn expired_live_session_is_current_and_raw_lookup_bypasses_ttl() {
        let session_id = Uuid::new_v4();
        let connection_id = Uuid::new_v4();
        let mut registry = SessionRegistry::default();
        let mut record = session_record(session_id, SessionRole::Publisher, "publisher-1");
        record.expires_at = Instant::now();
        record.active_connection_id = Some(connection_id);
        registry.sessions.insert(session_id, record);

        assert!(registry.get(&session_id).is_none());
        assert_eq!(
            registry.get_raw(&session_id).unwrap().session_id,
            session_id
        );
        assert!(registry.is_current_connection(&session_id, connection_id));
        assert!(!registry.is_current_connection(&session_id, Uuid::new_v4()));
        assert!(!registry.is_current_connection(&Uuid::new_v4(), connection_id));
    }

    #[test]
    fn session_registry_remove_if_connection_clears_a_failed_upgrade_claim() {
        let session_id = Uuid::new_v4();
        let connection_id = Uuid::new_v4();
        let mut registry = SessionRegistry::default();
        let mut record = session_record(session_id, SessionRole::Publisher, "publisher-1");
        record.active_connection_id = Some(connection_id);
        registry.sessions.insert(session_id, record);

        let removed = registry.remove_if_connection(&session_id, connection_id);
        assert!(removed.is_some());
        assert!(registry.sessions.is_empty());

        // The ticket is no longer held, so a second claim succeeds
        // (mimics the user retrying after a failed upgrade).
        let mut record = session_record(session_id, SessionRole::Publisher, "publisher-1");
        record.signaling_ticket = Some("test-ticket".into());
        registry.sessions.insert(session_id, record);
        assert!(registry
            .claim_connection_with_ticket(&session_id, "test-ticket", Uuid::new_v4())
            .is_some());
    }

    #[test]
    fn drain_idle_requires_a_connection_and_reaching_the_idle_threshold() {
        let mut registry = SessionRegistry::default();
        let now = Instant::now();
        let threshold = Duration::from_secs(30);
        let mut expected = Vec::new();
        for connected in [false, true] {
            for age in [0, 5, 29, 30, 60] {
                let id = Uuid::new_v4();
                let mut record = session_record(id, SessionRole::Publisher, "publisher-1");
                *record.last_seen_at.lock().unwrap() = now - Duration::from_secs(age);
                record.active_connection_id = connected.then(Uuid::new_v4);
                registry.sessions.insert(id, record);

                let should_remove = connected && age >= 30;
                expected.push((id, should_remove, connected, age));
            }
        }
        let removed = registry.drain_idle(now, threshold);
        assert_eq!(removed.len(), 2);
        for (id, should_remove, connected, age) in expected {
            assert_eq!(
                removed.iter().any(|record| record.session_id == id),
                should_remove,
                "connected={connected}, age={age}"
            );
            assert_eq!(registry.sessions.contains_key(&id), !should_remove);
        }
    }

    #[test]
    fn touch_refreshes_last_seen_and_ignores_missing_sessions() {
        let mut registry = SessionRegistry::default();
        let id = Uuid::new_v4();
        let record = session_record(id, SessionRole::Publisher, "publisher-1");
        *record.last_seen_at.lock().unwrap() = Instant::now() - Duration::from_secs(60);
        registry.sessions.insert(id, record);

        let before = Instant::now();
        registry.touch(&id);
        let after = Instant::now();
        let stored = *registry.get_raw(&id).unwrap().last_seen_at.lock().unwrap();
        assert!((before..=after).contains(&stored));

        registry.touch(&Uuid::new_v4());
        assert_eq!(registry.sessions.len(), 1);
        assert_eq!(
            *registry.get_raw(&id).unwrap().last_seen_at.lock().unwrap(),
            stored
        );
    }

    #[test]
    fn claim_connection_with_ticket_resets_last_seen_at() {
        let mut registry = SessionRegistry::default();
        let id = Uuid::new_v4();
        let record = session_record(id, SessionRole::Publisher, "publisher-1");
        *record.last_seen_at.lock().unwrap() = Instant::now() - Duration::from_secs(60);
        registry.sessions.insert(id, record);

        let claimed = registry
            .claim_connection_with_ticket(&id, "test-ticket", Uuid::new_v4())
            .expect("claim succeeds");
        let claimed_at = *claimed.last_seen_at.lock().unwrap();
        assert!(claimed_at > Instant::now() - Duration::from_secs(5));
        let stored = *registry
            .sessions
            .get(&id)
            .unwrap()
            .last_seen_at
            .lock()
            .unwrap();
        assert_eq!(stored, claimed_at);
    }
}
