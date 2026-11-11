use crate::catalog::room_registry::RoomKey;
use axum::http::StatusCode;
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

pub(crate) struct SessionRecord {
    pub(crate) session_id: Uuid,
    pub(crate) room: RoomKey,
    pub(crate) role: SessionRole,
    pub(crate) publisher_id: String,
    pub(crate) user_id: String,
    pub(crate) signaling_ticket: Option<String>,
    pub(crate) active_connection_id: Option<Uuid>,
    pub(crate) expires_at: Instant,
    /// Wall-clock liveness timestamp. Refreshed by the WS handler
    /// on every received frame (Text/Binary/Ping/Pong) and on
    /// every successful Pong round-trip. Read by `drain_idle` so
    /// the janitor can reap half-open connections that never
    /// produced a FIN/RST.
    ///
    /// Wrapped in a `Mutex<Instant>` so the per-frame `touch` can
    /// take the registry's `RwLock` *read* lock to look up the
    /// record, drop the registry lock, and then mutate the
    /// timestamp without ever serialising with concurrent reads
    /// on unrelated sessions. Prior to this change the entire
    /// `Mutex<SessionRegistry>` was held for the duration of
    /// `touch`, so N concurrent WS frames on N different sessions
    /// became serialised.
    pub(crate) last_seen_at: Mutex<Instant>,
}

impl Clone for SessionRecord {
    /// Manual `Clone` because `Mutex<Instant>` does not
    /// implement `Clone`. The clone takes a snapshot of the
    /// current timestamp under the interior lock; if the lock is
    /// poisoned we fall back to `Instant::now()` so the cloned
    /// record still has a well-defined (and conservative —
    /// "just now") timestamp rather than panicking. Only the
    /// janitor and snapshot paths call `clone`, so a stale
    /// "now" on poison does not affect the per-frame `touch`
    /// hot path.
    fn clone(&self) -> Self {
        let last_seen_at = self
            .last_seen_at
            .lock()
            .map(|guard| *guard)
            .unwrap_or_else(|_| Instant::now());
        Self {
            session_id: self.session_id,
            room: self.room.clone(),
            role: self.role,
            publisher_id: self.publisher_id.clone(),
            user_id: self.user_id.clone(),
            signaling_ticket: self.signaling_ticket.clone(),
            active_connection_id: self.active_connection_id,
            expires_at: self.expires_at,
            last_seen_at: Mutex::new(last_seen_at),
        }
    }
}

pub(crate) struct SessionRegistry {
    pub(crate) sessions: HashMap<Uuid, SessionRecord>,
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
    /// Caller holds the registry lock through token creation and insert.
    pub(crate) fn admit(
        &mut self,
        request: &CreateSessionRequest,
        now: Instant,
    ) -> Result<(), StatusCode> {
        if !self.creation_rate.take(1, now) {
            return Err(StatusCode::TOO_MANY_REQUESTS);
        }
        if self.sessions.len() >= MAX_SESSIONS {
            return Err(StatusCode::SERVICE_UNAVAILABLE);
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
        if tenant_count >= MAX_TENANT_SESSIONS
            || room_count >= MAX_ROOM_SESSIONS
            || user_count >= MAX_USER_SESSIONS
        {
            return Err(StatusCode::TOO_MANY_REQUESTS);
        }
        Ok(())
    }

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
                user_id: request.user_id.0.clone(),
                signaling_ticket: Some(response.signaling_ticket.clone()),
                active_connection_id: None,
                expires_at,
                last_seen_at: Mutex::new(Instant::now()),
            },
        );
    }

    /// TTL-filtered lookup. Kept for tests and as the explicit
    /// "valid AND unexpired" surface; `delete_session` uses
    /// `get_raw` so an expired-but-live record can still be
    /// cleaned up. Production callers should reach for
    /// `is_current_connection` or `get_raw` instead.
    #[allow(dead_code)]
    pub(crate) fn get(&self, session_id: &Uuid) -> Option<SessionRecord> {
        self.sessions
            .get(session_id)
            .filter(|record| record.expires_at > Instant::now())
            .cloned()
    }

    /// Read the record without applying the TTL filter. Used by
    /// `delete_session` so an expired-but-live record can still
    /// be cleaned up under HMAC-authenticated control.
    pub(crate) fn get_raw(&self, session_id: &Uuid) -> Option<SessionRecord> {
        self.sessions.get(session_id).cloned()
    }

    /// True iff a record is present and its `active_connection_id`
    /// matches the given connection. Used by `connection_is_current`.
    /// TTL is intentionally ignored: a live connection past
    /// `expires_at` stays current; the janitor separately decides
    /// whether to drain the entry based on `active_connection_id`.
    pub(crate) fn is_current_connection(&self, session_id: &Uuid, connection_id: Uuid) -> bool {
        self.sessions
            .get(session_id)
            .is_some_and(|record| record.active_connection_id == Some(connection_id))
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
        if let Ok(mut last_seen) = record.last_seen_at.lock() {
            *last_seen = Instant::now();
        }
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

    /// Remove and return records whose `expires_at` has passed AND that
    /// have no active signaling connection. A live connection
    /// (`active_connection_id.is_some()`) keeps the entry in the registry
    /// even past `expires_at`; the relay-side media-token expiry plus the
    /// client's reconnect loop cover eventual teardown. The
    /// `expires_at == now` boundary is preserved (matches the existing
    /// test).
    pub(crate) fn drain_expired(&mut self, now: Instant) -> Vec<SessionRecord> {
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
    ///
    /// The `RwLock<SessionRegistry>` contract means `touch` is
    /// called under a *read* lock by the WS handler — only the
    /// interior `Mutex<Instant>` is taken for writing. Concurrent
    /// touches on different sessions are no longer serialised.
    pub(crate) fn touch(&self, session_id: &Uuid) {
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
    pub(crate) fn drain_idle(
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
mod tests {
    use super::*;
    use crate::tests::session_record;

    #[test]
    fn session_admission_enforces_user_room_tenant_and_global_quotas() {
        let request = crate::tests::valid_session_request();
        for (count, expected) in [
            (MAX_USER_SESSIONS, StatusCode::TOO_MANY_REQUESTS),
            (MAX_ROOM_SESSIONS, StatusCode::TOO_MANY_REQUESTS),
            (MAX_TENANT_SESSIONS, StatusCode::TOO_MANY_REQUESTS),
            (MAX_SESSIONS, StatusCode::SERVICE_UNAVAILABLE),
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
                registry.remove(&id);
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
            Err(StatusCode::TOO_MANY_REQUESTS)
        );
        assert!(registry
            .admit(&request, now + Duration::from_secs(1))
            .is_ok());
    }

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

    #[test]
    fn session_registry_drain_skips_live_connections() {
        use std::time::Duration;
        let mut registry = SessionRegistry::default();
        let now = Instant::now();

        // Live-but-expired publisher: drain must NOT remove it.
        let live_id = Uuid::new_v4();
        let mut live = session_record(live_id, SessionRole::Publisher, "publisher-1");
        live.expires_at = now;
        live.active_connection_id = Some(Uuid::new_v4());
        registry.sessions.insert(live_id, live);

        // Idle-expired publisher: drain MUST remove it.
        let idle_id = Uuid::new_v4();
        let mut idle = session_record(idle_id, SessionRole::Publisher, "publisher-2");
        idle.expires_at = now;
        idle.active_connection_id = None;
        registry.sessions.insert(idle_id, idle);

        // Live-but-not-yet-expired subscriber: drain must NOT remove it
        // (sanity check that the new conjunction does not over-drain).
        let future_id = Uuid::new_v4();
        let mut future = session_record(future_id, SessionRole::Subscriber, "viewer-1");
        future.expires_at = now + Duration::from_secs(60);
        future.active_connection_id = Some(Uuid::new_v4());
        registry.sessions.insert(future_id, future);

        let removed = registry.drain_expired(now);

        assert_eq!(removed.len(), 1, "only the idle-expired record drains");
        assert_eq!(removed[0].session_id, idle_id);
        assert_eq!(registry.sessions.len(), 2);
        assert!(registry.sessions.contains_key(&live_id));
        assert!(registry.sessions.contains_key(&future_id));
        assert!(!registry.sessions.contains_key(&idle_id));
    }

    #[test]
    fn session_registry_is_current_connection_ignores_ttl() {
        let session_id = Uuid::new_v4();
        let connection_id = Uuid::new_v4();
        let mut registry = SessionRegistry::default();
        let mut record = session_record(session_id, SessionRole::Publisher, "publisher-1");
        record.expires_at = Instant::now(); // expired
        record.active_connection_id = Some(connection_id);
        registry.sessions.insert(session_id, record);

        assert!(registry.is_current_connection(&session_id, connection_id));
        // A different connection_id is not current.
        assert!(!registry.is_current_connection(&session_id, Uuid::new_v4()));
        // A missing session is not current.
        assert!(!registry.is_current_connection(&Uuid::new_v4(), connection_id));
    }

    #[test]
    fn session_registry_get_still_filters_expired_records() {
        let session_id = Uuid::new_v4();
        let connection_id = Uuid::new_v4();
        let mut registry = SessionRegistry::default();
        let mut record = session_record(session_id, SessionRole::Publisher, "publisher-1");
        record.expires_at = Instant::now(); // expired
        record.active_connection_id = Some(connection_id);
        registry.sessions.insert(session_id, record);

        assert!(registry.get(&session_id).is_none());
        // Ownership ignores TTL, so the live-but-expired record is
        // still considered current — this is the gap that P2 #1 closed.
        assert!(registry.is_current_connection(&session_id, connection_id));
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
    fn drain_idle_returns_live_but_quiet_records() {
        let mut registry = SessionRegistry::default();
        let now = Instant::now();

        let quiet_id = Uuid::new_v4();
        let mut quiet = session_record(quiet_id, SessionRole::Publisher, "publisher-1");
        *quiet.last_seen_at.lock().unwrap() = now - Duration::from_secs(60);
        quiet.active_connection_id = Some(Uuid::new_v4());
        registry.sessions.insert(quiet_id, quiet);

        let fresh_id = Uuid::new_v4();
        let mut fresh = session_record(fresh_id, SessionRole::Publisher, "publisher-2");
        *fresh.last_seen_at.lock().unwrap() = now;
        fresh.active_connection_id = Some(Uuid::new_v4());
        registry.sessions.insert(fresh_id, fresh);

        let removed = registry.drain_idle(now, Duration::from_secs(30));
        assert_eq!(removed.len(), 1, "only the quiet record drains");
        assert_eq!(removed[0].session_id, quiet_id);
        assert!(!registry.sessions.contains_key(&quiet_id));
        assert!(registry.sessions.contains_key(&fresh_id));
    }

    #[test]
    fn drain_idle_does_not_touch_records_without_a_connection() {
        let mut registry = SessionRegistry::default();
        let now = Instant::now();
        let idle_id = Uuid::new_v4();
        let mut idle = session_record(idle_id, SessionRole::Publisher, "publisher-1");
        *idle.last_seen_at.lock().unwrap() = now - Duration::from_secs(60);
        idle.active_connection_id = None;
        registry.sessions.insert(idle_id, idle);

        let removed = registry.drain_idle(now, Duration::from_secs(30));
        assert!(removed.is_empty());
        assert!(registry.sessions.contains_key(&idle_id));
    }

    #[test]
    fn drain_idle_does_not_touch_fresh_records() {
        let mut registry = SessionRegistry::default();
        let now = Instant::now();
        let id = Uuid::new_v4();
        let mut record = session_record(id, SessionRole::Publisher, "publisher-1");
        *record.last_seen_at.lock().unwrap() = now - Duration::from_secs(5);
        record.active_connection_id = Some(Uuid::new_v4());
        registry.sessions.insert(id, record);

        let removed = registry.drain_idle(now, Duration::from_secs(30));
        assert!(removed.is_empty());
        assert!(registry.sessions.contains_key(&id));
    }

    #[test]
    fn touch_updates_last_seen_at() {
        let mut registry = SessionRegistry::default();
        let id = Uuid::new_v4();
        let record = session_record(id, SessionRole::Publisher, "publisher-1");
        *record.last_seen_at.lock().unwrap() = Instant::now() - Duration::from_secs(60);
        registry.sessions.insert(id, record);
        let before = *registry
            .sessions
            .get(&id)
            .unwrap()
            .last_seen_at
            .lock()
            .unwrap();
        // Yield to ensure the clock advances measurably on coarse timers.
        std::thread::sleep(Duration::from_millis(5));
        registry.touch(&id);
        let after = *registry
            .sessions
            .get(&id)
            .unwrap()
            .last_seen_at
            .lock()
            .unwrap();
        assert!(after > before);
    }

    #[test]
    fn touch_is_noop_for_missing_session() {
        let registry = SessionRegistry::default();
        registry.touch(&Uuid::new_v4());
        assert!(registry.sessions.is_empty());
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
        // The returned clone must reflect the fresh timestamp; the
        // registry entry must match it.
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

    #[test]
    fn get_raw_returns_expired_records() {
        let id = Uuid::new_v4();
        let mut registry = SessionRegistry::default();
        let mut record = session_record(id, SessionRole::Publisher, "publisher-1");
        record.expires_at = Instant::now();
        registry.sessions.insert(id, record);

        assert!(
            registry.get(&id).is_none(),
            "TTL-filtered get hides expired"
        );
        assert!(
            registry.get_raw(&id).is_some(),
            "get_raw returns the record regardless of TTL"
        );
    }
}
