//! Owns the session registry and serializes admission, connection claims and removal.

use super::{
    auth::{claims_match_session_record, verified_session_claims},
    session_registry::{AdmissionError, SessionRegistry},
    AuthenticatedConnection, SessionCleanup, SessionFactory,
};
use moqcast_core::{CreateSessionRequest, CreateSessionResponse, MediaTokenError};
use std::{
    sync::RwLock,
    time::{Duration, Instant},
};
use tracing::info;
use uuid::Uuid;

const IDLE_CONNECTION_THRESHOLD: Duration = Duration::from_secs(60);

#[derive(Debug)]
pub(crate) enum SessionError {
    Unavailable,
    Unauthorized,
    Admission(AdmissionError),
    Signing(MediaTokenError),
}

pub(super) enum DeleteAuthorization<'a> {
    Admin,
    MediaToken(&'a str),
}

pub(crate) struct SessionManager {
    registry: RwLock<SessionRegistry>,
    factory: SessionFactory,
    cleanup: SessionCleanup,
}

impl SessionManager {
    pub(crate) fn new(factory: SessionFactory, cleanup: SessionCleanup) -> Self {
        Self {
            registry: RwLock::new(SessionRegistry::default()),
            factory,
            cleanup,
        }
    }

    pub(crate) fn session_count(&self) -> Option<usize> {
        Some(self.registry.read().ok()?.session_count())
    }

    pub(crate) fn create(
        &self,
        request: &CreateSessionRequest,
        media_certificate_hash: Option<[u8; 32]>,
    ) -> Result<CreateSessionResponse, SessionError> {
        // Keep quota checks and registration atomic across concurrent requests.
        let mut registry = self
            .registry
            .write()
            .map_err(|_| SessionError::Unavailable)?;
        registry
            .admit(request, Instant::now())
            .map_err(SessionError::Admission)?;
        let response = self
            .factory
            .create_session(request, media_certificate_hash)
            .map_err(SessionError::Signing)?;
        let expires_at = Instant::now()
            .checked_add(Duration::from_secs(self.factory.token_ttl_seconds))
            .unwrap_or_else(Instant::now);
        registry.insert(request, &response, expires_at);
        Ok(response)
    }

    pub(crate) fn claim_connection(
        &self,
        session_id: Uuid,
        ticket: &str,
    ) -> Result<AuthenticatedConnection, SessionError> {
        let connection_id = Uuid::new_v4();
        let mut registry = self
            .registry
            .write()
            .map_err(|_| SessionError::Unavailable)?;
        let record = registry
            .claim_connection_with_ticket(&session_id, ticket, connection_id)
            .ok_or(SessionError::Unauthorized)?;
        Ok(AuthenticatedConnection {
            session_id,
            connection_id,
            room: record.room.clone(),
            role: record.role,
            publisher_id: record.publisher_id.clone(),
        })
    }

    pub(crate) fn is_current(&self, connection: &AuthenticatedConnection) -> bool {
        self.with_current_connection(connection, || ()).is_some()
    }

    /// Hold ownership through a synchronous publisher commit. Removal waits for
    /// this read lock, then releases its write lock before catalog cleanup.
    pub(crate) fn with_current_connection<T>(
        &self,
        connection: &AuthenticatedConnection,
        action: impl FnOnce() -> T,
    ) -> Option<T> {
        let registry = self.registry.read().ok()?;
        registry
            .is_current_connection(&connection.session_id, connection.connection_id)
            .then(action)
    }

    pub(crate) fn touch(&self, session_id: &Uuid) {
        if let Ok(registry) = self.registry.read() {
            registry.touch(session_id);
        }
    }

    pub(super) fn delete(
        &self,
        session_id: Uuid,
        authorization: DeleteAuthorization<'_>,
    ) -> Result<(), SessionError> {
        let claims = match authorization {
            DeleteAuthorization::Admin => None,
            DeleteAuthorization::MediaToken(token) => Some(
                verified_session_claims(self.factory.token_secret.as_deref(), session_id, token)
                    .ok_or(SessionError::Unauthorized)?,
            ),
        };
        let removed = {
            // Preserve the idempotent DELETE response when lookup is unavailable.
            let Ok(mut registry) = self.registry.write() else {
                tracing::warn!("session registry unavailable during deletion");
                return Ok(());
            };
            let Some(record) = registry.get_raw(&session_id) else {
                return Ok(());
            };
            if claims
                .as_ref()
                .is_some_and(|claims| !claims_match_session_record(claims, record))
            {
                return Err(SessionError::Unauthorized);
            }
            registry.remove(&session_id)
        };
        if let Some(record) = removed {
            self.cleanup.cleanup_removed_session(record);
        }
        Ok(())
    }

    pub(crate) fn close_connection(&self, session_id: Uuid, connection_id: Uuid) {
        let removed = self
            .registry
            .write()
            .ok()
            .and_then(|mut registry| registry.remove_if_connection(&session_id, connection_id));
        if let Some(record) = removed {
            self.cleanup.cleanup_removed_session(record);
        }
    }

    pub(crate) fn prune_stale_sessions(&self, now: Instant) {
        let (expired, idle) = {
            let Ok(mut registry) = self.registry.write() else {
                return;
            };
            (
                registry.drain_expired(now),
                registry.drain_idle(now, IDLE_CONNECTION_THRESHOLD),
            )
        };
        if !expired.is_empty() {
            info!(
                count = expired.len(),
                "evicted expired idle signaling sessions"
            );
        }
        if !idle.is_empty() {
            info!(
                count = idle.len(),
                threshold_seconds = IDLE_CONNECTION_THRESHOLD.as_secs(),
                "evicted idle signaling connections"
            );
        }
        for record in expired.into_iter().chain(idle) {
            self.cleanup.cleanup_removed_session(record);
        }
    }
}

#[cfg(test)]
impl SessionManager {
    pub(crate) fn expire_for_test(&self, session_id: &Uuid) {
        self.registry.write().unwrap().expire(session_id);
    }

    pub(crate) fn poison_for_test(&self) {
        let _guard = self.registry.write().unwrap();
        panic!("poison session registry for the test");
    }
}
