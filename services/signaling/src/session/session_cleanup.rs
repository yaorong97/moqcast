//! Session and WebSocket cleanup at their shared ownership boundary.

use crate::{
    catalog::catalog_service::CatalogService,
    events::{RoomEvent, RoomEventHub},
    session::session_registry::{SessionRecord, SessionRegistry},
};
use moqcast_core::{
    protocol::{ServerSignalingEvent, SessionClosed},
    SessionRole,
};
use std::{
    sync::{Arc, RwLock},
    time::{Duration, Instant},
};
use tracing::info;
use uuid::Uuid;

/// Four missed 15-second WebSocket heartbeats indicate a stale connection.
const IDLE_CONNECTION_THRESHOLD: Duration = Duration::from_secs(60);

pub(crate) struct SessionCleanup {
    sessions: Arc<RwLock<SessionRegistry>>,
    catalog: Arc<CatalogService>,
    events: Arc<RoomEventHub>,
}

impl SessionCleanup {
    pub(crate) fn new(
        sessions: Arc<RwLock<SessionRegistry>>,
        catalog: Arc<CatalogService>,
        events: Arc<RoomEventHub>,
    ) -> Self {
        Self {
            sessions,
            catalog,
            events,
        }
    }

    pub(crate) fn cleanup_socket_session(&self, session_id: Uuid, connection_id: Uuid) {
        let Some(record) = self
            .sessions
            .write()
            .ok()
            .and_then(|mut sessions| sessions.remove_if_connection(&session_id, connection_id))
        else {
            return;
        };
        self.cleanup_removed_session(&record);
    }

    pub(crate) fn cleanup_session_record(&self, record: &SessionRecord) {
        let removed = self
            .sessions
            .write()
            .ok()
            .and_then(|mut sessions| sessions.remove(&record.session_id));
        if let Some(record) = removed {
            self.cleanup_removed_session(&record);
        }
    }

    pub(crate) fn prune_stale_sessions(&self, now: Instant) {
        let expired_sessions = self
            .sessions
            .write()
            .map(|mut sessions| sessions.drain_expired(now))
            .unwrap_or_default();
        if !expired_sessions.is_empty() {
            info!(
                count = expired_sessions.len(),
                "evicted expired idle signaling sessions"
            );
        }
        for record in expired_sessions {
            self.cleanup_removed_session(&record);
        }

        // The expiration pass handles sessions without a connection. This pass
        // also reaps half-open connections whose last frame is too old.
        let idle_sessions = self
            .sessions
            .write()
            .map(|mut sessions| sessions.drain_idle(now, IDLE_CONNECTION_THRESHOLD))
            .unwrap_or_default();
        if !idle_sessions.is_empty() {
            info!(
                count = idle_sessions.len(),
                threshold_seconds = IDLE_CONNECTION_THRESHOLD.as_secs(),
                "evicted idle signaling connections"
            );
        }
        for record in idle_sessions {
            self.cleanup_removed_session(&record);
        }
    }

    fn cleanup_removed_session(&self, record: &SessionRecord) {
        if record.role != SessionRole::Publisher {
            return;
        }
        self.catalog
            .remove_session_tracks(&record.room, &record.publisher_id, record.session_id);

        let _ = self.events.send(RoomEvent {
            room: record.room.clone(),
            target_publisher_id: None,
            event: ServerSignalingEvent::SessionClosed(SessionClosed {
                session_id: record.session_id.to_string(),
                role: SessionRole::Publisher,
            }),
        });
    }
}
