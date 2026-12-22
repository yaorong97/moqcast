//! Session and WebSocket cleanup at their shared ownership boundary.

use crate::{
    catalog::catalog_service::CatalogService,
    events::{RoomEvent, RoomEventHub},
    session::session_registry::SessionRecord,
};
use moqcast_core::{
    protocol::{ServerSignalingEvent, SessionClosed},
    SessionRole,
};
use std::sync::Arc;

pub(crate) struct SessionCleanup {
    catalog: Arc<CatalogService>,
    events: Arc<RoomEventHub>,
}

impl SessionCleanup {
    pub(crate) fn new(catalog: Arc<CatalogService>, events: Arc<RoomEventHub>) -> Self {
        Self { catalog, events }
    }

    pub(super) fn cleanup_removed_session(&self, record: SessionRecord) {
        if record.role != SessionRole::Publisher {
            return;
        }
        self.catalog
            .remove_session_tracks(&record.room, &record.publisher_id, record.session_id);

        let _ = self.events.send(RoomEvent {
            room: record.room,
            target_publisher_id: None,
            event: ServerSignalingEvent::SessionClosed(SessionClosed {
                session_id: record.session_id.to_string(),
                role: SessionRole::Publisher,
            }),
        });
    }
}
