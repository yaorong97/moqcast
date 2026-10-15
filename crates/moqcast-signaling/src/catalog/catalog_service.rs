use crate::{
    catalog::room_registry::{RoomKey, RoomRegistry},
    catalog::room_revision_persistence::RoomRevisionPersistence,
    signaling::event_hub::RoomEventHub,
    signaling::ws_protocol::{
        server_event_json, ServerSignalingEvent, SignalingEnvelope, TrackCatalogEntry,
    },
};
use std::sync::{Arc, Mutex};
use uuid::Uuid;

/// Owns the catalog commit boundary: revision assignment, mutation, broadcast order and
/// persistence are completed while one registry lock is held.
pub(crate) struct CatalogService {
    registry: Mutex<RoomRegistry>,
    events: Arc<RoomEventHub>,
    persistence: Option<RoomRevisionPersistence>,
}

impl CatalogService {
    pub(crate) fn new(
        registry: RoomRegistry,
        events: Arc<RoomEventHub>,
        persistence: Option<RoomRevisionPersistence>,
    ) -> Self {
        Self {
            registry: Mutex::new(registry),
            events,
            persistence,
        }
    }

    pub(crate) fn publish_track(
        &self,
        room: &RoomKey,
        owner_session_id: Uuid,
        track: TrackCatalogEntry,
    ) -> bool {
        self.commit(room, |registry| {
            registry
                .publish_track(room, track, owner_session_id)
                .map(ServerSignalingEvent::TrackPublished)
        })
    }

    pub(crate) fn unpublish_track(
        &self,
        room: &RoomKey,
        owner_session_id: Uuid,
        track: &TrackCatalogEntry,
    ) -> bool {
        self.commit(room, |registry| {
            registry
                .unpublish_track(room, track, owner_session_id)
                .map(ServerSignalingEvent::TrackUnpublished)
        })
    }

    pub(crate) fn publish_tracks(
        &self,
        room: &RoomKey,
        owner_session_id: Uuid,
        tracks: &[TrackCatalogEntry],
    ) -> bool {
        self.commit_batch(room, |registry| {
            registry.publish_tracks(room, tracks, owner_session_id)
        })
    }

    pub(crate) fn unpublish_tracks(
        &self,
        room: &RoomKey,
        owner_session_id: Uuid,
        tracks: &[TrackCatalogEntry],
    ) -> bool {
        self.commit_batch(room, |registry| {
            if tracks.is_empty() || tracks.len() > super::room_registry::MAX_BATCH_TRACKS {
                return false;
            }
            for track in tracks {
                registry.unpublish_track(room, track, owner_session_id);
            }
            true
        })
    }

    pub(crate) fn remove_session_tracks(
        &self,
        room: &RoomKey,
        publisher_id: &str,
        owner_session_id: Uuid,
    ) -> usize {
        let Ok(mut registry) = self.registry.lock() else {
            tracing::warn!("room registry lock poisoned; skipping publisher cleanup");
            return 0;
        };
        let mutations = registry.remove_session_tracks(room, publisher_id, owner_session_id);
        for mutation in &mutations {
            self.broadcast(
                room,
                ServerSignalingEvent::TrackUnpublished(mutation.clone()),
            );
        }
        if !mutations.is_empty() {
            self.enqueue_snapshot(&registry);
        }
        mutations.len()
    }

    pub(crate) fn snapshot_with_revision(
        &self,
        room: &RoomKey,
    ) -> Option<(u64, Vec<TrackCatalogEntry>)> {
        self.registry.lock().ok()?.snapshot_with_revision(room)
    }

    pub(crate) fn publisher_publishes_track(
        &self,
        room: &RoomKey,
        publisher_id: &str,
        track: &str,
    ) -> bool {
        self.registry
            .lock()
            .ok()
            .is_some_and(|registry| registry.publisher_publishes_track(room, publisher_id, track))
    }

    pub(crate) fn allow_keyframe_request(
        &self,
        room: &RoomKey,
        publisher: &str,
        track: &str,
    ) -> bool {
        self.registry.lock().ok().is_some_and(|mut registry| {
            registry.allow_keyframe_request(room, publisher, track, std::time::Instant::now())
        })
    }

    pub(crate) fn registry_snapshot(&self) -> Option<RoomRegistry> {
        self.registry.lock().ok().map(|registry| registry.clone())
    }

    pub(crate) fn is_available(&self) -> bool {
        self.registry.lock().is_ok()
    }

    pub(crate) async fn shutdown_and_flush(&self) -> anyhow::Result<()> {
        let Some(persistence) = self.persistence.as_ref() else {
            return Ok(());
        };
        let snapshot = self
            .registry_snapshot()
            .ok_or_else(|| anyhow::anyhow!("room registry lock poisoned during shutdown"))?;
        persistence.shutdown_and_flush(snapshot).await
    }

    fn commit(
        &self,
        room: &RoomKey,
        mutation: impl FnOnce(&mut RoomRegistry) -> Option<ServerSignalingEvent>,
    ) -> bool {
        let Ok(mut registry) = self.registry.lock() else {
            tracing::warn!("room registry lock poisoned; dropping catalog mutation");
            return false;
        };
        let Some(event) = mutation(&mut registry) else {
            return false;
        };
        self.broadcast(room, event);
        self.enqueue_snapshot(&registry);
        true
    }

    fn commit_batch(
        &self,
        room: &RoomKey,
        mutation: impl FnOnce(&mut RoomRegistry) -> bool,
    ) -> bool {
        let Ok(mut registry) = self.registry.lock() else {
            tracing::warn!("room registry lock poisoned; dropping catalog mutation");
            return false;
        };
        if !mutation(&mut registry) {
            return false;
        }
        let Some((revision, tracks)) = registry.snapshot_with_revision(room) else {
            return false;
        };
        self.broadcast(
            room,
            ServerSignalingEvent::RoomSnapshot(crate::signaling::ws_protocol::RoomSnapshot {
                revision,
                tracks,
            }),
        );
        self.enqueue_snapshot(&registry);
        true
    }

    fn broadcast(&self, room: &RoomKey, event: ServerSignalingEvent) {
        let _ = self.events.send(SignalingEnvelope {
            room: room.clone(),
            target_publisher_id: None,
            text: server_event_json(event),
        });
    }

    fn enqueue_snapshot(&self, registry: &RoomRegistry) {
        if let Some(persistence) = self.persistence.as_ref() {
            persistence.enqueue(registry.clone());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::{room, track};

    #[tokio::test]
    async fn catalog_events_and_snapshots_share_one_revision_order() {
        let events = Arc::new(RoomEventHub::new(4));
        let room = room("live_123");
        let mut receiver = events.subscribe(&room);
        let catalog = CatalogService::new(RoomRegistry::default(), events, None);
        let owner = Uuid::new_v4();
        let first = track("publisher-1", "camera/main/video");
        let second = track("publisher-1", "microphone/main/audio");

        assert!(catalog.publish_track(&room, owner, first));
        assert!(catalog.publish_track(&room, owner, second));

        for expected_revision in [1, 2] {
            let envelope = receiver.recv().await.expect("receive catalog event");
            let message = serde_json::from_str::<
                crate::signaling::ws_protocol::ServerSignalingMessage,
            >(&envelope.text)
            .expect("parse catalog event");
            let crate::signaling::ws_protocol::ServerSignalingEvent::TrackPublished(event) =
                message.event
            else {
                panic!("expected track.published event");
            };
            assert_eq!(event.revision, expected_revision);
        }
        assert_eq!(catalog.snapshot_with_revision(&room).unwrap().0, 2);
    }
}
