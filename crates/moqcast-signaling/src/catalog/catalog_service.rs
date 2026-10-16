use crate::{
    catalog::room_registry::{RoomKey, RoomRegistry},
    catalog::room_revision_persistence::RoomRevisionPersistence,
    signaling::event_hub::RoomEventHub,
    signaling::ws_protocol::{
        server_event_json, ServerSignalingEvent, SignalingEnvelope, TrackCatalogEntry,
    },
};
use std::sync::{Arc, RwLock};
use uuid::Uuid;

/// Owns the catalog commit boundary: revision assignment, mutation, broadcast order and
/// persistence are completed while one registry lock is held.
pub(crate) struct CatalogService {
    /// `RwLock<Arc<RoomRegistry>>` lets concurrent read paths
    /// (`registry_snapshot`, `snapshot_with_revision`,
    /// `publisher_publishes_track`, `allow_keyframe_request`)
    /// take a shared lock for an O(1) `Arc::clone` instead of a
    /// full deep clone — the catalog is read on every
    /// `relay_pressure_controller` tick, every `/admin/overview`
    /// request, every `/metrics` probe, and every WS upgrade, so a
    /// `Mutex<RoomRegistry>` was the hot path. The `Arc` is
    /// replaceable: mutations write a new `Arc<RoomRegistry>` and
    /// swap it into the lock, so existing readers keep their
    /// snapshot of the previous state without ever blocking a
    /// writer.
    registry: RwLock<Arc<RoomRegistry>>,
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
            registry: RwLock::new(Arc::new(registry)),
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
        let Ok(snapshot) = self.with_mutated_registry(|registry| {
            registry.remove_session_tracks(room, publisher_id, owner_session_id)
        }) else {
            tracing::warn!("room registry lock poisoned; skipping publisher cleanup");
            return 0;
        };
        for mutation in &snapshot {
            self.broadcast(
                room,
                ServerSignalingEvent::TrackUnpublished(mutation.clone()),
            );
        }
        if !snapshot.is_empty() {
            self.enqueue_snapshot();
        }
        snapshot.len()
    }

    pub(crate) fn snapshot_with_revision(
        &self,
        room: &RoomKey,
    ) -> Option<(u64, Vec<TrackCatalogEntry>)> {
        self.registry.read().ok()?.snapshot_with_revision(room)
    }

    pub(crate) fn publisher_publishes_track(
        &self,
        room: &RoomKey,
        publisher_id: &str,
        track: &str,
    ) -> bool {
        self.registry
            .read()
            .ok()
            .is_some_and(|registry| registry.publisher_publishes_track(room, publisher_id, track))
    }

    pub(crate) fn allow_keyframe_request(
        &self,
        room: &RoomKey,
        publisher: &str,
        track: &str,
    ) -> bool {
        // `allow_keyframe_request` mutates the registry's last-
        // request timestamp. Take a write lock and use
        // `Arc::make_mut` so the mutation lands on the live
        // `Arc<RoomRegistry>` whenever the strong count is 1, and
        // copies (and re-swap) when an external reader is still
        // holding the previous snapshot — which is the same
        // COW pattern `with_mutated_registry` uses.
        let mut guard = match self.registry.write() {
            Ok(guard) => guard,
            Err(_) => return false,
        };
        Arc::make_mut(&mut *guard).allow_keyframe_request(
            room,
            publisher,
            track,
            std::time::Instant::now(),
        )
    }

    /// O(1) `Arc::clone` snapshot. Callers iterate via
    /// `Arc::as_ref()` (or convert to `&RoomRegistry` via `&*`).
    pub(crate) fn registry_snapshot(&self) -> Option<Arc<RoomRegistry>> {
        self.registry.read().ok().map(|guard| Arc::clone(&*guard))
    }

    pub(crate) fn is_available(&self) -> bool {
        self.registry.read().is_ok()
    }

    pub(crate) async fn shutdown_and_flush(&self) -> anyhow::Result<()> {
        let Some(persistence) = self.persistence.as_ref() else {
            return Ok(());
        };
        let snapshot = self
            .registry_snapshot()
            .ok_or_else(|| anyhow::anyhow!("room registry lock poisoned during shutdown"))?;
        // The persistence API takes a `RoomRegistry` by value
        // (its `watch::Sender<Option<RoomRegistry>>` carries an
        // owned snapshot). Unwrap the `Arc` when it's the only
        // remaining owner — fall back to a clone for the common
        // case where readers still hold a clone.
        let owned = Arc::try_unwrap(snapshot).unwrap_or_else(|arc| (*arc).clone());
        persistence.shutdown_and_flush(owned).await
    }

    /// Apply `mutation` to a clone of the current registry and
    /// swap the new `Arc<RoomRegistry>` into the lock. The
    /// `Arc::clone` of the prior state is released as the write
    /// guard drops, but readers that already cloned a reference
    /// keep theirs — the catalog never blocks a reader mid-iteration.
    fn with_mutated_registry<F, R>(&self, mutation: F) -> Result<R, ()>
    where
        F: FnOnce(&mut RoomRegistry) -> R,
    {
        let mut guard = self.registry.write().map_err(|_| ())?;
        let mut next = (**guard).clone();
        let result = mutation(&mut next);
        *guard = Arc::new(next);
        Ok(result)
    }

    fn commit(
        &self,
        room: &RoomKey,
        mutation: impl FnOnce(&mut RoomRegistry) -> Option<ServerSignalingEvent>,
    ) -> bool {
        let event = match self.with_mutated_registry(|registry| mutation(registry)) {
            Ok(Some(event)) => event,
            Ok(None) => return false,
            Err(()) => {
                tracing::warn!("room registry lock poisoned; dropping catalog mutation");
                return false;
            }
        };
        self.broadcast(room, event);
        self.enqueue_snapshot();
        true
    }

    fn commit_batch(
        &self,
        room: &RoomKey,
        mutation: impl FnOnce(&mut RoomRegistry) -> bool,
    ) -> bool {
        let (broadcast_event, mutated) =
            match self.with_mutated_registry(|registry| (mutation(registry), registry.clone())) {
                Ok((true, registry)) => {
                    let (revision, tracks) = match registry.snapshot_with_revision(room) {
                        Some(snapshot) => snapshot,
                        None => return false,
                    };
                    let event = ServerSignalingEvent::RoomSnapshot(
                        crate::signaling::ws_protocol::RoomSnapshot { revision, tracks },
                    );
                    (Some(event), true)
                }
                Ok((false, _)) => (None, false),
                Err(()) => {
                    tracing::warn!("room registry lock poisoned; dropping catalog mutation");
                    return false;
                }
            };
        if !mutated {
            return false;
        }
        if let Some(event) = broadcast_event {
            self.broadcast(room, event);
        }
        self.enqueue_snapshot();
        true
    }

    fn broadcast(&self, room: &RoomKey, event: ServerSignalingEvent) {
        let _ = self.events.send(SignalingEnvelope {
            room: room.clone(),
            target_publisher_id: None,
            text: server_event_json(event),
        });
    }

    /// Enqueue the *current* registry snapshot to the persistence
    /// worker. Reads the `Arc<RoomRegistry>` from under the lock
    /// and hands the persistence layer an owned clone — the
    /// `watch::Sender<Option<RoomRegistry>>` keeps an owned
    /// snapshot, not an `Arc`. The two dereferences peel off the
    /// `RwLockReadGuard` and the `Arc` in turn.
    fn enqueue_snapshot(&self) {
        let Some(persistence) = self.persistence.as_ref() else {
            return;
        };
        let snapshot = match self.registry.read().ok() {
            Some(guard) => (**guard).clone(),
            None => return,
        };
        persistence.enqueue(snapshot);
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
