use crate::{
    catalog::room_registry::RoomRegistry,
    catalog::room_revision_persistence::RoomRevisionPersistence,
    events::{RoomEvent, RoomEventHub},
    room::RoomKey,
};
use moqcast_core::protocol::{RoomSnapshot, ServerSignalingEvent, TrackCatalogEntry};
use std::sync::{Arc, RwLock, RwLockWriteGuard};
use uuid::Uuid;

/// Mutations, broadcasts and persistence enqueues share one write lock.
/// The persistence worker performs serialization and disk I/O separately.
pub(crate) struct CatalogService {
    /// Readers and the persistence worker can retain an immutable snapshot
    /// after releasing the registry lock.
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
        let mut guard = match self.registry.write() {
            Ok(guard) => guard,
            Err(_) => {
                tracing::warn!("room registry lock poisoned; skipping publisher cleanup");
                return 0;
            }
        };
        let removed =
            Arc::make_mut(&mut guard).remove_session_tracks(room, publisher_id, owner_session_id);
        let count = removed.len();
        for mutation in removed {
            self.broadcast(room, ServerSignalingEvent::TrackUnpublished(mutation));
        }
        if count > 0 {
            self.enqueue_snapshot(&guard);
        }
        count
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
        // Updating the cooldown must preserve outstanding snapshots.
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

    pub(crate) fn counts(&self) -> Option<(usize, usize)> {
        let registry = self.registry_snapshot()?;
        Some((registry.active_room_count(), registry.track_count()))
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
        persistence.shutdown_and_flush(snapshot).await
    }

    fn commit(
        &self,
        room: &RoomKey,
        mutation: impl FnOnce(&mut RoomRegistry) -> Option<ServerSignalingEvent>,
    ) -> bool {
        // The "mutation + broadcast" sequence is one critical
        // section: if we drop the write lock between them, a
        // concurrent `commit()` for the same room can win the
        // race, enqueue its higher-revision broadcast first, and
        // the receiver will permanently drop our lower-revision
        // event as stale. Hold the write lock across the
        // broadcast call so the catalog's revision sequence is
        // exactly the order the broadcast channel observes.
        let mut guard = match self.registry.write() {
            Ok(guard) => guard,
            Err(_) => {
                tracing::warn!("room registry lock poisoned; dropping catalog mutation");
                return false;
            }
        };
        let mut next = (**guard).clone();
        let event = match mutation(&mut next) {
            Some(event) => event,
            None => return false,
        };
        *guard = Arc::new(next);
        self.broadcast(room, event);
        self.enqueue_snapshot(&guard);
        true
    }

    fn commit_batch(
        &self,
        room: &RoomKey,
        mutation: impl FnOnce(&mut RoomRegistry) -> bool,
    ) -> bool {
        // Same critical-section discipline as `commit()`: the
        // broadcast of the snapshot revision must land in the
        // broadcast channel in the same order as the registry
        // mutations. Without holding the write lock across the
        // broadcast, two concurrent batches can produce snapshot
        // events whose revisions are out of order.
        let mut guard = match self.registry.write() {
            Ok(guard) => guard,
            Err(_) => {
                tracing::warn!("room registry lock poisoned; dropping catalog mutation");
                return false;
            }
        };
        let mut next = (**guard).clone();
        if !mutation(&mut next) {
            return false;
        }
        *guard = Arc::new(next);
        let (revision, tracks) = match (**guard).snapshot_with_revision(room) {
            Some(snapshot) => snapshot,
            None => return false,
        };
        let event = ServerSignalingEvent::RoomSnapshot(RoomSnapshot { revision, tracks });
        self.broadcast(room, event);
        self.enqueue_snapshot(&guard);
        true
    }

    fn broadcast(&self, room: &RoomKey, event: ServerSignalingEvent) {
        let _ = self.events.send(RoomEvent {
            room: room.clone(),
            target_publisher_id: None,
            event,
        });
    }

    // A watch channel keeps the last send. Releasing the write lock before
    // sending could let an older snapshot overwrite a newer commit.
    fn enqueue_snapshot(&self, guard: &RwLockWriteGuard<'_, Arc<RoomRegistry>>) {
        if let Some(persistence) = &self.persistence {
            persistence.enqueue(Arc::clone(guard));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::{room, track};
    use std::time::Duration;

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
            let ServerSignalingEvent::TrackPublished(event) = envelope.event else {
                panic!("expected track.published event");
            };
            assert_eq!(event.revision, expected_revision);
        }
        assert_eq!(catalog.snapshot_with_revision(&room).unwrap().0, 2);
    }

    /// P1 #3 regression: `remove_session_tracks` (the publisher
    /// cleanup path) used `with_mutated_registry`, which released
    /// the write lock before broadcasting. A concurrent
    /// `commit()` from a different publisher could win the
    /// broadcast race, enqueue its higher-revision
    /// `TrackPublished` first, and the receiver's revision-based
    /// de-duplication would permanently drop the cleanup's
    /// lower-revision `TrackUnpublished`. The fix holds the write
    /// lock across the broadcast loop. This test interleaves
    /// `publish_track` and `remove_session_tracks` for the same
    /// room on disjoint publishers and asserts the broadcast
    /// sequence is strictly monotonic.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_publish_and_cleanup_broadcast_in_revision_order() {
        let events = Arc::new(RoomEventHub::new(128));
        let room = room("live_123");
        let mut receiver = events.subscribe(&room);
        let catalog = Arc::new(CatalogService::new(
            RoomRegistry::default(),
            Arc::clone(&events),
            None,
        ));
        // Two publisher identities so the cleanup path
        // (publisher_id == "publisher-1") never accidentally
        // drops tracks owned by the other.
        // Keep both publication bursts below the per-publisher track quota.
        const N_PUBLISH: usize = 16;
        const N_CLEANUP: usize = 32;
        let owner_p1 = Uuid::new_v4();
        let owner_p2 = Uuid::new_v4();
        let mut handles = Vec::with_capacity(N_PUBLISH + N_CLEANUP);
        for i in 0..N_PUBLISH {
            let catalog = Arc::clone(&catalog);
            let room = room.clone();
            // Half the tracks go to publisher-1 (cleanup target),
            // half to publisher-2 (stays alive).
            let (owner, publisher_id) = if i % 2 == 0 {
                (owner_p1, "publisher-1")
            } else {
                (owner_p2, "publisher-2")
            };
            handles.push(tokio::spawn(async move {
                let entry = track(publisher_id, &format!("camera/main/video/{i}"));
                assert!(catalog.publish_track(&room, owner, entry));
            }));
        }
        for handle in handles.drain(..) {
            handle.await.expect("publish task");
        }
        // Now race `remove_session_tracks` against a fresh
        // burst of `publish_track` calls. The cleanup targets
        // publisher-1 (half the registered tracks); the publish
        // burst targets publisher-2. The interleaving stresses
        // the broadcast-order race that the fix closes.
        for _ in 0..N_CLEANUP {
            let catalog = Arc::clone(&catalog);
            let room = room.clone();
            handles.push(tokio::spawn(async move {
                catalog.remove_session_tracks(&room, "publisher-1", owner_p1);
            }));
        }
        for i in 0..N_PUBLISH {
            let catalog = Arc::clone(&catalog);
            let room = room.clone();
            handles.push(tokio::spawn(async move {
                let entry = track("publisher-2", &format!("camera/main/video/round2/{i}"));
                assert!(catalog.publish_track(&room, owner_p2, entry));
            }));
        }
        for handle in handles {
            handle.await.expect("racing task");
        }
        // All producers have completed, so every synchronous broadcast must
        // already be queued. Missing events and receiver lag are failures.
        let mut last_revision = 0u64;
        let mut published = 0;
        let mut unpublished = std::collections::HashSet::new();
        loop {
            let envelope = match receiver.try_recv() {
                Ok(envelope) => envelope,
                Err(tokio::sync::broadcast::error::TryRecvError::Empty) => break,
                Err(error) => panic!("catalog events must not be lost: {error}"),
            };
            let revision = match envelope.event {
                ServerSignalingEvent::TrackPublished(event) => {
                    published += 1;
                    event.revision
                }
                ServerSignalingEvent::TrackUnpublished(event) => {
                    assert_eq!(event.track.namespace.publisher_id, "publisher-1");
                    assert!(unpublished.insert(event.track.track));
                    event.revision
                }
                other => panic!("unexpected catalog event: {other:?}"),
            };
            assert_eq!(
                revision,
                last_revision + 1,
                "catalog revisions must be contiguous"
            );
            last_revision = revision;
        }
        assert_eq!(published, N_PUBLISH * 2);
        let expected_removed = (0..N_PUBLISH)
            .step_by(2)
            .map(|i| format!("camera/main/video/{i}"))
            .collect();
        assert_eq!(unpublished, expected_removed);
        assert_eq!(last_revision, (N_PUBLISH * 2 + N_PUBLISH / 2) as u64);

        let (revision, tracks) = catalog.snapshot_with_revision(&room).unwrap();
        assert_eq!(revision, last_revision);
        assert!(tracks
            .iter()
            .all(|track| track.namespace.publisher_id == "publisher-2"));
        let remaining = tracks
            .into_iter()
            .map(|track| track.track)
            .collect::<std::collections::HashSet<_>>();
        let expected_remaining = (1..N_PUBLISH)
            .step_by(2)
            .map(|i| format!("camera/main/video/{i}"))
            .chain((0..N_PUBLISH).map(|i| format!("camera/main/video/round2/{i}")))
            .collect();
        assert_eq!(remaining, expected_remaining);
    }

    /// P1 #2 regression: two concurrent `commit()` calls for the
    /// same room must broadcast their events in revision order.
    /// Pre-fix, `commit()` dropped the write lock before
    /// `broadcast()`, so a higher-revision event could be enqueued
    /// in the broadcast channel before a lower-revision one and
    /// the receiver would drop the lower-revision event as stale
    /// based on its `revision` field. The fix holds the write
    /// lock across `broadcast()`; this test fans out N concurrent
    /// `publish_track` calls and asserts the broadcast sequence is
    /// strictly monotonic.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_commits_broadcast_in_revision_order() {
        let events = Arc::new(RoomEventHub::new(64));
        let room = room("live_123");
        let mut receiver = events.subscribe(&room);
        let catalog = Arc::new(CatalogService::new(
            RoomRegistry::default(),
            Arc::clone(&events),
            None,
        ));
        const N: usize = 32;
        let owner = Uuid::new_v4();
        let mut handles = Vec::with_capacity(N);
        for i in 0..N {
            let catalog = Arc::clone(&catalog);
            let room = room.clone();
            handles.push(tokio::spawn(async move {
                let entry = track("publisher-1", &format!("camera/main/video/{i}"));
                catalog.publish_track(&room, owner, entry);
            }));
        }
        for handle in handles {
            handle.await.expect("publish task");
        }
        let mut last_revision = 0u64;
        for _ in 0..N {
            let envelope = tokio::time::timeout(Duration::from_secs(2), receiver.recv())
                .await
                .expect("receive catalog event before timeout")
                .expect("catalog event");
            let ServerSignalingEvent::TrackPublished(event) = envelope.event else {
                panic!("expected track.published event");
            };
            assert!(
                event.revision > last_revision,
                "revision must be strictly monotonic, got {} after {}",
                event.revision,
                last_revision,
            );
            last_revision = event.revision;
        }
        assert_eq!(last_revision, N as u64);
    }
}
