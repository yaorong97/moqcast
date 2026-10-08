//! Shared Relay lifecycle, admission state and runtime registries.

use super::{
    media_queue::{MediaQueue, SubscriberCursor},
    replay_cache::ReplayCache,
    stats::RelayStats,
    subscriber_registry::{track_key, SubscriberRegistry},
};
use moqcast_core::{Namespace, TrackName};
use std::{
    collections::{HashMap, HashSet},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Instant,
};
use tokio::sync::Mutex;

pub(super) use super::subscriber_registry::SubscriberEntry;

#[derive(Default)]
pub(super) struct RelayState {
    pub(super) replay_cache: Mutex<ReplayCache>,
    pub(super) media_queues: Mutex<HashMap<(String, String), Arc<MediaQueue>>>,
    pub(super) subscribers: Mutex<SubscriberRegistry>,
    next_subscriber_id: AtomicU64,
    published_tracks: Mutex<HashMap<String, HashSet<String>>>,
    pub(super) limits: RelayLimits,
    /// A namespace may have one active publisher. Different rooms and
    /// publishers are independent and can ingest concurrently.
    active_publisher_namespaces: Mutex<HashSet<String>>,
    pub(super) stats: Mutex<RelayStats>,
}

#[derive(Debug, Clone)]
pub(super) struct RelayLimits {
    pub(super) max_subscribers: usize,
    pub(super) max_tracks_per_namespace: usize,
    pub(super) max_fetch_requests_per_subscriber: usize,
}

impl Default for RelayLimits {
    fn default() -> Self {
        Self {
            max_subscribers: 4_096,
            max_tracks_per_namespace: 32,
            max_fetch_requests_per_subscriber: 64,
        }
    }
}

impl RelayState {
    pub(super) fn with_limits(limits: RelayLimits) -> Self {
        Self {
            limits,
            ..Self::default()
        }
    }

    #[cfg(test)]
    pub(super) async fn media_queue(
        &self,
        namespace: &Namespace,
        track: &TrackName,
    ) -> Arc<MediaQueue> {
        self.media_queues
            .lock()
            .await
            .entry(track_key(namespace, track))
            .or_insert_with(|| Arc::new(MediaQueue::new()))
            .clone()
    }

    pub(super) async fn try_register_subscriber(
        &self,
        subscriber_id: u64,
        namespace: Namespace,
        track: TrackName,
    ) -> Option<SubscriberEntry> {
        // Keep the registry lock while selecting the queue and registering its
        // cursor. Removal takes the same lock first, so an empty queue cannot
        // be removed between these steps and replaced with a second queue for
        // the same track.
        let mut subscribers = self.subscribers.lock().await;
        if subscribers.len() >= self.limits.max_subscribers {
            return None;
        }
        let key = track_key(&namespace, &track);
        let queue = self
            .media_queues
            .lock()
            .await
            .entry(key)
            .or_insert_with(|| Arc::new(MediaQueue::new()))
            .clone();
        let cursor = queue.subscribe().await;
        let entry = SubscriberEntry {
            queue,
            cursor,
            namespace,
            track,
            connected_at: Instant::now(),
        };
        subscribers.insert(subscriber_id, entry.clone());
        let mut stats = self.stats.lock().await;
        stats.subscriber_connections = stats.subscriber_connections.saturating_add(1);
        stats.active_subscribers = stats.active_subscribers.saturating_add(1);
        Some(entry)
    }

    pub(super) async fn unregister_subscriber(
        &self,
        subscriber_id: u64,
    ) -> Option<SubscriberEntry> {
        // This lock order (subscribers, then media_queues) is also used by
        // try_register_subscriber. It makes removing the final subscriber and
        // creating a new subscriber for the same track atomic at the state
        // level, so fanout always observes one shared queue per track.
        let removed = {
            let mut subscribers = self.subscribers.lock().await;
            let removed = subscribers.remove(&subscriber_id)?;
            if !subscribers.has_track(&removed.namespace, &removed.track) {
                let key = track_key(&removed.namespace, &removed.track);
                let mut queues = self.media_queues.lock().await;
                if queues
                    .get(&key)
                    .is_some_and(|queue| Arc::ptr_eq(queue, &removed.queue))
                {
                    queues.remove(&key);
                }
            }
            let mut stats = self.stats.lock().await;
            stats.active_subscribers = stats.active_subscribers.saturating_sub(1);
            removed
        };
        removed.queue.unsubscribe(&removed.cursor).await;
        Some(removed)
    }

    pub(super) fn allocate_subscriber_id(&self) -> u64 {
        self.next_subscriber_id.fetch_add(1, Ordering::Relaxed)
    }

    pub(super) async fn try_activate_publisher(&self, namespace: &Namespace) -> bool {
        let mut active = self.active_publisher_namespaces.lock().await;
        let mut stats = self.stats.lock().await;
        stats.publisher_connections = stats.publisher_connections.saturating_add(1);
        if !active.insert(namespace.as_moq_path()) {
            return false;
        }
        stats.active_publishers = stats.active_publishers.saturating_add(1);
        true
    }

    pub(super) async fn deactivate_publisher(&self, namespace: &Namespace) -> usize {
        let cleared = self.replay_cache.lock().await.clear_namespace(namespace);
        self.stats
            .lock()
            .await
            .clear_namespace_tracks(&namespace.as_moq_path());
        self.clear_published_tracks(namespace).await;
        let mut active = self.active_publisher_namespaces.lock().await;
        if active.remove(&namespace.as_moq_path()) {
            let mut stats = self.stats.lock().await;
            stats.active_publishers = stats.active_publishers.saturating_sub(1);
        }
        cleared
    }

    pub(super) async fn try_register_published_track(
        &self,
        namespace: &Namespace,
        track: &TrackName,
    ) -> bool {
        let mut tracks = self.published_tracks.lock().await;
        let tracks = tracks.entry(namespace.as_moq_path()).or_default();
        if tracks.contains(&track.0) {
            return true;
        }
        if tracks.len() >= self.limits.max_tracks_per_namespace {
            return false;
        }
        tracks.insert(track.0.clone());
        true
    }

    pub(super) async fn clear_published_tracks(&self, namespace: &Namespace) {
        self.published_tracks
            .lock()
            .await
            .remove(&namespace.as_moq_path());
    }

    pub(super) async fn active_media_queue(
        &self,
        namespace: &Namespace,
        track: &TrackName,
    ) -> Option<Arc<MediaQueue>> {
        // The queue registry is the authoritative hot-path index. Looking up
        // through SubscriberRegistry made every ingested media object contend
        // with subscriber control-plane operations on the global registry lock.
        self.media_queues
            .lock()
            .await
            .get(&track_key(namespace, track))
            .cloned()
    }

    pub(super) async fn subscriber_ids_for_cursors(
        &self,
        namespace: &Namespace,
        track: &TrackName,
        cursors: &[Arc<SubscriberCursor>],
    ) -> Vec<u64> {
        self.subscribers
            .lock()
            .await
            .ids_for_cursors(namespace, track, cursors)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use moqcast_core::{Namespace, TrackName};

    fn namespace(room_id: &str, publisher_id: &str) -> Namespace {
        Namespace {
            tenant_id: "demo".to_string(),
            room_id: moqcast_core::RoomId(room_id.to_string()),
            publisher_id: moqcast_core::UserId(publisher_id.to_string()),
        }
    }

    #[tokio::test]
    async fn removing_last_subscriber_reclaims_and_removes_media_queue() {
        let state = RelayState::with_limits(RelayLimits {
            max_subscribers: 1,
            ..RelayLimits::default()
        });
        let namespace = namespace("room-a", "publisher-a");
        let track = TrackName("camera/main/video".to_string());
        let subscriber = state
            .try_register_subscriber(1, namespace, track)
            .await
            .expect("subscriber should fit within limit");

        assert_eq!(state.media_queues.lock().await.len(), 1);
        assert_eq!(state.stats.lock().await.active_subscribers, 1);
        assert!(state.unregister_subscriber(1).await.is_some());
        assert!(state.media_queues.lock().await.is_empty());
        let stats = state.stats.lock().await;
        assert_eq!(stats.subscriber_connections, 1);
        assert_eq!(stats.active_subscribers, 0);
        drop(stats);
        assert_eq!(
            subscriber
                .queue
                .snapshot(&subscriber.cursor)
                .await
                .queued_objects,
            0
        );
    }

    #[tokio::test]
    async fn limits_subscribers_and_published_tracks() {
        let state = RelayState::with_limits(RelayLimits {
            max_subscribers: 1,
            max_tracks_per_namespace: 1,
            ..RelayLimits::default()
        });
        let namespace = namespace("room-a", "publisher-a");
        let video = TrackName("camera/main/video".to_string());
        let audio = TrackName("camera/main/audio".to_string());

        assert!(state
            .try_register_subscriber(1, namespace.clone(), video.clone())
            .await
            .is_some());
        assert!(state
            .try_register_subscriber(2, namespace.clone(), audio.clone())
            .await
            .is_none());
        assert!(state.try_register_published_track(&namespace, &video).await);
        assert!(!state.try_register_published_track(&namespace, &audio).await);
    }

    #[tokio::test]
    async fn publisher_ownership_is_scoped_to_namespace() {
        let state = RelayState::default();
        let first = namespace("room-a", "publisher-a");
        let other_room = namespace("room-b", "publisher-a");
        let duplicate = namespace("room-a", "publisher-a");

        assert!(state.try_activate_publisher(&first).await);
        assert!(state.try_activate_publisher(&other_room).await);
        assert!(!state.try_activate_publisher(&duplicate).await);
        state.deactivate_publisher(&first).await;
        assert!(state.try_activate_publisher(&duplicate).await);
    }
}
