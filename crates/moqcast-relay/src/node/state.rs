use super::{
    catalog::RelayCatalog,
    media_queue::{MediaQueue, SubscriberCursor},
    stats::RelayStats,
};
use moqcast_core::{Namespace, TrackName};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Instant,
};
use tokio::sync::Mutex;

#[derive(Default)]
pub(super) struct RelayState {
    pub(super) catalog: Mutex<RelayCatalog>,
    pub(super) media_queues: Mutex<HashMap<(String, String), Arc<MediaQueue>>>,
    pub(super) subscribers: Mutex<SubscriberRegistry>,
    pub(super) next_subscriber_id: Mutex<u64>,
    pub(super) published_tracks: Mutex<HashMap<String, HashSet<String>>>,
    pub(super) limits: RelayLimits,
    /// A namespace may have one active publisher. Different rooms and
    /// publishers are independent and can ingest concurrently.
    pub(super) active_publisher_namespaces: Mutex<HashSet<String>>,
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

#[derive(Clone)]
pub(super) struct SubscriberHandle {
    pub(super) queue: Arc<MediaQueue>,
    pub(super) cursor: Arc<SubscriberCursor>,
    pub(super) namespace: Namespace,
    pub(super) track: TrackName,
    pub(super) connected_at: Instant,
}

impl RelayState {
    pub(super) fn with_limits(limits: RelayLimits) -> Self {
        Self {
            limits,
            ..Self::default()
        }
    }

    pub(super) async fn media_queue(
        &self,
        namespace: &Namespace,
        track: &TrackName,
    ) -> Arc<MediaQueue> {
        self.media_queues
            .lock()
            .await
            .entry(subscriber_key(namespace, track))
            .or_insert_with(|| Arc::new(MediaQueue::new()))
            .clone()
    }

    pub(super) async fn try_add_subscriber(
        &self,
        subscriber_id: u64,
        namespace: Namespace,
        track: TrackName,
    ) -> Option<SubscriberHandle> {
        // Keep the registry lock while selecting the queue and registering its
        // cursor. Removal takes the same lock first, so an empty queue cannot
        // be removed between these steps and replaced with a second queue for
        // the same track.
        let mut subscribers = self.subscribers.lock().await;
        if subscribers.len() >= self.limits.max_subscribers {
            return None;
        }
        let key = subscriber_key(&namespace, &track);
        let queue = self
            .media_queues
            .lock()
            .await
            .entry(key)
            .or_insert_with(|| Arc::new(MediaQueue::new()))
            .clone();
        let cursor = queue.subscribe().await;
        let handle = SubscriberHandle {
            queue,
            cursor,
            namespace,
            track,
            connected_at: Instant::now(),
        };
        subscribers.insert(subscriber_id, handle.clone());
        Some(handle)
    }

    pub(super) async fn remove_subscriber(&self, subscriber_id: u64) -> Option<SubscriberHandle> {
        // This lock order (subscribers, then media_queues) is also used by
        // try_add_subscriber. It makes removing the final subscriber and
        // creating a new subscriber for the same track atomic at the state
        // level, so fanout always observes one shared queue per track.
        let removed = {
            let mut subscribers = self.subscribers.lock().await;
            let removed = subscribers.remove(&subscriber_id)?;
            if !subscribers.has_track(&removed.namespace, &removed.track) {
                let key = subscriber_key(&removed.namespace, &removed.track);
                let mut queues = self.media_queues.lock().await;
                if queues
                    .get(&key)
                    .is_some_and(|queue| Arc::ptr_eq(queue, &removed.queue))
                {
                    queues.remove(&key);
                }
            }
            removed
        };
        removed.queue.unsubscribe(&removed.cursor).await;
        Some(removed)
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
        self.subscribers
            .lock()
            .await
            .queue_for_track(namespace, track)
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

#[derive(Default)]
pub(super) struct SubscriberRegistry {
    by_id: HashMap<u64, SubscriberHandle>,
    by_track: HashMap<(String, String), HashSet<u64>>,
}

impl SubscriberRegistry {
    pub(super) fn insert(
        &mut self,
        subscriber_id: u64,
        subscriber: SubscriberHandle,
    ) -> Option<SubscriberHandle> {
        let previous = self.remove(&subscriber_id);
        let key = subscriber_key(&subscriber.namespace, &subscriber.track);
        self.by_track.entry(key).or_default().insert(subscriber_id);
        self.by_id.insert(subscriber_id, subscriber);
        previous
    }

    pub(super) fn remove(&mut self, subscriber_id: &u64) -> Option<SubscriberHandle> {
        let subscriber = self.by_id.remove(subscriber_id)?;
        let key = subscriber_key(&subscriber.namespace, &subscriber.track);
        let remove_key = self.by_track.get_mut(&key).is_some_and(|ids| {
            ids.remove(subscriber_id);
            ids.is_empty()
        });
        if remove_key {
            self.by_track.remove(&key);
        }
        Some(subscriber)
    }

    pub(super) fn for_track(
        &self,
        namespace: &Namespace,
        track: &TrackName,
    ) -> Vec<(u64, SubscriberHandle)> {
        self.by_track
            .get(&subscriber_key(namespace, track))
            .into_iter()
            .flatten()
            .filter_map(|subscriber_id| {
                self.by_id
                    .get(subscriber_id)
                    .cloned()
                    .map(|subscriber| (*subscriber_id, subscriber))
            })
            .collect()
    }

    pub(super) fn all(&self) -> Vec<(u64, SubscriberHandle)> {
        self.by_id
            .iter()
            .map(|(subscriber_id, subscriber)| (*subscriber_id, subscriber.clone()))
            .collect()
    }

    fn queue_for_track(&self, namespace: &Namespace, track: &TrackName) -> Option<Arc<MediaQueue>> {
        self.by_track
            .get(&subscriber_key(namespace, track))?
            .iter()
            .find_map(|subscriber_id| self.by_id.get(subscriber_id))
            .map(|subscriber| Arc::clone(&subscriber.queue))
    }

    fn ids_for_cursors(
        &self,
        namespace: &Namespace,
        track: &TrackName,
        cursors: &[Arc<SubscriberCursor>],
    ) -> Vec<u64> {
        self.by_track
            .get(&subscriber_key(namespace, track))
            .into_iter()
            .flatten()
            .filter_map(|subscriber_id| {
                let subscriber = self.by_id.get(subscriber_id)?;
                cursors
                    .iter()
                    .any(|cursor| Arc::ptr_eq(cursor, &subscriber.cursor))
                    .then_some(*subscriber_id)
            })
            .collect()
    }

    pub(super) fn len(&self) -> usize {
        self.by_id.len()
    }

    fn has_track(&self, namespace: &Namespace, track: &TrackName) -> bool {
        self.by_track
            .contains_key(&subscriber_key(namespace, track))
    }
}

fn subscriber_key(namespace: &Namespace, track: &TrackName) -> (String, String) {
    (namespace.as_moq_path(), track.0.clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::media_queue::{MediaQueue, SubscriberCursor};
    use moqcast_core::{Namespace, TrackName};
    use std::{sync::Arc, time::Instant};

    fn namespace(room_id: &str, publisher_id: &str) -> Namespace {
        Namespace {
            tenant_id: "demo".to_string(),
            room_id: moqcast_core::RoomId(room_id.to_string()),
            publisher_id: moqcast_core::UserId(publisher_id.to_string()),
        }
    }

    #[test]
    fn subscriber_registry_removes_track_index_with_last_subscriber() {
        let namespace = namespace("room-a", "publisher-a");
        let track = TrackName("camera/main/video".to_string());
        let mut subscribers = SubscriberRegistry::default();
        subscribers.insert(
            1,
            SubscriberHandle {
                queue: Arc::new(MediaQueue::new()),
                cursor: Arc::new(SubscriberCursor::new(1)),
                namespace: namespace.clone(),
                track: track.clone(),
                connected_at: Instant::now(),
            },
        );

        assert_eq!(subscribers.len(), 1);
        assert_eq!(subscribers.for_track(&namespace, &track).len(), 1);
        assert!(subscribers.remove(&1).is_some());
        assert_eq!(subscribers.len(), 0);
        assert!(subscribers.for_track(&namespace, &track).is_empty());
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
            .try_add_subscriber(1, namespace, track)
            .await
            .expect("subscriber should fit within limit");

        assert_eq!(state.media_queues.lock().await.len(), 1);
        assert!(state.remove_subscriber(1).await.is_some());
        assert!(state.media_queues.lock().await.is_empty());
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
            .try_add_subscriber(1, namespace.clone(), video.clone())
            .await
            .is_some());
        assert!(state
            .try_add_subscriber(2, namespace.clone(), audio.clone())
            .await
            .is_none());
        assert!(state.try_register_published_track(&namespace, &video).await);
        assert!(!state.try_register_published_track(&namespace, &audio).await);
    }
}
