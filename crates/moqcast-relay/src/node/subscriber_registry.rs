//! Subscriber identity, track indexing and queue ownership.

use super::media_queue::{MediaQueue, SubscriberCursor};
use moqcast_core::{Namespace, TrackName};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Instant,
};

#[derive(Clone)]
pub(super) struct SubscriberHandle {
    pub(super) queue: Arc<MediaQueue>,
    pub(super) cursor: Arc<SubscriberCursor>,
    pub(super) namespace: Namespace,
    pub(super) track: TrackName,
    pub(super) connected_at: Instant,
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

    #[cfg(test)]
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

    pub(super) fn queue_for_track(
        &self,
        namespace: &Namespace,
        track: &TrackName,
    ) -> Option<Arc<MediaQueue>> {
        self.by_track
            .get(&subscriber_key(namespace, track))?
            .iter()
            .find_map(|subscriber_id| self.by_id.get(subscriber_id))
            .map(|subscriber| Arc::clone(&subscriber.queue))
    }

    pub(super) fn ids_for_cursors(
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

    pub(super) fn has_track(&self, namespace: &Namespace, track: &TrackName) -> bool {
        self.by_track
            .contains_key(&subscriber_key(namespace, track))
    }
}

pub(super) fn subscriber_key(namespace: &Namespace, track: &TrackName) -> (String, String) {
    (namespace.as_moq_path(), track.0.clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    use moqcast_core::{RoomId, UserId};

    #[test]
    fn removes_track_index_with_last_subscriber() {
        let namespace = Namespace {
            tenant_id: "demo".to_string(),
            room_id: RoomId("room-a".to_string()),
            publisher_id: UserId("publisher-a".to_string()),
        };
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
}
