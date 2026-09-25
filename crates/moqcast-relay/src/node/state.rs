use super::{stats::RelayStats, subscriber_queue::SubscriberQueue};
use moqcast_core::{Namespace, TrackName};
use moqcast_relay::RelayCatalog;
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Instant,
};
use tokio::sync::Mutex;

#[derive(Default)]
pub(super) struct RelayState {
    pub(super) catalog: Mutex<RelayCatalog>,
    pub(super) subscribers: Mutex<SubscriberRegistry>,
    pub(super) next_subscriber_id: Mutex<u64>,
    /// A namespace may have one active publisher. Different rooms and
    /// publishers are independent and can ingest concurrently.
    pub(super) active_publisher_namespaces: Mutex<HashSet<String>>,
    pub(super) stats: Mutex<RelayStats>,
}

#[derive(Clone)]
pub(super) struct SubscriberHandle {
    pub(super) queue: Arc<SubscriberQueue>,
    pub(super) namespace: Namespace,
    pub(super) track: TrackName,
    pub(super) track_alias: u64,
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

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.by_id.len()
    }
}

fn subscriber_key(namespace: &Namespace, track: &TrackName) -> (String, String) {
    (namespace.as_moq_path(), track.0.clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::subscriber_queue::SubscriberQueue;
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
                queue: Arc::new(SubscriberQueue::new()),
                namespace: namespace.clone(),
                track: track.clone(),
                track_alias: 1,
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
