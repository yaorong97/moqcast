//! In-process access to the production registry and subscriber event queues.
//! Publication setup is synthetic; ingestion and subscription use server code.
use super::subscriber::{QUEUE_BYTES, QUEUE_OBJECTS};
use super::*;
use std::sync::Mutex;

pub struct QueueBench {
    registry: Mutex<Registry>,
    key: Arc<Key>,
    owner: uuid::Uuid,
    max_subscribers: usize,
}

pub struct PreparedObject(Arc<Stored>);

pub struct Subscriber {
    queue: Arc<QueueBench>,
    session: uuid::Uuid,
    receiver: mpsc::Receiver<Event>,
}

pub struct Snapshot {
    pub active_listeners: usize,
    pub enqueued_objects: u64,
    pub dropped_delta: u64,
    pub dropped_non_delta: u64,
    pub disconnected_subscribers: u64,
    pub cached_objects: usize,
    pub cache_budget_bytes: usize,
    pub queue_limit_objects: usize,
    pub queue_limit_budget_bytes: usize,
}

#[derive(Default)]
pub struct Pending {
    pub objects: u64,
    pub payload_bytes: u64,
}

impl QueueBench {
    pub fn new(max_subscribers: usize) -> Arc<Self> {
        let key = Arc::new(Key {
            namespace: vec![b"bench".to_vec()],
            track: b"video".to_vec(),
        });
        let owner = uuid::Uuid::new_v4();
        let mut registry = Registry::default();
        registry.tracks.insert(
            key.as_ref().clone(),
            Track {
                publication: Some(PublicationStreams::default()),
                generation: owner,
                ..Track::default()
            },
        );
        Arc::new(Self {
            registry: Mutex::new(registry),
            key,
            owner,
            max_subscribers,
        })
    }

    fn registry(&self) -> anyhow::Result<std::sync::MutexGuard<'_, Registry>> {
        self.registry
            .lock()
            .map_err(|_| anyhow::anyhow!("benchmark registry lock poisoned"))
    }

    pub fn subscribe(self: &Arc<Self>) -> anyhow::Result<Subscriber> {
        let session = uuid::Uuid::new_v4();
        let (receiver, _, _) = self
            .registry()?
            .subscribe(&self.key, session, 0, self.max_subscribers)
            .map_err(|code| anyhow::anyhow!("subscription rejected: {code}"))?;
        Ok(Subscriber {
            queue: self.clone(),
            session,
            receiver,
        })
    }

    /// Construct outside the timed push, including payload allocation by the caller.
    pub fn prepare(&self, object: wire::Object<wire::StreamPayload>) -> PreparedObject {
        let header = wire::SubgroupHeader {
            track_alias: 0,
            group_id: object.group_id,
            subgroup_id: wire::SubgroupIdMode::Explicit(object.subgroup_id.unwrap_or(0)),
            priority: Some(object.priority),
            properties: !object.properties.is_empty(),
            end_of_group: false,
            first_object: true,
        };
        PreparedObject(Arc::new(Stored {
            object,
            header: Some(header),
            datagram: None,
            first: true,
            received: Instant::now(),
            expires_at: None,
        }))
    }

    /// Includes lock wait, fanout, queue protection and bounded cache maintenance.
    /// Returns subscribers offered this object, including any disconnected by it.
    pub fn push(&self, object: PreparedObject) -> anyhow::Result<usize> {
        let mut registry = self.registry()?;
        let offered = registry.tracks[self.key.as_ref()].subscribers.len();
        registry.ingest(&self.key, self.owner, object.0)?;
        Ok(offered)
    }

    pub fn snapshot(&self) -> Snapshot {
        let registry = self
            .registry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let track = &registry.tracks[self.key.as_ref()];
        let totals = registry.aggregate_sums();
        Snapshot {
            active_listeners: track.subscribers.len(),
            enqueued_objects: totals.total_enqueued_fanout_objects,
            dropped_delta: totals.subscriber_queue_dropped_delta,
            dropped_non_delta: totals.subscriber_queue_dropped_non_delta,
            disconnected_subscribers: totals.slow_subscriber_disconnects,
            cached_objects: track.cache.len(),
            cache_budget_bytes: track.cache.bytes(),
            queue_limit_objects: QUEUE_OBJECTS,
            queue_limit_budget_bytes: QUEUE_BYTES,
        }
    }
}

impl Subscriber {
    /// Release queue depth before returning, matching a completed consumer operation.
    pub async fn recv(&mut self) -> Option<usize> {
        while let Some(event) = self.receiver.recv().await {
            if let Event::Object(object) = event {
                return Some(object.object.payload.len());
            }
        }
        None
    }

    /// Call after consumers stop. Count backlog, including disconnected subscribers,
    /// then release it without classifying those objects as delivered or dropped.
    pub fn drain_pending(&mut self) -> Pending {
        let mut pending = Pending::default();
        while let Ok(event) = self.receiver.try_recv() {
            if let Event::Object(object) = event {
                pending.objects += 1;
                pending.payload_bytes += object.object.payload.len() as u64;
            }
        }
        pending
    }
}

impl Drop for Subscriber {
    fn drop(&mut self) {
        if let Ok(mut registry) = self.queue.registry() {
            registry.unsubscribe(&self.queue.key, self.session, 0);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn object(id: u64, payload_len: usize) -> wire::Object<wire::StreamPayload> {
        wire::Object {
            group_id: 0,
            object_id: id,
            subgroup_id: Some(id),
            priority: 128,
            status: wire::ObjectStatus::Normal,
            properties: Vec::new(),
            payload: vec![0; payload_len].into(),
        }
    }

    #[tokio::test]
    async fn slow_subscriber_hits_byte_budget_without_blocking_fast_subscriber() {
        let queue = QueueBench::new(2);
        let mut fast = queue.subscribe().unwrap();
        let mut slow = queue.subscribe().unwrap();
        for id in 0..2 {
            assert_eq!(
                queue
                    .push(queue.prepare(object(id, QUEUE_BYTES - 256)))
                    .unwrap(),
                2
            );
            assert_eq!(fast.recv().await, Some(QUEUE_BYTES - 256));
        }
        let snapshot = queue.snapshot();
        assert_eq!(snapshot.active_listeners, 1);
        assert_eq!(snapshot.enqueued_objects, 3);
        assert_eq!(snapshot.dropped_delta, 1);
        assert_eq!(snapshot.disconnected_subscribers, 1);
        assert_eq!(slow.drain_pending().objects, 1);
        assert_eq!(slow.recv().await, None);
        assert_eq!(queue.push(queue.prepare(object(2, 1))).unwrap(), 1);
        assert_eq!(fast.recv().await, Some(1));
    }

    #[test]
    fn event_limit_and_disconnected_backlog_keep_exact_counts() {
        let queue = QueueBench::new(1);
        let mut subscriber = queue.subscribe().unwrap();
        for id in 0..=QUEUE_OBJECTS as u64 {
            assert_eq!(queue.push(queue.prepare(object(id, 0))).unwrap(), 1);
        }
        let snapshot = queue.snapshot();
        assert_eq!(snapshot.active_listeners, 0);
        assert_eq!(snapshot.enqueued_objects, QUEUE_OBJECTS as u64);
        assert_eq!(snapshot.dropped_delta, 1);
        assert_eq!(subscriber.drain_pending().objects, QUEUE_OBJECTS as u64);
        assert_eq!(queue.push(queue.prepare(object(999, 0))).unwrap(), 0);
    }

    #[test]
    fn oversized_keyframe_is_counted_and_subscription_slots_are_released() {
        let queue = QueueBench::new(1);
        let mut subscriber = queue.subscribe().unwrap();
        assert!(queue.subscribe().is_err());
        let mut oversized = object(0, QUEUE_BYTES);
        oversized.priority = 32;
        assert_eq!(queue.push(queue.prepare(oversized)).unwrap(), 1);
        let snapshot = queue.snapshot();
        assert_eq!(snapshot.dropped_non_delta, 1);
        assert_eq!(snapshot.enqueued_objects, 0);
        assert_eq!(subscriber.drain_pending().objects, 0);
        drop(subscriber);
        assert!(queue.subscribe().is_ok());
    }
}
