use super::Stored;
use moqcast_core::protocol::{RelayQueuePressure, RelaySubscriberStats};
use std::{
    ops::Deref,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Instant,
};
use tokio::sync::mpsc;

pub(super) const QUEUE_BYTES: usize = 1024 * 1024;
pub(super) const QUEUE_OBJECTS: usize = 256;

#[derive(Default)]
struct PendingCounters {
    // The byte limit includes object overhead, while pressure stats use payload bytes.
    bytes: AtomicU64,
    payload_bytes: AtomicU64,
    objects: AtomicU64,
}

pub(in crate::moqt) struct TrackedObject {
    stored: Arc<Stored>,
    // Pending objects can outlive the subscriber's registry entry.
    pending: Arc<PendingCounters>,
    // This object's payload length plus estimated overhead for the byte limit.
    bytes: usize,
    payload_bytes: u64,
}

impl Deref for TrackedObject {
    type Target = Stored;
    fn deref(&self) -> &Stored {
        &self.stored
    }
}

impl Drop for TrackedObject {
    fn drop(&mut self) {
        self.pending
            .bytes
            .fetch_sub(self.bytes as u64, Ordering::Relaxed);
        self.pending
            .payload_bytes
            .fetch_sub(self.payload_bytes, Ordering::Relaxed);
        self.pending.objects.fetch_sub(1, Ordering::Relaxed);
    }
}

pub(in crate::moqt) enum Event {
    Object(TrackedObject),
    Fin { group: u64, subgroup: u64 },
    Reset { group: u64, subgroup: u64 },
    Done,
}

pub(super) struct TrackSubscriber {
    session: uuid::Uuid,
    request: u64,
    sender: mpsc::Sender<Event>,
    pending: Arc<PendingCounters>,
    total_enqueued_objects: u64,
    connected_at: Instant,
}

impl TrackSubscriber {
    pub(super) fn channel(session: uuid::Uuid, request: u64) -> (Self, mpsc::Receiver<Event>) {
        let (sender, receiver) = mpsc::channel(QUEUE_OBJECTS);
        (Self::new(session, request, sender), receiver)
    }

    pub(super) fn new(session: uuid::Uuid, request: u64, sender: mpsc::Sender<Event>) -> Self {
        Self {
            session,
            request,
            sender,
            pending: Arc::default(),
            total_enqueued_objects: 0,
            connected_at: Instant::now(),
        }
    }

    pub(super) fn belongs_to(&self, session: uuid::Uuid) -> bool {
        self.session == session
    }

    pub(super) fn matches_request(&self, session: uuid::Uuid, request: u64) -> bool {
        self.belongs_to(session) && self.request == request
    }

    pub(super) fn try_send_control(&self, event: Event) -> bool {
        self.sender.try_send(event).is_ok()
    }

    pub(super) fn try_enqueue(&mut self, stored: &Arc<Stored>, queue_bytes: usize) -> bool {
        let bytes = queue_bytes as u64;
        let previous = self.pending.bytes.fetch_add(bytes, Ordering::Relaxed);
        if previous + bytes > QUEUE_BYTES as u64 {
            self.pending.bytes.fetch_sub(bytes, Ordering::Relaxed);
            return false;
        }

        // Charge before publishing. TrackedObject::drop releases the reservation
        // both on a failed send and when the consumer finishes with the object.
        let payload_bytes = stored.object.payload.len() as u64;
        self.pending.objects.fetch_add(1, Ordering::Relaxed);
        self.pending
            .payload_bytes
            .fetch_add(payload_bytes, Ordering::Relaxed);
        let object = TrackedObject {
            stored: Arc::clone(stored),
            pending: Arc::clone(&self.pending),
            bytes: queue_bytes,
            payload_bytes,
        };
        if self.sender.try_send(Event::Object(object)).is_err() {
            return false;
        }
        self.total_enqueued_objects += 1;
        true
    }

    pub(super) fn snapshot(&self, now: Instant) -> RelaySubscriberStats {
        // Disconnected subscribers have already been removed. Their drops
        // remain in the per-track and process-wide counters.
        let pending_objects = self.pending.objects.load(Ordering::Relaxed);
        let pending_payload_bytes = self.pending.payload_bytes.load(Ordering::Relaxed);
        RelaySubscriberStats {
            subscriber_id: subscriber_id(self.session, self.request),
            connected_seconds: now.saturating_duration_since(self.connected_at).as_secs(),
            pending_objects,
            pending_payload_bytes,
            slow_strikes: RelayQueuePressure::from_metrics(
                pending_objects,
                pending_payload_bytes,
                0,
            ) as u32,
            total_enqueued_objects: self.total_enqueued_objects,
            ..Default::default()
        }
    }
}

fn subscriber_id(session: uuid::Uuid, request: u64) -> u64 {
    let id = session.to_u128_le();
    let lo = id as u64;
    let hi = (id >> 64) as u64;
    lo.wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .wrapping_add(hi)
        .wrapping_add(request)
}

#[cfg(test)]
mod tests {
    use super::super::test_registry;
    use super::Event;
    use crate::moqt::tests::support::stored;
    use moqcast_transport::moqt::{self as wire, Property, PropertyValue};
    use std::sync::Arc;
    use tokio::sync::mpsc;

    // Signaling queue thresholds use payload bytes; cache accounting also includes
    // properties and overhead. Consuming the queued event must release both counts.
    #[test]
    fn subscriber_stats_pending_bytes_use_payload_basis() {
        let (mut registry, owner, key) = test_registry();
        let (sender, mut receiver) = mpsc::channel::<Event>(64);
        registry.test_add_subscriber(&key, sender, uuid::Uuid::new_v4(), 5);
        const PAYLOAD_LEN: usize = 256 * 1024;
        let mut stored = (*stored(4, 0)).clone();
        stored.object.priority = 200;
        stored.object.payload = vec![0xAB; PAYLOAD_LEN].into();
        stored.object.properties.push(Property {
            kind: moqcast_transport::media::MOQCAST_DURATION_PROPERTY,
            value: PropertyValue::VarInt(60),
        });
        stored.header.as_mut().unwrap().priority = Some(200);
        registry.ingest(&key, owner, Arc::new(stored)).unwrap();

        let stats = registry
            .capture_stats()
            .into_response(Default::default())
            .subscriber_stats;
        assert_eq!(stats.len(), 1);
        assert_eq!(stats[0].pending_payload_bytes, PAYLOAD_LEN as u64);
        assert_eq!(stats[0].slow_strikes, 1);
        drop(receiver.try_recv().expect("event enqueued"));
        let drained = registry.capture_stats().into_response(Default::default());
        assert_eq!(drained.subscriber_stats[0].pending_payload_bytes, 0);
        assert_eq!(drained.subscriber_stats[0].slow_strikes, 0);
        assert_eq!(drained.slow_subscribers, 0);
    }

    #[test]
    fn large_chunked_object_fits_empty_queue_but_backlog_still_disconnects() {
        let (mut registry, owner, key) = test_registry();
        let (sender, mut receiver) = mpsc::channel::<Event>(4);
        registry.test_add_subscriber(&key, sender, uuid::Uuid::new_v4(), 5);

        const LIMIT: usize = super::QUEUE_BYTES;
        let mut large = (*stored(4, 0)).clone();
        let object = large
            .object
            .clone()
            .map_payload(|_| bytes::Bytes::from(vec![0xAB; LIMIT - 1024]));
        let mut writer =
            wire::SubgroupWriter::new(large.header.clone().unwrap(), wire::Limits::default())
                .unwrap();
        let mut wire_bytes = writer.header_bytes().to_vec();
        writer.write_object(&object, &mut wire_bytes).unwrap();
        let mut reader = wire::ChunkedSubgroupReader::new(wire::Limits::default());
        let mut decoded = reader.push(wire_bytes.into()).unwrap();
        reader.finish().unwrap();
        large.object = decoded.pop().unwrap();
        assert!(large.object.payload.estimated_storage_bytes() > LIMIT);
        registry.ingest(&key, owner, Arc::new(large)).unwrap();
        let queued = registry.capture_stats().into_response(Default::default());
        assert_eq!(queued.subscriber_stats[0].slow_strikes, 8);
        assert_eq!(queued.slow_subscribers, 0);

        let Event::Object(tracked_object) = receiver.try_recv().expect("large frame enqueued")
        else {
            panic!("expected object");
        };
        assert_eq!(tracked_object.object.payload.len(), LIMIT - 1024);
        assert_eq!(registry.aggregate_sums().slow_subscriber_disconnects, 0);

        let mut next = (*stored(4, 1)).clone();
        next.object.payload = vec![0xCD; 2048].into();
        registry.ingest(&key, owner, Arc::new(next)).unwrap();
        assert_eq!(registry.test_subscriber_count(&key), 0);
        assert_eq!(registry.aggregate_sums().slow_subscriber_disconnects, 1);
        drop(tracked_object);
    }

    #[test]
    fn full_fin_queue_records_forced_disconnect() {
        let (mut registry, owner, key) = test_registry();
        let (sender, mut receiver) = mpsc::channel(1);
        registry.test_add_subscriber(&key, sender, uuid::Uuid::new_v4(), 0);
        registry.open_stream(&key, owner, 1, 7).unwrap();
        registry.ingest(&key, owner, stored(1, 0)).unwrap();
        registry.finish_stream(&key, owner, 1, 7);
        assert_eq!(registry.test_subscriber_count(&key), 0);
        assert_eq!(registry.aggregate_sums().dropped_subscribers, 1);
        assert_eq!(registry.aggregate_sums().slow_subscriber_disconnects, 1);
        assert!(receiver.try_recv().is_ok());
        assert!(matches!(
            receiver.try_recv(),
            Err(mpsc::error::TryRecvError::Disconnected)
        ));
    }
}
