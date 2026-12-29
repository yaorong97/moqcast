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
