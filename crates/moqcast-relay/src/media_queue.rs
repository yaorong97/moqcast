use bytes::Bytes;
use moqcast_core::ObjectPriority;
use moqcast_transport::media::MediaObject;
use std::{
    collections::VecDeque,
    sync::{
        atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering},
        Arc, Mutex as StdMutex, OnceLock, Weak,
    },
    time::{Duration, Instant},
};
use tokio::sync::{Mutex, Notify};

// Each subscription currently has its own connection and uses this alias.
pub(super) const LIVE_TRACK_ALIAS: u64 = 1;

const MEDIA_QUEUE_MAX_OBJECTS: usize = 16;
const MEDIA_QUEUE_MAX_BYTES: usize = 1024 * 1024;
const MEDIA_QUEUE_MAX_VIDEO_DELTAS: usize = 6;
const MEDIA_QUEUE_VIDEO_DELTA_MAX_AGE: Duration = Duration::from_millis(250);
const SUBSCRIBER_SLOW_STRIKE_LIMIT: u32 = 12;
const SUBSCRIBER_SLOW_STRIKE_WINDOW: Duration = Duration::from_secs(10);

/// A bounded live-media log shared by all subscribers of one namespace/track.
pub(super) struct MediaQueue {
    inner: Mutex<MediaQueueInner>,
    notify: Notify,
}

struct MediaQueueInner {
    frames: VecDeque<QueuedMedia>,
    bytes: usize,
    next_sequence: u64,
    cursors: Vec<Weak<SubscriberCursor>>,
}

impl Default for MediaQueueInner {
    fn default() -> Self {
        Self {
            frames: VecDeque::new(),
            bytes: 0,
            next_sequence: 1,
            cursors: Vec::new(),
        }
    }
}

/// Encoding belongs to the queued object, so all subscribers reuse one buffer.
/// Initialization happens after pop, outside the queue mutex.
pub(super) struct SharedMedia {
    object: Arc<MediaObject>,
    wire: OnceLock<Result<Bytes, moqcast_transport::TransportError>>,
}

impl std::ops::Deref for SharedMedia {
    type Target = MediaObject;

    fn deref(&self) -> &Self::Target {
        &self.object
    }
}

impl SharedMedia {
    // The standalone queue benchmark deliberately does not encode wire data.
    #[allow(dead_code)]
    pub(super) fn wire_frame(&self) -> Result<&Bytes, &moqcast_transport::TransportError> {
        self.wire
            .get_or_init(|| {
                let encoded =
                    if self.header.payload_kind == moqcast_core::PayloadKind::EncodedAudioBatch {
                        self.object.encode_object_datagram(LIVE_TRACK_ALIAS)
                    } else {
                        self.object.encode_subgroup(LIVE_TRACK_ALIAS)
                    };
                encoded.map(Bytes::from)
            })
            .as_ref()
    }
}

struct QueuedMedia {
    sequence: u64,
    object: Arc<SharedMedia>,
    enqueued_at: Instant,
}

pub(super) struct SubscriberCursor {
    next_sequence: AtomicU64,
    closed: AtomicBool,
    slow_strikes: AtomicU32,
    total_queued_objects: AtomicU64,
    dropped_delta: AtomicU64,
    dropped_non_delta: AtomicU64,
    slow_events: AtomicU64,
    first_slow_strike_at: StdMutex<Option<Instant>>,
}

impl SubscriberCursor {
    pub(super) fn new(next_sequence: u64) -> Self {
        Self {
            next_sequence: AtomicU64::new(next_sequence),
            closed: AtomicBool::new(false),
            slow_strikes: AtomicU32::new(0),
            total_queued_objects: AtomicU64::new(0),
            dropped_delta: AtomicU64::new(0),
            dropped_non_delta: AtomicU64::new(0),
            slow_events: AtomicU64::new(0),
            first_slow_strike_at: StdMutex::new(None),
        }
    }

    pub(super) fn record_dropped_object(&self, priority: ObjectPriority) -> (u64, u64) {
        if priority == ObjectPriority::VideoDelta {
            self.dropped_delta.fetch_add(1, Ordering::Relaxed);
            (1, 0)
        } else {
            self.dropped_non_delta.fetch_add(1, Ordering::Relaxed);
            (0, 1)
        }
    }

    fn record_slow(&self) -> bool {
        self.slow_events.fetch_add(1, Ordering::Relaxed);
        let now = Instant::now();
        let mut first = self.first_slow_strike_at.lock().expect("slow strike lock");
        let strikes = match *first {
            Some(at) if now.duration_since(at) <= SUBSCRIBER_SLOW_STRIKE_WINDOW => {
                self.slow_strikes.fetch_add(1, Ordering::Relaxed) + 1
            }
            _ => {
                *first = Some(now);
                self.slow_strikes.store(1, Ordering::Relaxed);
                1
            }
        };
        strikes >= SUBSCRIBER_SLOW_STRIKE_LIMIT
    }
}

#[derive(Default)]
pub(super) struct QueuePushResult {
    /// Pending deliveries abandoned when pressure closes a cursor.
    pub(super) abandoned_on_close: u64,
    pub(super) queued: u64,
    pub(super) dropped_delta: u64,
    pub(super) dropped_non_delta: u64,
    pub(super) slow: u64,
    pub(super) disconnects: Vec<Arc<SubscriberCursor>>,
}

impl MediaQueue {
    pub(super) fn new() -> Self {
        Self {
            inner: Mutex::new(MediaQueueInner::default()),
            notify: Notify::new(),
        }
    }

    pub(super) async fn subscribe(&self) -> Arc<SubscriberCursor> {
        let mut inner = self.inner.lock().await;
        let cursor = Arc::new(SubscriberCursor::new(inner.next_sequence));
        inner.cursors.push(Arc::downgrade(&cursor));
        cursor
    }

    pub(super) async fn push(&self, object: Arc<MediaObject>) -> QueuePushResult {
        let mut inner = self.inner.lock().await;
        let cursors = live_cursors(&mut inner);
        reclaim_consumed(&mut inner, &cursors);
        let mut result = QueuePushResult::default();
        let priority = object.header.priority;
        if object.payload.len() > MEDIA_QUEUE_MAX_BYTES {
            result.queued = 0;
            for cursor in cursors
                .iter()
                .filter(|cursor| !cursor.closed.load(Ordering::Relaxed))
            {
                let (delta, non_delta) = cursor.record_dropped_object(priority);
                result.dropped_delta += delta;
                result.dropped_non_delta += non_delta;
            }
            return result;
        }
        prune_expired_deltas(&mut inner, &cursors, &mut result);
        if priority == ObjectPriority::VideoKeyframe {
            remove_matching(&mut inner, &cursors, &mut result, |frame| {
                frame.object.header.priority == ObjectPriority::VideoDelta
            });
        }
        while priority == ObjectPriority::VideoDelta
            && delta_count(&inner) >= MEDIA_QUEUE_MAX_VIDEO_DELTAS
        {
            if !remove_oldest_delta(&mut inner, &cursors, &mut result) {
                break;
            }
        }
        while exceeds_limits(&inner, object.payload.len()) {
            if !remove_oldest_delta(&mut inner, &cursors, &mut result)
                && !remove_front_for_pressure(&mut inner, &cursors, &mut result)
            {
                break;
            }
        }
        let sequence = inner.next_sequence;
        inner.next_sequence = inner.next_sequence.saturating_add(1);
        inner.bytes = inner.bytes.saturating_add(object.payload.len());
        inner.frames.push_back(QueuedMedia {
            sequence,
            object: Arc::new(SharedMedia {
                object,
                wire: OnceLock::new(),
            }),
            enqueued_at: Instant::now(),
        });
        for cursor in cursors
            .iter()
            .filter(|cursor| !cursor.closed.load(Ordering::Relaxed))
        {
            cursor.total_queued_objects.fetch_add(1, Ordering::Relaxed);
            result.queued += 1;
        }
        drop(inner);
        self.notify.notify_waiters();
        result
    }

    pub(super) async fn pop(&self, cursor: &Arc<SubscriberCursor>) -> Option<Arc<SharedMedia>> {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let inner = self.inner.lock().await;
            if cursor.closed.load(Ordering::Relaxed) {
                return None;
            }
            let wanted = cursor.next_sequence.load(Ordering::Relaxed);
            if let Some(frame) = inner.frames.iter().find(|frame| frame.sequence >= wanted) {
                cursor
                    .next_sequence
                    .store(frame.sequence + 1, Ordering::Relaxed);
                let object = Arc::clone(&frame.object);
                // Reclaim on the next push/unsubscribe. Scanning every cursor
                // on each pop made fanout O(subscribers²) per published object.
                // Retained data remains bounded by the existing queue limits.
                return Some(object);
            }
            drop(inner);
            notified.await;
        }
    }

    #[cfg(test)]
    pub(super) async fn try_pop(&self, cursor: &Arc<SubscriberCursor>) -> Option<Arc<MediaObject>> {
        let inner = self.inner.lock().await;
        let wanted = cursor.next_sequence.load(Ordering::Relaxed);
        let frame = inner.frames.iter().find(|frame| frame.sequence >= wanted)?;
        cursor
            .next_sequence
            .store(frame.sequence + 1, Ordering::Relaxed);
        Some(Arc::clone(&frame.object.object))
    }

    /// Removes a subscriber from this media log and immediately releases data
    /// that no remaining active cursor needs.
    pub(super) async fn unsubscribe(&self, cursor: &Arc<SubscriberCursor>) {
        cursor.closed.store(true, Ordering::Relaxed);
        let mut inner = self.inner.lock().await;
        inner.cursors.retain(|registered| {
            registered
                .upgrade()
                .is_some_and(|candidate| !Arc::ptr_eq(&candidate, cursor))
        });
        let cursors = live_cursors(&mut inner);
        reclaim_consumed(&mut inner, &cursors);
        drop(inner);
        self.notify.notify_waiters();
    }

    pub(super) async fn snapshot(&self, cursor: &SubscriberCursor) -> SubscriberQueueSnapshot {
        let inner = self.inner.lock().await;
        let next = cursor.next_sequence.load(Ordering::Relaxed);
        let pending = inner.frames.iter().filter(|frame| frame.sequence >= next);
        let queued_objects = pending.clone().count();
        let queued_bytes = pending.map(|frame| frame.object.payload.len()).sum();
        SubscriberQueueSnapshot {
            queued_objects,
            queued_bytes,
            slow_strikes: cursor.slow_strikes.load(Ordering::Relaxed),
            total_queued_objects: cursor.total_queued_objects.load(Ordering::Relaxed),
            dropped_delta: cursor.dropped_delta.load(Ordering::Relaxed),
            dropped_non_delta: cursor.dropped_non_delta.load(Ordering::Relaxed),
            slow_events: cursor.slow_events.load(Ordering::Relaxed),
            closed: cursor.closed.load(Ordering::Relaxed),
        }
    }
}

#[derive(serde::Serialize)]
pub(super) struct SubscriberQueueSnapshot {
    pub(super) queued_objects: usize,
    pub(super) queued_bytes: usize,
    pub(super) slow_strikes: u32,
    pub(super) total_queued_objects: u64,
    pub(super) dropped_delta: u64,
    pub(super) dropped_non_delta: u64,
    pub(super) slow_events: u64,
    pub(super) closed: bool,
}

fn live_cursors(inner: &mut MediaQueueInner) -> Vec<Arc<SubscriberCursor>> {
    inner.cursors.retain(|cursor| cursor.strong_count() > 0);
    inner.cursors.iter().filter_map(Weak::upgrade).collect()
}
fn reclaim_consumed(inner: &mut MediaQueueInner, cursors: &[Arc<SubscriberCursor>]) {
    let min = cursors
        .iter()
        .filter(|c| !c.closed.load(Ordering::Relaxed))
        .map(|c| c.next_sequence.load(Ordering::Relaxed))
        .min();
    if let Some(min) = min {
        while inner.frames.front().is_some_and(|f| f.sequence < min) {
            let f = inner.frames.pop_front().expect("front exists");
            inner.bytes = inner.bytes.saturating_sub(f.object.payload.len());
        }
    } else {
        inner.frames.clear();
        inner.bytes = 0;
    }
}
fn exceeds_limits(inner: &MediaQueueInner, bytes: usize) -> bool {
    inner.frames.len() >= MEDIA_QUEUE_MAX_OBJECTS
        || inner.bytes.saturating_add(bytes) > MEDIA_QUEUE_MAX_BYTES
}
fn delta_count(inner: &MediaQueueInner) -> usize {
    inner
        .frames
        .iter()
        .filter(|f| f.object.header.priority == ObjectPriority::VideoDelta)
        .count()
}
fn remove_oldest_delta(
    inner: &mut MediaQueueInner,
    cursors: &[Arc<SubscriberCursor>],
    result: &mut QueuePushResult,
) -> bool {
    let index = inner
        .frames
        .iter()
        .position(|f| f.object.header.priority == ObjectPriority::VideoDelta);
    index.is_some_and(|index| remove_at(inner, index, cursors, result, false))
}
fn remove_matching(
    inner: &mut MediaQueueInner,
    cursors: &[Arc<SubscriberCursor>],
    result: &mut QueuePushResult,
    predicate: impl Fn(&QueuedMedia) -> bool,
) {
    let mut index = 0;
    while index < inner.frames.len() {
        if predicate(&inner.frames[index]) {
            remove_at(inner, index, cursors, result, false);
        } else {
            index += 1;
        }
    }
}
fn prune_expired_deltas(
    inner: &mut MediaQueueInner,
    cursors: &[Arc<SubscriberCursor>],
    result: &mut QueuePushResult,
) {
    remove_matching(inner, cursors, result, |f| {
        f.object.header.priority == ObjectPriority::VideoDelta
            && Instant::now().duration_since(f.enqueued_at) >= MEDIA_QUEUE_VIDEO_DELTA_MAX_AGE
    });
}
fn remove_front_for_pressure(
    inner: &mut MediaQueueInner,
    cursors: &[Arc<SubscriberCursor>],
    result: &mut QueuePushResult,
) -> bool {
    if !inner.frames.is_empty() {
        remove_at(inner, 0, cursors, result, true)
    } else {
        false
    }
}
fn remove_at(
    inner: &mut MediaQueueInner,
    index: usize,
    cursors: &[Arc<SubscriberCursor>],
    result: &mut QueuePushResult,
    slow: bool,
) -> bool {
    let frame = inner.frames.remove(index).expect("valid queue index");
    inner.bytes = inner.bytes.saturating_sub(frame.object.payload.len());
    for cursor in cursors {
        if cursor.closed.load(Ordering::Relaxed) {
            continue;
        }
        // Removing a delta must not skip earlier retained objects (especially
        // keyframes). pop() already skips holes left by evicted frames.
        if cursor.next_sequence.load(Ordering::Relaxed) <= frame.sequence {
            let (delta, non_delta) = cursor.record_dropped_object(frame.object.header.priority);
            result.dropped_delta += delta;
            result.dropped_non_delta += non_delta;
            if slow {
                result.slow += 1;
                if cursor.record_slow() {
                    cursor.closed.store(true, Ordering::Relaxed);
                    let next = cursor.next_sequence.load(Ordering::Relaxed);
                    result.abandoned_on_close += inner
                        .frames
                        .iter()
                        .filter(|pending| pending.sequence >= next)
                        .count() as u64;
                    result.disconnects.push(Arc::clone(cursor));
                }
            }
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use moqcast_core::{MediaObjectHeader, MediaObjectTiming, PayloadKind, TrackName};

    fn object(group_id: u64) -> Arc<MediaObject> {
        Arc::new(MediaObject {
            header: MediaObjectHeader {
                track: TrackName("camera/main/video".to_string()),
                group_id,
                object_id: 0,
                sequence: group_id,
                timing: MediaObjectTiming::legacy(group_id),
                duration_us: None,
                priority: ObjectPriority::VideoKeyframe,
                payload_kind: PayloadKind::EncodedVideoChunk,
            },
            payload: vec![1, 2, 3],
        })
    }

    #[tokio::test]
    async fn shared_media_queue_keeps_independent_subscriber_cursors() {
        let queue = MediaQueue::new();
        let first = queue.subscribe().await;
        let second = queue.subscribe().await;
        queue.push(object(1)).await;

        assert_eq!(queue.pop(&first).await.unwrap().header.group_id, 1);
        assert_eq!(queue.pop(&second).await.unwrap().header.group_id, 1);
    }

    #[tokio::test]
    async fn slow_cursor_is_advanced_when_shared_media_queue_is_full() {
        let queue = MediaQueue::new();
        let cursor = queue.subscribe().await;
        for group_id in 0..=MEDIA_QUEUE_MAX_OBJECTS as u64 {
            queue.push(object(group_id)).await;
        }

        let snapshot = queue.snapshot(&cursor).await;
        assert!(snapshot.dropped_non_delta > 0);
        assert!(snapshot.slow_events > 0);
    }

    #[tokio::test]
    async fn delta_eviction_preserves_pending_keyframe_and_accounts_for_objects() {
        let queue = MediaQueue::new();
        let cursor = queue.subscribe().await;
        queue.push(object(0)).await;
        for sequence in 1..=7 {
            let mut delta = (*object(sequence)).clone();
            delta.header.priority = ObjectPriority::VideoDelta;
            queue.push(Arc::new(delta)).await;
        }
        let snapshot = queue.snapshot(&cursor).await;
        assert_eq!(snapshot.dropped_delta, 1);
        assert_eq!(snapshot.dropped_non_delta, 0);
        assert_eq!(snapshot.queued_objects as u64 + snapshot.dropped_delta, 8);
        assert_eq!(queue.try_pop(&cursor).await.unwrap().header.sequence, 0);
        assert_eq!(queue.try_pop(&cursor).await.unwrap().header.sequence, 2);
    }

    #[tokio::test]
    async fn object_larger_than_byte_limit_is_not_queued() {
        let queue = MediaQueue::new();
        let cursor = queue.subscribe().await;
        let mut oversized = (*object(1)).clone();
        oversized.payload = vec![0; MEDIA_QUEUE_MAX_BYTES + 1];

        let result = queue.push(Arc::new(oversized)).await;

        assert_eq!(result.queued, 0);
        assert_eq!(result.dropped_non_delta, 1);
        assert_eq!(queue.snapshot(&cursor).await.queued_objects, 0);
    }

    #[tokio::test]
    async fn pressure_closure_accounts_for_abandoned_deliveries() {
        let queue = MediaQueue::new();
        let cursor = queue.subscribe().await;
        let mut dropped = 0;
        let mut abandoned = 0;
        let mut not_offered = 0;
        let mut closed = false;
        for sequence in 0..40 {
            let result = queue.push(object(sequence)).await;
            dropped += result.dropped_non_delta + result.dropped_delta;
            abandoned += result.abandoned_on_close;
            closed |= !result.disconnects.is_empty();
            not_offered += u64::from(closed);
        }
        assert!(closed);
        assert_eq!(dropped, u64::from(SUBSCRIBER_SLOW_STRIKE_LIMIT));
        assert_eq!(abandoned, (MEDIA_QUEUE_MAX_OBJECTS - 1) as u64);
        assert_eq!(dropped + abandoned + not_offered, 40);
        assert!(queue.pop(&cursor).await.is_none());
        queue.unsubscribe(&cursor).await;
    }

    #[tokio::test]
    async fn subscribers_share_wire_encoding_for_streams_and_datagrams() {
        for kind in [
            PayloadKind::EncodedVideoChunk,
            PayloadKind::EncodedAudioBatch,
        ] {
            let queue = MediaQueue::new();
            let first = queue.subscribe().await;
            let second = queue.subscribe().await;
            let mut media = (*object(1)).clone();
            media.header.payload_kind = kind;
            let expected = if kind == PayloadKind::EncodedAudioBatch {
                media.encode_object_datagram(LIVE_TRACK_ALIAS).unwrap()
            } else {
                media.encode_subgroup(LIVE_TRACK_ALIAS).unwrap()
            };
            queue.push(Arc::new(media)).await;
            let first = queue.pop(&first).await.unwrap();
            let second = queue.pop(&second).await.unwrap();
            assert!(Arc::ptr_eq(&first, &second));
            assert!(first.wire.get().is_none());
            assert_eq!(first.wire_frame().unwrap().as_ref(), expected.as_slice());
            assert_eq!(
                first.wire_frame().unwrap().as_ptr(),
                second.wire_frame().unwrap().as_ptr()
            );
        }
    }

    #[tokio::test]
    async fn deferred_reclaim_does_not_drop_consumed_objects_under_pressure() {
        let queue = MediaQueue::new();
        let cursor = queue.subscribe().await;
        for sequence in 0..40 {
            let result = queue.push(object(sequence)).await;
            assert_eq!(result.queued, 1);
            assert_eq!(result.dropped_delta + result.dropped_non_delta, 0);
            assert_eq!(result.slow, 0);
            assert_eq!(queue.pop(&cursor).await.unwrap().header.sequence, sequence);
            assert_eq!(queue.snapshot(&cursor).await.queued_objects, 0);
            assert_eq!(queue.inner.lock().await.frames.len(), 1);
        }
        queue.unsubscribe(&cursor).await;
        let inner = queue.inner.lock().await;
        assert!(inner.frames.is_empty());
        assert_eq!(inner.bytes, 0);
    }

    #[tokio::test]
    async fn owned_wire_buffer_survives_queue_and_object_release() {
        let queue = MediaQueue::new();
        let cursor = queue.subscribe().await;
        let media = object(9);
        let expected = media.encode_subgroup(LIVE_TRACK_ALIAS).unwrap();
        queue.push(media).await;
        let popped = queue.pop(&cursor).await.unwrap();
        let wire = popped.wire_frame().unwrap().clone();
        assert_eq!(wire.as_ptr(), popped.wire_frame().unwrap().as_ptr());
        queue.unsubscribe(&cursor).await;
        drop(popped);
        drop(queue);
        // Quinn may retain/split this owner until ACK or reset, independently
        // of the media log and other subscribers.
        let tail = wire.slice(1..);
        assert_eq!(tail.as_ptr(), wire[1..].as_ptr());
        assert_eq!(wire.as_ref(), expected.as_slice());
    }
}
