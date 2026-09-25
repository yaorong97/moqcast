use moqcast_core::ObjectPriority;
use std::{
    collections::VecDeque,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::{Mutex, Notify};

const SUBSCRIBER_QUEUE_MAX_OBJECTS: usize = 16;
const SUBSCRIBER_QUEUE_MAX_BYTES: usize = 1024 * 1024;
const SUBSCRIBER_QUEUE_MAX_VIDEO_DELTAS: usize = 6;
const SUBSCRIBER_VIDEO_DELTA_MAX_AGE: Duration = Duration::from_millis(250);
const SUBSCRIBER_SLOW_STRIKE_LIMIT: u32 = 12;
const SUBSCRIBER_SLOW_STRIKE_WINDOW: Duration = Duration::from_secs(10);

pub(super) struct SubscriberQueue {
    inner: Mutex<SubscriberQueueInner>,
    notify: Notify,
}

#[derive(Default)]
struct SubscriberQueueInner {
    frames: VecDeque<QueuedFrame>,
    bytes: usize,
    closed: bool,
    slow_strikes: u32,
    first_slow_strike_at: Option<Instant>,
    queued_objects: u64,
    dropped_delta: u64,
    dropped_non_delta: u64,
    slow_events: u64,
}

#[derive(Clone)]
pub(super) struct QueuedFrame {
    pub(super) frame: Arc<[u8]>,
    pub(super) priority: ObjectPriority,
    pub(super) datagram: bool,
    enqueued_at: Instant,
}

#[derive(Debug, Default, Clone, Copy)]
pub(super) struct QueuePushResult {
    pub(super) queued: bool,
    pub(super) dropped_delta: u64,
    pub(super) dropped_non_delta: u64,
    pub(super) marked_slow: bool,
    pub(super) disconnect: bool,
}

impl SubscriberQueue {
    pub(super) fn new() -> Self {
        Self {
            inner: Mutex::new(SubscriberQueueInner::default()),
            notify: Notify::new(),
        }
    }

    pub(super) async fn push(
        &self,
        frame: Arc<[u8]>,
        priority: ObjectPriority,
        datagram: bool,
    ) -> QueuePushResult {
        let mut inner = self.inner.lock().await;
        let mut result = QueuePushResult::default();
        if inner.closed {
            result.marked_slow = true;
            result.disconnect = true;
            inner.slow_events += 1;
            if priority == ObjectPriority::VideoDelta {
                result.dropped_delta += 1;
                inner.dropped_delta += 1;
            } else {
                result.dropped_non_delta += 1;
                inner.dropped_non_delta += 1;
            }
            return result;
        }

        let now = Instant::now();
        let expired = remove_expired_delta(&mut inner, now);
        result.dropped_delta += expired;
        inner.dropped_delta += expired;

        if priority == ObjectPriority::VideoKeyframe {
            let stale = remove_all_video_deltas(&mut inner);
            result.dropped_delta += stale;
            inner.dropped_delta += stale;
        } else if priority == ObjectPriority::VideoDelta {
            while queued_video_delta_count(&inner) >= SUBSCRIBER_QUEUE_MAX_VIDEO_DELTAS {
                if remove_oldest_delta(&mut inner) {
                    result.dropped_delta += 1;
                    inner.dropped_delta += 1;
                } else {
                    break;
                }
            }
        }

        while queue_exceeds_limits(&inner, frame.len()) {
            if remove_oldest_delta(&mut inner) {
                result.dropped_delta += 1;
                inner.dropped_delta += 1;
            } else {
                break;
            }
        }

        if queue_exceeds_limits(&inner, frame.len()) {
            result.marked_slow = true;
            inner.slow_events += 1;
            result.disconnect = record_slow_strike(&mut inner);
            if priority == ObjectPriority::VideoDelta {
                result.dropped_delta += 1;
                inner.dropped_delta += 1;
            } else {
                result.dropped_non_delta += 1;
                inner.dropped_non_delta += 1;
            }
            return result;
        }

        inner.bytes += frame.len();
        inner.frames.push_back(QueuedFrame {
            frame,
            priority,
            datagram,
            enqueued_at: now,
        });
        inner.queued_objects += 1;
        result.queued = true;
        drop(inner);
        self.notify.notify_one();
        result
    }

    pub(super) async fn pop(&self) -> Option<QueuedFrame> {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            {
                let mut inner = self.inner.lock().await;
                let expired = remove_expired_delta(&mut inner, Instant::now());
                inner.dropped_delta += expired;
                if let Some(frame) = inner.frames.pop_front() {
                    inner.bytes = inner.bytes.saturating_sub(frame.frame.len());
                    return Some(frame);
                }
                if inner.closed {
                    return None;
                }
            }

            notified.await;
        }
    }

    #[cfg(test)]
    pub(super) async fn try_pop(&self) -> Option<QueuedFrame> {
        let mut inner = self.inner.lock().await;
        let expired = remove_expired_delta(&mut inner, Instant::now());
        inner.dropped_delta += expired;
        let frame = inner.frames.pop_front()?;
        inner.bytes = inner.bytes.saturating_sub(frame.frame.len());
        Some(frame)
    }

    pub(super) async fn close(&self) {
        let mut inner = self.inner.lock().await;
        inner.closed = true;
        inner.frames.clear();
        inner.bytes = 0;
        drop(inner);
        self.notify.notify_waiters();
    }

    pub(super) async fn drop_all_video_deltas(&self) -> u64 {
        let mut inner = self.inner.lock().await;
        let dropped = remove_all_video_deltas(&mut inner);
        inner.dropped_delta += dropped;
        dropped
    }

    pub(super) async fn record_dropped_object(&self, priority: ObjectPriority) -> (u64, u64) {
        let mut inner = self.inner.lock().await;
        if priority == ObjectPriority::VideoDelta {
            inner.dropped_delta += 1;
            (1, 0)
        } else {
            inner.dropped_non_delta += 1;
            (0, 1)
        }
    }

    pub(super) async fn snapshot(&self) -> SubscriberQueueSnapshot {
        let inner = self.inner.lock().await;
        SubscriberQueueSnapshot {
            queued_objects: inner.frames.len(),
            queued_bytes: inner.bytes,
            slow_strikes: inner.slow_strikes,
            total_queued_objects: inner.queued_objects,
            dropped_delta: inner.dropped_delta,
            dropped_non_delta: inner.dropped_non_delta,
            slow_events: inner.slow_events,
            closed: inner.closed,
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

fn queue_exceeds_limits(inner: &SubscriberQueueInner, incoming_bytes: usize) -> bool {
    inner.frames.len() >= SUBSCRIBER_QUEUE_MAX_OBJECTS
        || inner.bytes.saturating_add(incoming_bytes) > SUBSCRIBER_QUEUE_MAX_BYTES
}

fn remove_oldest_delta(inner: &mut SubscriberQueueInner) -> bool {
    let Some(index) = inner
        .frames
        .iter()
        .position(|frame| frame.priority == ObjectPriority::VideoDelta)
    else {
        return false;
    };
    if let Some(removed) = inner.frames.remove(index) {
        inner.bytes = inner.bytes.saturating_sub(removed.frame.len());
        return true;
    }
    false
}

fn remove_all_video_deltas(inner: &mut SubscriberQueueInner) -> u64 {
    let mut removed_count = 0;
    let mut index = 0;
    while index < inner.frames.len() {
        if inner.frames[index].priority == ObjectPriority::VideoDelta {
            if let Some(removed) = inner.frames.remove(index) {
                inner.bytes = inner.bytes.saturating_sub(removed.frame.len());
                removed_count += 1;
            }
        } else {
            index += 1;
        }
    }
    removed_count
}

fn queued_video_delta_count(inner: &SubscriberQueueInner) -> usize {
    inner
        .frames
        .iter()
        .filter(|frame| frame.priority == ObjectPriority::VideoDelta)
        .count()
}

fn remove_expired_delta(inner: &mut SubscriberQueueInner, now: Instant) -> u64 {
    let mut removed_count = 0;
    let mut index = 0;
    while index < inner.frames.len() {
        let expired = inner.frames[index].priority == ObjectPriority::VideoDelta
            && now.duration_since(inner.frames[index].enqueued_at)
                >= SUBSCRIBER_VIDEO_DELTA_MAX_AGE;
        if expired {
            if let Some(removed) = inner.frames.remove(index) {
                inner.bytes = inner.bytes.saturating_sub(removed.frame.len());
                removed_count += 1;
            }
        } else {
            index += 1;
        }
    }
    removed_count
}

fn record_slow_strike(inner: &mut SubscriberQueueInner) -> bool {
    let now = Instant::now();
    match inner.first_slow_strike_at {
        Some(first) if now.duration_since(first) <= SUBSCRIBER_SLOW_STRIKE_WINDOW => {
            inner.slow_strikes += 1;
        }
        _ => {
            inner.first_slow_strike_at = Some(now);
            inner.slow_strikes = 1;
        }
    }
    inner.slow_strikes >= SUBSCRIBER_SLOW_STRIKE_LIMIT
}

#[cfg(test)]
mod tests {
    use super::*;
    use moqcast_core::ObjectPriority;
    use std::{sync::Arc, time::Duration};

    #[tokio::test]
    async fn keyframe_evicts_queued_deltas_from_previous_gop() {
        let queue = SubscriberQueue::new();
        let delta: Arc<[u8]> = Arc::from(vec![1_u8]);
        let audio: Arc<[u8]> = Arc::from(vec![2_u8]);
        let keyframe: Arc<[u8]> = Arc::from(vec![3_u8]);

        assert!(
            queue
                .push(delta, ObjectPriority::VideoDelta, false)
                .await
                .queued
        );
        assert!(queue.push(audio, ObjectPriority::Audio, true).await.queued);
        let result = queue
            .push(keyframe, ObjectPriority::VideoKeyframe, false)
            .await;

        assert!(result.queued);
        assert_eq!(result.dropped_delta, 1);
        assert_eq!(
            queue.try_pop().await.unwrap().priority,
            ObjectPriority::Audio
        );
        let queued_keyframe = queue.try_pop().await.unwrap();
        assert_eq!(queued_keyframe.priority, ObjectPriority::VideoKeyframe);
        assert!(queue.try_pop().await.is_none());
    }

    #[tokio::test]
    async fn closing_subscriber_queue_wakes_waiting_consumer() {
        let queue = Arc::new(SubscriberQueue::new());
        let waiting_queue = Arc::clone(&queue);
        let waiter = tokio::spawn(async move { waiting_queue.pop().await });
        tokio::task::yield_now().await;

        queue.close().await;

        let result = tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .expect("queue waiter should wake")
            .expect("queue waiter should not panic");
        assert!(result.is_none());
    }
}
