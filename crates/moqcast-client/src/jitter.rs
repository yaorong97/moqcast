//! Bounded Location reordering for native media receivers.

use moqcast_core::ObjectPriority;
use moqcast_transport::media::MediaObject;
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

/// MOQT Location `(group_id, object_id)`. Object IDs are scoped to their Group
/// (draft-23 §2.1), so this is the only track-wide order on the wire.
type Location = (u64, u64);

/// A bounded Location reordering buffer for datagram-capable media tracks.
/// It adds at most `reorder_window` objects of playout delay and advances past
/// a Location gap once the bounded window fills, so one lost datagram cannot
/// stall live playback indefinitely.
///
/// A gap is not proof of loss: draft-23 allows Object ID gaps, and only
/// PRIOR_OBJECT_ID_GAP declares an absence. Skips are therefore counted as
/// events (`skipped_gaps`), never as a number of lost objects.
#[derive(Debug)]
pub struct NativeMediaJitterBuffer {
    pending: BTreeMap<Location, MediaObject>,
    last_released: Option<Location>,
    reorder_window: usize,
    dropped_late_objects: u64,
    skipped_gaps: u64,
    gap_since: Option<Instant>,
    video: bool,
    waiting_for_keyframe: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NativeMediaJitterStats {
    pub queued_objects: usize,
    /// Received objects discarded as duplicates or behind the playout point.
    pub dropped_late_objects: u64,
    /// Times playout advanced over a Location gap without the reorder window
    /// filling it. The gap may be loss or an Object ID the publisher skipped.
    pub skipped_gaps: u64,
}

impl NativeMediaJitterBuffer {
    pub fn new(reorder_window: usize) -> Self {
        Self {
            pending: BTreeMap::new(),
            last_released: None,
            reorder_window: reorder_window.max(1),
            dropped_late_objects: 0,
            skipped_gaps: 0,
            gap_since: None,
            video: false,
            waiting_for_keyframe: false,
        }
    }

    /// Video gaps invalidate all following deltas until an independent frame.
    pub fn new_video(reorder_window: usize) -> Self {
        Self {
            video: true,
            waiting_for_keyframe: true,
            ..Self::new(reorder_window)
        }
    }

    pub fn waiting_for_keyframe(&self) -> bool {
        self.waiting_for_keyframe
    }

    pub fn push(&mut self, object: MediaObject) -> Vec<MediaObject> {
        self.push_at(object, Instant::now())
    }

    pub fn push_at(&mut self, object: MediaObject, now: Instant) -> Vec<MediaObject> {
        let location = object.header.location();
        if self.last_released.is_some_and(|last| location <= last) {
            self.dropped_late_objects = self.dropped_late_objects.saturating_add(1);
            return Vec::new();
        }
        if self.video {
            if object.header.priority == ObjectPriority::VideoKeyframe {
                self.pending.clear();
                self.gap_since = None;
                self.waiting_for_keyframe = false;
                self.last_released = Some(location);
                return vec![object];
            }
            if self.waiting_for_keyframe {
                return Vec::new();
            }
        }
        if self.pending.insert(location, object).is_some() {
            self.dropped_late_objects = self.dropped_late_objects.saturating_add(1);
        }
        let expired = self
            .gap_since
            .is_some_and(|since| now.saturating_duration_since(since) >= Duration::from_millis(40));
        let ready = self.drain_ready(expired);
        if self.pending.is_empty() {
            self.gap_since = None;
        } else {
            self.gap_since.get_or_insert(now);
        }
        ready
    }

    /// Call periodically, including when no more packets arrive.
    pub fn poll(&mut self, now: Instant) -> Vec<MediaObject> {
        let expired = self
            .gap_since
            .is_some_and(|since| now.saturating_duration_since(since) >= Duration::from_millis(40));
        let ready = self.drain_ready(expired);
        if self.pending.is_empty() {
            self.gap_since = None;
        }
        ready
    }

    pub fn flush(&mut self) -> Vec<MediaObject> {
        self.drain_ready(true)
    }

    pub fn stats(&self) -> NativeMediaJitterStats {
        NativeMediaJitterStats {
            queued_objects: self.pending.len(),
            dropped_late_objects: self.dropped_late_objects,
            skipped_gaps: self.skipped_gaps,
        }
    }

    fn drain_ready(&mut self, force: bool) -> Vec<MediaObject> {
        let mut ready = Vec::new();
        while let Some((&next, _)) = self.pending.first_key_value() {
            if !self.last_released.is_none_or(|last| follows(last, next)) {
                if !force && self.pending.len() < self.reorder_window {
                    break;
                }
                self.skipped_gaps = self.skipped_gaps.saturating_add(1);
                if self.video {
                    self.pending.clear();
                    self.waiting_for_keyframe = true;
                    self.gap_since = None;
                    break;
                }
            }
            if let Some(object) = self.pending.remove(&next) {
                self.last_released = Some(next);
                ready.push(object);
            }
        }
        ready
    }
}

/// Whether `next` can be released right after `last` without waiting for a
/// reordered object. A later Group starting at Object 0 follows directly:
/// Group IDs may have gaps (draft-23 §2.3.1) and a new Group is an
/// independent join point.
fn follows(last: Location, next: Location) -> bool {
    if next.0 == last.0 {
        next.1 == last.1.saturating_add(1)
    } else {
        next.1 == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::media::media_object;
    use moqcast_core::{ObjectPriority, PayloadKind};

    fn object(group_id: u64, object_id: u64) -> MediaObject {
        media_object(
            "camera/main/video",
            group_id,
            object_id,
            1,
            Some(1),
            ObjectPriority::VideoDelta,
            PayloadKind::EncodedVideoChunk,
            vec![],
        )
    }

    fn locations(objects: &[MediaObject]) -> Vec<Location> {
        objects
            .iter()
            .map(|object| object.header.location())
            .collect()
    }

    #[test]
    fn audio_gap_expires_without_another_packet() {
        let now = Instant::now();
        let mut buffer = NativeMediaJitterBuffer::new(4);
        buffer.push_at(object(0, 0), now);
        assert!(buffer.push_at(object(0, 2), now).is_empty());
        assert!(buffer.poll(now + Duration::from_millis(39)).is_empty());
        assert_eq!(
            locations(&buffer.poll(now + Duration::from_millis(40))),
            vec![(0, 2)]
        );
    }

    #[test]
    fn video_gap_discards_dependent_frames_until_new_keyframe() {
        let now = Instant::now();
        let mut buffer = NativeMediaJitterBuffer::new_video(4);
        let mut key = object(1, 0);
        key.header.priority = ObjectPriority::VideoKeyframe;
        assert_eq!(buffer.push_at(key, now).len(), 1);
        assert!(buffer.push_at(object(1, 2), now).is_empty());
        assert!(buffer.poll(now + Duration::from_millis(40)).is_empty());
        assert!(buffer.waiting_for_keyframe());
        assert!(buffer.push_at(object(1, 3), now).is_empty());
        let mut key = object(2, 0);
        key.header.priority = ObjectPriority::VideoKeyframe;
        assert_eq!(buffer.push_at(key, now).len(), 1);
        assert!(!buffer.waiting_for_keyframe());
        assert_eq!(buffer.push_at(object(2, 1), now).len(), 1);
        assert_eq!(buffer.stats().skipped_gaps, 1);
    }

    #[test]
    fn jitter_buffer_reorders_and_skips_a_bounded_missing_object() {
        let mut buffer = NativeMediaJitterBuffer::new(2);
        assert_eq!(buffer.push(object(0, 10)).len(), 1);
        assert!(buffer.push(object(0, 12)).is_empty());
        let ready = buffer.push(object(0, 11));
        assert_eq!(locations(&ready), vec![(0, 11), (0, 12)]);
        assert!(buffer.push(object(0, 14)).is_empty());
        let ready = buffer.push(object(0, 15));
        assert_eq!(locations(&ready), vec![(0, 14), (0, 15)]);
        assert_eq!(buffer.stats().skipped_gaps, 1);
    }

    #[test]
    fn jitter_buffer_counts_a_wide_gap_as_one_skip() {
        let mut buffer = NativeMediaJitterBuffer::new(2);
        assert_eq!(buffer.push(object(0, 0)).len(), 1);
        assert!(buffer.push(object(0, 50)).is_empty());
        assert_eq!(
            locations(&buffer.push(object(0, 51))),
            vec![(0, 50), (0, 51)]
        );
        assert_eq!(buffer.stats().skipped_gaps, 1);
    }

    #[test]
    fn jitter_buffer_starts_mid_group_without_reporting_a_gap() {
        let mut buffer = NativeMediaJitterBuffer::new(4);
        assert_eq!(locations(&buffer.push(object(7, 12))), vec![(7, 12)]);
        assert_eq!(locations(&buffer.push(object(7, 13))), vec![(7, 13)]);
        assert_eq!(locations(&buffer.push(object(8, 0))), vec![(8, 0)]);
        assert_eq!(buffer.stats(), NativeMediaJitterStats::default());
    }

    #[test]
    fn jitter_buffer_continues_when_object_ids_restart_in_a_new_group() {
        let mut buffer = NativeMediaJitterBuffer::new(4);
        for object_id in 0..3 {
            assert_eq!(buffer.push(object(1, object_id)).len(), 1);
        }
        assert_eq!(locations(&buffer.push(object(2, 0))), vec![(2, 0)]);
        assert_eq!(locations(&buffer.push(object(2, 1))), vec![(2, 1)]);
        assert!(buffer.push(object(1, 2)).is_empty());
        let stats = buffer.stats();
        assert_eq!(stats.dropped_late_objects, 1);
        assert_eq!(stats.skipped_gaps, 0);
    }

    #[test]
    fn jitter_buffer_waits_for_the_start_of_a_reordered_group() {
        let mut buffer = NativeMediaJitterBuffer::new(4);
        assert_eq!(buffer.push(object(1, 0)).len(), 1);
        assert!(buffer.push(object(2, 1)).is_empty());
        let ready = buffer.push(object(2, 0));
        assert_eq!(locations(&ready), vec![(2, 0), (2, 1)]);
    }
}
