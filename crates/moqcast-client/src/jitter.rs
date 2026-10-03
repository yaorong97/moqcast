//! Bounded sequence reordering for native media receivers.

use moqcast_transport::media::MediaObject;
use std::collections::BTreeMap;

/// A bounded sequence reordering buffer for datagram-capable media tracks.
/// It adds at most `reorder_window` objects of playout delay and advances past
/// missing objects once the bounded window fills, so one lost datagram cannot
/// stall live playback indefinitely.
#[derive(Debug)]
pub struct NativeMediaJitterBuffer {
    pending: BTreeMap<u64, MediaObject>,
    expected_sequence: Option<u64>,
    reorder_window: usize,
    dropped_late_objects: u64,
    dropped_gap_objects: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NativeMediaJitterStats {
    pub queued_objects: usize,
    pub dropped_late_objects: u64,
    pub dropped_gap_objects: u64,
}

impl NativeMediaJitterBuffer {
    pub fn new(reorder_window: usize) -> Self {
        Self {
            pending: BTreeMap::new(),
            expected_sequence: None,
            reorder_window: reorder_window.max(1),
            dropped_late_objects: 0,
            dropped_gap_objects: 0,
        }
    }

    pub fn push(&mut self, object: MediaObject) -> Vec<MediaObject> {
        let sequence = object.header.sequence;
        if self
            .expected_sequence
            .is_some_and(|expected| sequence < expected)
        {
            self.dropped_late_objects = self.dropped_late_objects.saturating_add(1);
            return Vec::new();
        }
        self.expected_sequence.get_or_insert(sequence);
        if self.pending.insert(sequence, object).is_some() {
            self.dropped_late_objects = self.dropped_late_objects.saturating_add(1);
        }
        self.drain_ready(false)
    }

    pub fn flush(&mut self) -> Vec<MediaObject> {
        self.drain_ready(true)
    }

    pub fn stats(&self) -> NativeMediaJitterStats {
        NativeMediaJitterStats {
            queued_objects: self.pending.len(),
            dropped_late_objects: self.dropped_late_objects,
            dropped_gap_objects: self.dropped_gap_objects,
        }
    }

    fn drain_ready(&mut self, force: bool) -> Vec<MediaObject> {
        let mut ready = Vec::new();
        loop {
            let Some(expected) = self.expected_sequence else {
                break;
            };
            if let Some(object) = self.pending.remove(&expected) {
                self.expected_sequence = Some(expected.saturating_add(1));
                ready.push(object);
                continue;
            }
            if !force && self.pending.len() < self.reorder_window {
                break;
            }
            let Some((&next, _)) = self.pending.first_key_value() else {
                break;
            };
            self.dropped_gap_objects = self
                .dropped_gap_objects
                .saturating_add(next.saturating_sub(expected));
            self.expected_sequence = Some(next);
        }
        ready
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::media::media_object;
    use moqcast_core::{ObjectPriority, PayloadKind};

    #[test]
    fn jitter_buffer_reorders_and_skips_a_bounded_missing_sequence() {
        let mut buffer = NativeMediaJitterBuffer::new(2);
        let object = |sequence| {
            media_object(
                "camera/main/video",
                0,
                sequence,
                sequence,
                1,
                Some(1),
                ObjectPriority::VideoDelta,
                PayloadKind::EncodedVideoChunk,
                vec![],
            )
        };
        assert_eq!(buffer.push(object(10)).len(), 1);
        assert!(buffer.push(object(12)).is_empty());
        let ready = buffer.push(object(11));
        assert_eq!(
            ready
                .iter()
                .map(|object| object.header.sequence)
                .collect::<Vec<_>>(),
            vec![11, 12]
        );
        assert!(buffer.push(object(14)).is_empty());
        let ready = buffer.push(object(15));
        assert_eq!(ready[0].header.sequence, 14);
        assert_eq!(buffer.stats().dropped_gap_objects, 1);
    }
}
