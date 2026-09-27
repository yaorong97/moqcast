use moqcast_core::{Namespace, ObjectPriority, TrackName};
use moqcast_transport::MediaObject;
use std::{collections::HashMap, sync::Arc};

const MAX_REPLAY_OBJECTS_PER_TRACK: usize = 180;
const MAX_REPLAY_BYTES_PER_TRACK: usize = 2 * 1024 * 1024;

#[derive(Debug, Default)]
pub(super) struct RelayCatalog {
    latest_groups: HashMap<(String, TrackName), ReplayGroup>,
    cached_objects: HashMap<(String, TrackName), Vec<Arc<MediaObject>>>,
    object_counts: HashMap<(String, TrackName), u64>,
}

#[derive(Debug, Default, Clone)]
struct ReplayGroup {
    group_id: u64,
    payload_bytes: usize,
    objects: Vec<Arc<MediaObject>>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(super) struct ReplayGroupStats {
    pub(super) namespace: String,
    pub(super) track: String,
    pub(super) group_id: u64,
    pub(super) objects: usize,
    pub(super) payload_bytes: usize,
}

impl RelayCatalog {
    pub(super) fn ingest_object(&mut self, namespace: &Namespace, object: Arc<MediaObject>) {
        let key = (namespace.as_moq_path(), object.header.track.clone());
        let object_count = self.object_counts.entry(key.clone()).or_default();
        *object_count = object_count.saturating_add(1);
        if object.payload.len() > MAX_REPLAY_BYTES_PER_TRACK {
            return;
        }

        let cached = self.cached_objects.entry(key.clone()).or_default();
        cached.push(Arc::clone(&object));
        trim_cached_objects(cached);

        if object.header.priority == ObjectPriority::VideoKeyframe {
            self.latest_groups.insert(
                key,
                ReplayGroup {
                    group_id: object.header.group_id,
                    payload_bytes: object.payload.len(),
                    objects: vec![object],
                },
            );
            return;
        }

        if let Some(group) = self.latest_groups.get_mut(&key) {
            if group.group_id == object.header.group_id {
                group.payload_bytes = group.payload_bytes.saturating_add(object.payload.len());
                group.objects.push(object);
                trim_replay_group(group);
            }
        }
    }

    #[cfg(test)]
    pub(super) fn latest_keyframe(
        &self,
        namespace: &Namespace,
        track: &TrackName,
    ) -> Option<&MediaObject> {
        self.latest_groups
            .get(&(namespace.as_moq_path(), track.clone()))
            .and_then(|group| group.objects.first().map(AsRef::as_ref))
    }

    #[cfg(test)]
    pub(super) fn latest_group(
        &self,
        namespace: &Namespace,
        track: &TrackName,
    ) -> Vec<Arc<MediaObject>> {
        self.latest_groups
            .get(&(namespace.as_moq_path(), track.clone()))
            .map(|group| group.objects.clone())
            .unwrap_or_default()
    }

    #[cfg(test)]
    pub(super) fn object_count(&self, namespace: &Namespace, track: &TrackName) -> u64 {
        self.object_counts
            .get(&(namespace.as_moq_path(), track.clone()))
            .copied()
            .unwrap_or_default()
    }

    /// Returns locally cached objects in the draft-18 half-open Location
    /// interval `[start, end)`.  `end.object_id == 0` means through the end
    /// of `end.group_id`, as specified for FETCH ranges.
    pub(super) fn fetch_range(
        &self,
        namespace: &Namespace,
        track: &TrackName,
        start: (u64, u64),
        end: (u64, u64),
    ) -> Vec<Arc<MediaObject>> {
        self.cached_objects
            .get(&(namespace.as_moq_path(), track.clone()))
            .map(|objects| {
                let mut result = objects
                    .iter()
                    .filter(|object| {
                        let location = (object.header.group_id, object.header.object_id);
                        location >= start
                            && if end.1 == 0 {
                                object.header.group_id <= end.0
                            } else {
                                location < end
                            }
                    })
                    .cloned()
                    .collect::<Vec<_>>();
                result.sort_by_key(|object| (object.header.group_id, object.header.object_id));
                result
            })
            .unwrap_or_default()
    }

    pub(super) fn largest_location(
        &self,
        namespace: &Namespace,
        track: &TrackName,
    ) -> Option<(u64, u64)> {
        self.cached_objects
            .get(&(namespace.as_moq_path(), track.clone()))
            .and_then(|objects| {
                objects
                    .iter()
                    .map(|object| (object.header.group_id, object.header.object_id))
                    .max()
            })
    }

    pub(super) fn replay_group_stats(&self) -> Vec<ReplayGroupStats> {
        let mut stats = self
            .latest_groups
            .iter()
            .map(|((namespace, track), group)| ReplayGroupStats {
                namespace: namespace.clone(),
                track: track.0.clone(),
                group_id: group.group_id,
                objects: group.objects.len(),
                payload_bytes: group.payload_bytes,
            })
            .collect::<Vec<_>>();
        stats.sort_by(|left, right| {
            left.namespace
                .cmp(&right.namespace)
                .then_with(|| left.track.cmp(&right.track))
        });
        stats
    }

    pub(super) fn clear_namespace(&mut self, namespace: &Namespace) -> usize {
        let namespace_path = namespace.as_moq_path();
        let before = self.latest_groups.len();
        self.latest_groups
            .retain(|(cached_namespace, _), _| cached_namespace != &namespace_path);
        self.cached_objects
            .retain(|(cached_namespace, _), _| cached_namespace != &namespace_path);
        self.object_counts
            .retain(|(cached_namespace, _), _| cached_namespace != &namespace_path);
        before - self.latest_groups.len()
    }
}

fn trim_cached_objects(objects: &mut Vec<Arc<MediaObject>>) {
    let mut bytes = objects
        .iter()
        .map(|object| object.payload.len())
        .sum::<usize>();
    while objects.len() > MAX_REPLAY_OBJECTS_PER_TRACK || bytes > MAX_REPLAY_BYTES_PER_TRACK {
        let removed = objects.remove(0);
        bytes = bytes.saturating_sub(removed.payload.len());
    }
}

fn trim_replay_group(group: &mut ReplayGroup) {
    while group.objects.len() > 1
        && (group.objects.len() > MAX_REPLAY_OBJECTS_PER_TRACK
            || group.payload_bytes > MAX_REPLAY_BYTES_PER_TRACK)
    {
        let removed = group.objects.remove(1);
        group.payload_bytes = group.payload_bytes.saturating_sub(removed.payload.len());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use moqcast_core::{MediaObjectHeader, MediaObjectTiming, PayloadKind, RoomId, UserId};

    #[test]
    fn ingesting_objects_updates_counts_and_replay_group_cache() {
        let namespace = Namespace {
            tenant_id: "demo".to_string(),
            room_id: RoomId("live_123".to_string()),
            publisher_id: UserId("user_1".to_string()),
        };
        let track = TrackName("camera/main/video".to_string());
        let keyframe = MediaObject {
            header: MediaObjectHeader {
                track: track.clone(),
                group_id: 1,
                object_id: 0,
                sequence: 1,
                timing: MediaObjectTiming::legacy(10),
                duration_us: Some(33_333),
                priority: ObjectPriority::VideoKeyframe,
                payload_kind: PayloadKind::EncodedVideoChunk,
            },
            payload: vec![1, 2, 3],
        };
        let delta = MediaObject {
            header: MediaObjectHeader {
                track: track.clone(),
                group_id: 1,
                object_id: 1,
                sequence: 2,
                timing: MediaObjectTiming::legacy(43_343),
                duration_us: Some(33_333),
                priority: ObjectPriority::VideoDelta,
                payload_kind: PayloadKind::EncodedVideoChunk,
            },
            payload: vec![4, 5, 6],
        };

        let mut catalog = RelayCatalog::default();
        catalog.ingest_object(&namespace, Arc::new(keyframe));
        catalog.ingest_object(&namespace, Arc::new(delta));

        assert_eq!(catalog.object_count(&namespace, &track), 2);
        assert!(catalog.latest_keyframe(&namespace, &track).is_some());
        assert_eq!(catalog.latest_group(&namespace, &track).len(), 2);
        assert_eq!(catalog.replay_group_stats()[0].objects, 2);
    }

    #[test]
    fn clear_namespace_removes_replay_groups_and_counts() {
        let namespace = Namespace {
            tenant_id: "demo".to_string(),
            room_id: RoomId("live_123".to_string()),
            publisher_id: UserId("user_1".to_string()),
        };
        let track = TrackName("camera/main/video".to_string());
        let object = MediaObject {
            header: MediaObjectHeader {
                track: track.clone(),
                group_id: 1,
                object_id: 0,
                sequence: 1,
                timing: MediaObjectTiming::legacy(10),
                duration_us: Some(33_333),
                priority: ObjectPriority::VideoKeyframe,
                payload_kind: PayloadKind::EncodedVideoChunk,
            },
            payload: vec![1, 2, 3],
        };
        let mut catalog = RelayCatalog::default();
        catalog.ingest_object(&namespace, Arc::new(object));

        assert_eq!(catalog.clear_namespace(&namespace), 1);
        assert!(catalog.latest_group(&namespace, &track).is_empty());
        assert_eq!(catalog.object_count(&namespace, &track), 0);
    }

    #[test]
    fn replay_views_share_object_payloads() {
        let namespace = Namespace {
            tenant_id: "demo".to_string(),
            room_id: RoomId("live_123".to_string()),
            publisher_id: UserId("user_1".to_string()),
        };
        let track = TrackName("camera/main/video".to_string());
        let object = Arc::new(MediaObject {
            header: MediaObjectHeader {
                track: track.clone(),
                group_id: 1,
                object_id: 0,
                sequence: 1,
                timing: MediaObjectTiming::legacy(10),
                duration_us: None,
                priority: ObjectPriority::VideoKeyframe,
                payload_kind: PayloadKind::EncodedVideoChunk,
            },
            payload: vec![1, 2, 3],
        });
        let mut catalog = RelayCatalog::default();
        catalog.ingest_object(&namespace, Arc::clone(&object));

        let key = (namespace.as_moq_path(), track);
        let cached = &catalog.cached_objects[&key][0];
        let latest = &catalog.latest_groups[&key].objects[0];
        assert!(Arc::ptr_eq(&object, cached));
        assert!(Arc::ptr_eq(cached, latest));
    }

    #[test]
    fn object_larger_than_replay_limit_is_counted_but_not_cached() {
        let namespace = Namespace {
            tenant_id: "demo".to_string(),
            room_id: RoomId("live_123".to_string()),
            publisher_id: UserId("user_1".to_string()),
        };
        let track = TrackName("camera/main/video".to_string());
        let object = MediaObject {
            header: MediaObjectHeader {
                track: track.clone(),
                group_id: 1,
                object_id: 0,
                sequence: 1,
                timing: MediaObjectTiming::legacy(10),
                duration_us: None,
                priority: ObjectPriority::VideoKeyframe,
                payload_kind: PayloadKind::EncodedVideoChunk,
            },
            payload: vec![0; MAX_REPLAY_BYTES_PER_TRACK + 1],
        };
        let mut catalog = RelayCatalog::default();

        catalog.ingest_object(&namespace, Arc::new(object));

        assert_eq!(catalog.object_count(&namespace, &track), 1);
        assert!(catalog.latest_group(&namespace, &track).is_empty());
        assert!(catalog
            .fetch_range(&namespace, &track, (0, 0), (u64::MAX, u64::MAX))
            .is_empty());
    }
}
