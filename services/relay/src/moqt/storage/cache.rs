use super::Stored;
use moqcast_transport::moqt as wire;
use std::{
    collections::{btree_map::Entry, BTreeMap, VecDeque},
    sync::Arc,
    time::Instant,
};

const TRACK_BYTES: usize = 8 * 1024 * 1024;
const TRACK_OBJECTS: usize = 4096;

// Snapshotting the eviction queue copies only metadata. The cache and
// snapshots never need separate indexes or shared ownership of payloads.
#[derive(Clone, Copy)]
pub(super) struct CacheEntry {
    pub(super) location: wire::Location,
    // Both sizes fit within TRACK_BYTES. Keep the eviction queue compact for stats snapshots.
    pub(super) payload_bytes: u32,
    cache_bytes: u32,
    pub(super) expires_at: Option<Instant>,
}

impl CacheEntry {
    fn new(stored: &Stored, cache_bytes: usize) -> Self {
        const { assert!(TRACK_BYTES <= u32::MAX as usize) };
        debug_assert!(stored.object.payload.len() <= cache_bytes && cache_bytes <= TRACK_BYTES);
        Self {
            location: stored.object.location(),
            payload_bytes: stored.object.payload.len() as u32,
            cache_bytes: cache_bytes as u32,
            expires_at: stored.expires_at,
        }
    }
}

#[derive(Default)]
pub(super) struct TrackCache {
    objects: BTreeMap<wire::Location, Arc<Stored>>,
    bytes: usize,
    order: VecDeque<CacheEntry>,
}

impl TrackCache {
    pub(super) fn bytes(&self) -> usize {
        self.bytes
    }

    pub(super) fn len(&self) -> usize {
        self.objects.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.objects.is_empty()
    }

    pub(super) fn get(&self, location: &wire::Location) -> Option<&Stored> {
        self.objects.get(location).map(Arc::as_ref)
    }

    pub(super) fn snapshot_range(
        &self,
        start: wire::Location,
        end: wire::Location,
    ) -> Vec<Arc<Stored>> {
        let now = Instant::now();
        self.objects
            .range(start..=end)
            .filter(|(_, object)| object.expires_at.is_none_or(|deadline| deadline >= now))
            .map(|(_, object)| Arc::clone(object))
            .collect()
    }

    pub(super) fn snapshot_entries(&self) -> VecDeque<CacheEntry> {
        self.order.clone()
    }

    pub(super) fn insert(&mut self, stored: Arc<Stored>, bytes: usize) {
        if bytes > TRACK_BYTES {
            return;
        }
        let entry = CacheEntry::new(&stored, bytes);
        let Entry::Vacant(slot) = self.objects.entry(entry.location) else {
            return;
        };
        slot.insert(stored);
        self.order.push_back(entry);
        self.bytes += bytes;
        while self.bytes > TRACK_BYTES || self.len() > TRACK_OBJECTS {
            if self.evict_oldest().is_none() {
                break;
            }
        }
    }

    pub(super) fn evict_oldest(&mut self) -> Option<usize> {
        let entry = self.order.pop_front()?;
        self.objects.remove(&entry.location)?;
        let bytes = entry.cache_bytes as usize;
        self.bytes -= bytes;
        Some(bytes)
    }

    pub(super) fn clear(&mut self) -> usize {
        self.objects.clear();
        self.order.clear();
        std::mem::take(&mut self.bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::super::{test_registry, Registry};
    use crate::moqt::tests::support::{key, stored};
    use moqcast_transport::moqt::{self as wire, property, Location, Property, PropertyValue};
    use std::{sync::Arc, time::Duration};

    #[test]
    fn per_track_cache_is_bounded() {
        let (mut registry, owner, key) = test_registry();
        for id in 0..5000 {
            registry.ingest(&key, owner, stored(1, id)).unwrap();
        }
        let snapshot = registry
            .fetch_snapshot(
                &key,
                Location {
                    group_id: 1,
                    object_id: 0,
                },
                Location {
                    group_id: 1,
                    object_id: u64::MAX,
                },
            )
            .unwrap();
        assert!(snapshot.objects.len() <= super::TRACK_OBJECTS);
        assert!(snapshot.objects.first().unwrap().object.object_id > 0);
    }

    #[test]
    fn cache_expiry_removes_payload_and_reports_unknown() {
        let mut registry = Registry::default();
        let owner = uuid::Uuid::new_v4();
        let key = key();
        registry
            .register_publication(
                &key,
                owner,
                &[Property {
                    kind: property::MAX_CACHE_DURATION,
                    value: PropertyValue::VarInt(10),
                }],
                None,
                &crate::RelayLimits::default(),
            )
            .unwrap();
        let mut object = (*stored(8, 0)).clone();
        object.received = std::time::Instant::now() - Duration::from_secs(1);
        registry.ingest(&key, owner, Arc::new(object)).unwrap();
        let snapshot = registry
            .fetch_snapshot(
                &key,
                Location {
                    group_id: 8,
                    object_id: 0,
                },
                Location {
                    group_id: 8,
                    object_id: 0,
                },
            )
            .unwrap();
        assert!(snapshot.objects.is_empty());
        assert!(matches!(
            snapshot.records(false)[0],
            wire::FetchRecord::EndOfRange {
                kind: wire::RangeKind::Unknown,
                ..
            }
        ));
    }
}
