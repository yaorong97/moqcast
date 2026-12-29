use crate::RelayLimits;
use moqcast_transport::moqt::{self as wire, request_error};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::{futures::OwnedNotified, mpsc, Notify};

#[cfg(feature = "bench")]
pub mod bench;
mod cache;
mod properties;
mod replay;
mod stats;
mod subscriber;

use cache::TrackCache;
pub(super) use properties::{property_value, validate_track_properties};
pub(super) use replay::{FetchSnapshot, PlannedRecord};
use stats::CumulativeCounters;
pub(super) use stats::TrackCounters;
pub(super) use subscriber::Event;
use subscriber::TrackSubscriber;

const CACHE_BYTES: usize = 64 * 1024 * 1024;
const MAX_CLOSED_STREAMS: usize = 4096;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct Key {
    pub namespace: wire::Namespace,
    pub track: wire::TrackName,
}
#[derive(Clone, Copy)]
pub(super) struct DatagramFlags {
    pub zero_object_id: bool,
    pub end_of_group: bool,
    pub status_present: bool,
}

#[derive(Clone)]
pub(super) struct Stored {
    pub object: wire::Object<wire::StreamPayload>,
    pub header: Option<wire::SubgroupHeader>,
    pub datagram: Option<DatagramFlags>,
    pub first: bool,
    pub received: Instant,
    pub expires_at: Option<Instant>,
}

struct ObjectSize {
    queue_bytes: usize,
    cache_bytes: usize,
}

impl Stored {
    fn size(&self) -> ObjectSize {
        let overhead = self
            .object
            .properties
            .iter()
            .map(|p| match &p.value {
                wire::PropertyValue::Bytes(v) => v.len() + 32,
                _ => 32,
            })
            .sum::<usize>()
            + 256;
        ObjectSize {
            queue_bytes: self.object.payload.len() + overhead,
            cache_bytes: self.object.payload.estimated_storage_bytes() + overhead,
        }
    }
}

pub(super) struct TrackMetadata {
    pub generation: uuid::Uuid,
    pub properties: Vec<wire::Property>,
    pub largest: Option<wire::Location>,
}

// FINs can arrive out of group order. Keep the most recently finished
// subgroups for duplicate detection, leaving RESETs eligible for reopening.
#[derive(Default)]
struct ClosedStreams {
    ids: HashSet<(u64, u64)>,
    order: VecDeque<(u64, u64)>,
}

impl ClosedStreams {
    fn contains(&self, id: &(u64, u64)) -> bool {
        self.ids.contains(id)
    }

    fn record(&mut self, id: (u64, u64)) {
        // Only an open stream can finish, so this ID cannot already be present.
        if self.order.len() == MAX_CLOSED_STREAMS {
            if let Some(oldest) = self.order.pop_front() {
                self.ids.remove(&oldest);
            }
        }
        self.ids.insert(id);
        self.order.push_back(id);
    }
}

#[derive(Default)]
struct PublicationStreams {
    active: HashSet<(u64, u64)>,
    closed: ClosedStreams,
    completed: u64,
}

#[derive(Clone, Copy)]
enum StreamEnd {
    Fin,
    Reset,
}

impl PublicationStreams {
    fn open(&mut self, id: (u64, u64)) -> anyhow::Result<()> {
        if self.active.contains(&id) || self.closed.contains(&id) {
            anyhow::bail!("duplicate subgroup stream")
        }
        if self.active.len() >= 128 {
            anyhow::bail!("subgroup lifecycle limit")
        }
        self.active.insert(id);
        Ok(())
    }

    fn close(&mut self, id: (u64, u64), end: StreamEnd) -> bool {
        if !self.active.remove(&id) {
            return false;
        }
        self.completed += 1;
        if matches!(end, StreamEnd::Fin) {
            self.closed.record(id);
        }
        true
    }

    fn is_complete(&self, expected: u64) -> bool {
        self.active.is_empty() && self.completed >= expected
    }
}

#[derive(Default)]
struct Track {
    publication: Option<PublicationStreams>,
    // The generation stays with cached objects after the publication ends.
    generation: uuid::Uuid,
    properties: Vec<wire::Property>,
    max_cache_duration: Option<Duration>,
    largest: Option<wire::Location>,
    terminal: Option<wire::Location>,
    cache: TrackCache,
    subscribers: Vec<TrackSubscriber>,
    /// Only wake waiters for this track. The handle survives republication.
    notify: Arc<Notify>,
    /// LiveOutput shares these counters so sends need no registry lock.
    counters: Arc<TrackCounters>,
}

impl Track {
    fn start_publication(
        &mut self,
        generation: uuid::Uuid,
        properties: &[wire::Property],
        largest: Option<wire::Location>,
    ) -> Result<usize, u64> {
        if self.is_published() {
            return Err(request_error::MOQCAST_DUPLICATE_TRACK_REQUEST);
        }
        self.publication = Some(PublicationStreams::default());
        self.generation = generation;
        self.properties = properties.to_vec();
        self.max_cache_duration = properties::max_cache_duration(properties);
        self.largest = largest;
        self.terminal = None;
        // Old subscription guards still release their own admission slots.
        self.subscribers.clear();
        Ok(self.cache.clear())
    }

    fn is_published(&self) -> bool {
        self.publication.is_some()
    }

    fn owns_publication(&self, generation: uuid::Uuid) -> bool {
        self.generation == generation && self.is_published()
    }

    fn publication_waiter(&self, generation: uuid::Uuid, expected: u64) -> Option<OwnedNotified> {
        if self.generation != generation || self.publication.as_ref()?.is_complete(expected) {
            return None;
        }
        // Capture notify_waiters under the registry lock, before the first poll.
        Some(Arc::clone(&self.notify).notified_owned())
    }

    fn end_publication(&mut self, generation: uuid::Uuid, cumulative: &mut CumulativeCounters) {
        if !self.owns_publication(generation) {
            return;
        }
        // Normal completion, timeout and cancellation all release the same guard.
        self.publication = None;
        self.broadcast_control(cumulative, || Event::Done);
        self.notify.notify_waiters();
    }

    fn streams_mut(&mut self, generation: uuid::Uuid) -> Option<&mut PublicationStreams> {
        self.publication
            .as_mut()
            .filter(|_| self.generation == generation)
    }

    fn close_stream(
        &mut self,
        generation: uuid::Uuid,
        (group, subgroup): (u64, u64),
        end: StreamEnd,
        cumulative: &mut CumulativeCounters,
    ) {
        if !self
            .streams_mut(generation)
            .is_some_and(|streams| streams.close((group, subgroup), end))
        {
            return;
        }
        self.broadcast_control(cumulative, || match end {
            StreamEnd::Fin => Event::Fin { group, subgroup },
            StreamEnd::Reset => Event::Reset { group, subgroup },
        });
        self.notify.notify_waiters();
    }

    fn metadata(&self) -> TrackMetadata {
        TrackMetadata {
            generation: self.generation,
            properties: self.properties.clone(),
            largest: self.largest,
        }
    }

    fn subscribe(
        &mut self,
        session_id: uuid::Uuid,
        request: u64,
    ) -> Result<(mpsc::Receiver<Event>, TrackMetadata, Arc<TrackCounters>), u64> {
        if !self.is_published() {
            return Err(request_error::DOES_NOT_EXIST);
        }
        if self
            .subscribers
            .iter()
            .any(|subscriber| subscriber.belongs_to(session_id))
        {
            return Err(request_error::MOQCAST_DUPLICATE_TRACK_REQUEST);
        }
        let metadata = self.metadata();
        let (subscriber, receiver) = TrackSubscriber::channel(session_id, request);
        self.subscribers.push(subscriber);
        Ok((receiver, metadata, Arc::clone(&self.counters)))
    }

    fn ingest(
        &mut self,
        owner: uuid::Uuid,
        mut stored: Arc<Stored>,
        cumulative: &mut CumulativeCounters,
    ) -> anyhow::Result<bool> {
        if !self.accept_object(owner, &stored)? {
            return Ok(false);
        }
        let expires_at = properties::max_cache_duration(&stored.object.properties)
            .or(self.max_cache_duration)
            .and_then(|ttl| stored.received.checked_add(ttl));
        if stored.expires_at != expires_at {
            Arc::make_mut(&mut stored).expires_at = expires_at;
        }
        let size = stored.size();
        self.fanout(&stored, size.queue_bytes, cumulative);

        self.cache.insert(stored, size.cache_bytes);
        Ok(true)
    }

    fn accept_object(&mut self, owner: uuid::Uuid, stored: &Stored) -> anyhow::Result<bool> {
        if !self.owns_publication(owner) {
            anyhow::bail!("publisher no longer owns track")
        }
        let location = stored.object.location();
        if let Some(previous) = self.cache.get(&location) {
            if previous.object != stored.object {
                anyhow::bail!("immutable object was modified")
            }
            return Ok(false);
        }
        if self.terminal.is_some_and(|end| location >= end) {
            anyhow::bail!("object at or after end of track")
        }
        properties::validate_object_properties(&stored.object.properties)?;

        self.largest = Some(self.largest.map_or(location, |l| l.max(location)));
        if stored.object.status == wire::ObjectStatus::EndOfTrack {
            self.terminal = Some(location);
        }
        self.counters.record_ingest(stored);
        Ok(true)
    }

    fn fanout(
        &mut self,
        stored: &Arc<Stored>,
        queue_bytes: usize,
        cumulative: &mut CumulativeCounters,
    ) {
        if self.subscribers.is_empty() {
            return;
        }
        let dropped = self.send_to_subscribers(cumulative, |subscriber| {
            subscriber.try_enqueue(stored, queue_bytes)
        });
        let enqueued = self.subscribers.len() as u64;
        self.counters
            .record_enqueue(cumulative, stored.object.priority, enqueued, dropped);
    }

    fn broadcast_control(
        &mut self,
        cumulative: &mut CumulativeCounters,
        event: impl Fn() -> Event,
    ) {
        self.send_to_subscribers(cumulative, |subscriber| {
            subscriber.try_send_control(event())
        });
    }

    fn send_to_subscribers(
        &mut self,
        cumulative: &mut CumulativeCounters,
        send: impl FnMut(&mut TrackSubscriber) -> bool,
    ) -> u64 {
        // Removing a sender closes its queue. Subscription::drop releases the
        // admission slot after the receiver finishes draining pending events.
        let before = self.subscribers.len();
        self.subscribers.retain_mut(send);
        let disconnected = (before - self.subscribers.len()) as u64;
        self.counters.record_disconnects(cumulative, disconnected);
        disconnected
    }
}

#[derive(Default)]
pub(super) struct Registry {
    tracks: HashMap<Key, Track>,
    bytes: usize,
    subscribers: usize,
    /// Round-robin eviction queue. Holds the keys of every track that
    /// currently has at least one object in the global cache, in
    /// insertion order. The global `CACHE_BYTES` eviction loop walks
    /// this queue head-to-tail, popping one object per visit before
    /// re-queueing the track at the tail. The result is fair
    /// pressure on every active track: a hot track can no longer
    /// absorb the entire eviction budget while cold tracks starve.
    /// Stale entries (referencing tracks that have been removed) are
    /// tolerated and skipped lazily on the next eviction pass.
    eviction_order: VecDeque<Key>,
    /// Relay totals survive track eviction so pressure deltas stay monotonic.
    cumulative: CumulativeCounters,
}

impl Registry {
    fn make_room_for_track(&mut self, key: &Key, limits: &RelayLimits) -> Result<(), u64> {
        let namespace_full = self
            .tracks
            .keys()
            .filter(|k| k.namespace == key.namespace)
            .count()
            >= limits.max_tracks_per_namespace;
        if !namespace_full && self.tracks.len() < limits.max_tracks {
            return Ok(());
        }

        // When both limits apply, one eviction in this namespace satisfies both.
        // Prefer empty tracks, then discard as little replay data as possible.
        let unused = self
            .tracks
            .iter()
            .filter(|(k, t)| {
                (!namespace_full || k.namespace == key.namespace)
                    && !t.is_published()
                    && t.subscribers.is_empty()
            })
            .min_by_key(|(_, t)| t.cache.bytes())
            .map(|(k, _)| k.clone())
            .ok_or(request_error::INTERNAL_ERROR)?;
        if let Some(track) = self.tracks.remove(&unused) {
            self.bytes -= track.cache.bytes();
            self.eviction_order.retain(|k| k != &unused);
        }
        Ok(())
    }

    pub(super) fn register_publication(
        &mut self,
        key: &Key,
        generation: uuid::Uuid,
        properties: &[wire::Property],
        largest: Option<wire::Location>,
        limits: &RelayLimits,
    ) -> Result<(), u64> {
        let track = match self.tracks.get_mut(key) {
            Some(track) => track,
            None => {
                self.make_room_for_track(key, limits)?;
                self.tracks.entry(key.clone()).or_default()
            }
        };
        let cleared = track.start_publication(generation, properties, largest)?;
        if cleared > 0 {
            self.bytes -= cleared;
            self.eviction_order.retain(|entry| entry != key);
        }
        Ok(())
    }

    pub(super) fn publication_waiter(
        &self,
        key: &Key,
        generation: uuid::Uuid,
        expected: u64,
    ) -> Option<OwnedNotified> {
        self.tracks
            .get(key)?
            .publication_waiter(generation, expected)
    }

    pub(super) fn owns_publication(&self, key: &Key, generation: uuid::Uuid) -> bool {
        self.tracks
            .get(key)
            .is_some_and(|track| track.owns_publication(generation))
    }

    pub(super) fn unregister_publication(&mut self, key: &Key, generation: uuid::Uuid) {
        if let Some(track) = self.tracks.get_mut(key) {
            track.end_publication(generation, &mut self.cumulative);
        }
    }

    pub(super) fn track_notify(&self, key: &Key) -> Option<Arc<Notify>> {
        self.tracks.get(key).map(|track| Arc::clone(&track.notify))
    }

    pub(super) fn notify_track(&self, key: &Key) {
        if let Some(track) = self.tracks.get(key) {
            track.notify.notify_waiters();
        }
    }

    pub(super) fn subscribe(
        &mut self,
        key: &Key,
        session_id: uuid::Uuid,
        request: u64,
        max_subscribers: usize,
    ) -> Result<(mpsc::Receiver<Event>, TrackMetadata, Arc<TrackCounters>), u64> {
        if self.subscribers >= max_subscribers {
            return Err(request_error::INTERNAL_ERROR);
        }
        let track = self
            .tracks
            .get_mut(key)
            .ok_or(request_error::DOES_NOT_EXIST)?;
        let subscription = track.subscribe(session_id, request)?;
        self.subscribers += 1;
        Ok(subscription)
    }

    pub(super) fn unsubscribe(&mut self, key: &Key, session_id: uuid::Uuid, request: u64) {
        if let Some(track) = self.tracks.get_mut(key) {
            track
                .subscribers
                .retain(|subscriber| !subscriber.matches_request(session_id, request));
        }
        self.subscribers = self.subscribers.saturating_sub(1);
    }

    /// Record a track's presence in the round-robin eviction queue. The
    /// queue is a `VecDeque<Key>` walked in FIFO order; entries are
    /// pushed when a track newly acquires a cached object and popped
    /// when its cache is fully drained. Tracks that are removed from
    /// the registry (e.g. on `MAX_TRACKS` overflow) are spliced out so
    /// the queue cannot hold a stale `Key`.
    fn note_track_has_objects(&mut self, key: &Key) {
        if !self.eviction_order.iter().any(|k| k == key) {
            self.eviction_order.push_back(key.clone());
        }
    }

    #[cfg(test)]
    pub fn test_stream_active(&self, key: &Key, group: u64, subgroup: u64) -> bool {
        self.tracks
            .get(key)
            .unwrap()
            .publication
            .as_ref()
            .is_some_and(|streams| streams.active.contains(&(group, subgroup)))
    }

    #[cfg(test)]
    pub fn test_subscribers(&self) -> usize {
        self.subscribers
    }

    #[cfg(test)]
    pub fn test_publish(&mut self, key: Key, owner: uuid::Uuid) {
        self.register_publication(&key, owner, &[], None, &RelayLimits::default())
            .unwrap();
    }

    #[cfg(test)]
    pub fn test_add_subscriber(
        &mut self,
        key: &Key,
        sender: mpsc::Sender<Event>,
        session: uuid::Uuid,
        request: u64,
    ) {
        let track = self.tracks.get_mut(key).unwrap();
        track
            .subscribers
            .push(TrackSubscriber::new(session, request, sender));
    }

    #[cfg(test)]
    pub fn test_subscriber_count(&self, key: &Key) -> usize {
        self.tracks
            .get(key)
            .map(|t| t.subscribers.len())
            .unwrap_or(0)
    }

    #[cfg(test)]
    pub fn test_remove_track(&mut self, key: &Key) {
        if let Some(track) = self.tracks.remove(key) {
            self.bytes = self.bytes.saturating_sub(track.cache.bytes());
            self.eviction_order.retain(|k| k != key);
        }
    }

    pub(super) fn largest_location(&self, key: &Key) -> Option<wire::Location> {
        self.tracks.get(key)?.largest
    }

    pub(super) fn publisher_priority(&self, key: &Key) -> anyhow::Result<u8> {
        let track = self
            .tracks
            .get(key)
            .ok_or_else(|| anyhow::anyhow!("unpublished priority"))?;
        properties::publisher_priority(&track.properties)
    }

    #[cfg(test)]
    pub(super) fn track_metadata(&self, key: &Key) -> Option<TrackMetadata> {
        self.tracks.get(key).map(Track::metadata)
    }

    pub fn open_stream(
        &mut self,
        key: &Key,
        owner: uuid::Uuid,
        group: u64,
        subgroup: u64,
    ) -> anyhow::Result<()> {
        let track = self
            .tracks
            .get_mut(key)
            .ok_or_else(|| anyhow::anyhow!("unpublished track"))?;
        track
            .streams_mut(owner)
            .ok_or_else(|| anyhow::anyhow!("publisher no longer owns track"))?
            .open((group, subgroup))
    }

    pub fn finish_stream(&mut self, key: &Key, owner: uuid::Uuid, group: u64, subgroup: u64) {
        if let Some(track) = self.tracks.get_mut(key) {
            track.close_stream(
                owner,
                (group, subgroup),
                StreamEnd::Fin,
                &mut self.cumulative,
            );
        }
    }

    pub fn reset_stream(&mut self, key: &Key, owner: uuid::Uuid, group: u64, subgroup: u64) {
        if let Some(track) = self.tracks.get_mut(key) {
            track.close_stream(
                owner,
                (group, subgroup),
                StreamEnd::Reset,
                &mut self.cumulative,
            );
        }
    }

    pub fn ingest(
        &mut self,
        key: &Key,
        owner: uuid::Uuid,
        stored: Arc<Stored>,
    ) -> anyhow::Result<bool> {
        let track = self
            .tracks
            .get_mut(key)
            .ok_or_else(|| anyhow::anyhow!("unpublished track"))?;
        let previous_bytes = track.cache.bytes();
        if !track.ingest(owner, stored, &mut self.cumulative)? {
            return Ok(false);
        }
        self.bytes = self.bytes - previous_bytes + track.cache.bytes();
        if previous_bytes == 0 && !track.cache.is_empty() {
            self.note_track_has_objects(key);
        }
        self.enforce_cache_budget();
        Ok(true)
    }

    fn enforce_cache_budget(&mut self) {
        // Evict one object per track per round, skipping stale keys.
        while self.bytes > CACHE_BYTES {
            let Some(key) = self.eviction_order.pop_front() else {
                break;
            };
            let Some(track) = self.tracks.get_mut(&key) else {
                continue;
            };
            let Some(bytes) = track.cache.evict_oldest() else {
                continue;
            };
            self.bytes -= bytes;
            if !track.cache.is_empty() {
                self.eviction_order.push_back(key);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{property_value, validate_track_properties, Event, Key, Registry};
    use crate::moqt::tests::support::{key, object, stored};
    use moqcast_transport::moqt::{
        self as wire, property, Location, ObjectStatus, Property, PropertyValue,
    };
    use std::{sync::Arc, time::Duration};
    use tokio::sync::mpsc;

    fn registry() -> (Registry, uuid::Uuid, Key) {
        let mut registry = Registry::default();
        let owner = uuid::Uuid::new_v4();
        let key = key();
        registry.test_publish(key.clone(), owner);
        (registry, owner, key)
    }

    #[test]
    fn opaque_cache_is_immutable_and_retains_non_v3_payload_and_properties() {
        let (mut registry, owner, key) = registry();
        let object = stored(9, 2);
        registry.ingest(&key, owner, object.clone()).unwrap();
        let snapshot = registry
            .fetch_snapshot(
                &key,
                Location {
                    group_id: 9,
                    object_id: 2,
                },
                Location {
                    group_id: 9,
                    object_id: 3,
                },
            )
            .unwrap();
        assert_eq!(snapshot.objects[0].object, object.object);
        let mut conflicting = (*object).clone();
        let mut payload = conflicting.object.payload.to_bytes().to_vec();
        payload[0] ^= 1;
        conflicting.object.payload = payload.into();
        assert!(registry.ingest(&key, owner, Arc::new(conflicting)).is_err());
    }

    #[test]
    fn fetch_end_is_inclusive_including_object_zero() {
        let (mut registry, owner, key) = registry();
        for id in 0..4 {
            registry.ingest(&key, owner, stored(8, id)).unwrap();
        }
        registry.ingest(&key, owner, stored(9, 0)).unwrap();
        let snapshot = registry
            .fetch_snapshot(
                &key,
                Location {
                    group_id: 8,
                    object_id: 1,
                },
                Location {
                    group_id: 8,
                    object_id: 3,
                },
            )
            .unwrap();
        assert_eq!(
            snapshot
                .objects
                .iter()
                .map(|o| o.object.object_id)
                .collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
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
        assert_eq!(snapshot.objects.len(), 1);
    }

    #[test]
    fn sparse_cache_never_asserts_holes_do_not_exist() {
        let (mut registry, owner, key) = registry();
        registry.ingest(&key, owner, stored(8, 2)).unwrap();
        let snapshot = registry
            .fetch_snapshot(
                &key,
                Location {
                    group_id: 8,
                    object_id: 0,
                },
                Location {
                    group_id: 8,
                    object_id: u64::MAX,
                },
            )
            .unwrap();
        let records = snapshot.records(false);
        assert!(matches!(
            records[0],
            wire::FetchRecord::EndOfRange {
                kind: wire::RangeKind::Unknown,
                location: Location {
                    group_id: 8,
                    object_id: 1
                }
            }
        ));
        assert!(
            matches!(&records[1],wire::FetchRecord::Object(o) if o.payload==object(8,2).payload)
        );
    }

    #[test]
    fn ascending_and_descending_fetch_keep_properties_and_subgroups() {
        let (mut registry, owner, key) = registry();
        for (group, id) in [(2, 0), (2, 2), (4, 0)] {
            registry.ingest(&key, owner, stored(group, id)).unwrap();
        }
        let snapshot = registry
            .fetch_snapshot(
                &key,
                Location {
                    group_id: 2,
                    object_id: 0,
                },
                Location {
                    group_id: 4,
                    object_id: 0,
                },
            )
            .unwrap();
        for descending in [false, true] {
            let order = if descending {
                wire::GroupOrder::Descending
            } else {
                wire::GroupOrder::Ascending
            };
            let mut writer = wire::FetchWriter::new(0, order, wire::Limits::default());
            let mut bytes = writer.header_bytes().to_vec();
            for record in snapshot.records(descending) {
                writer.write_record(&record, &mut bytes).unwrap();
            }
            let mut reader = wire::FetchReader::new(order, wire::Limits::default());
            let records = reader.push(&bytes).unwrap();
            reader.finish().unwrap();
            let objects = records
                .into_iter()
                .filter_map(|r| {
                    if let wire::FetchRecord::Object(o) = r {
                        Some(o)
                    } else {
                        None
                    }
                })
                .collect::<Vec<_>>();
            let expected = if descending {
                vec![object(4, 0), object(2, 0), object(2, 2)]
            } else {
                vec![object(2, 0), object(2, 2), object(4, 0)]
            };
            assert_eq!(objects, expected);
        }
    }

    #[test]
    fn per_track_cache_is_bounded() {
        let (mut registry, owner, key) = registry();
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
        assert!(snapshot.objects.len() <= 4096);
        assert!(snapshot.objects.first().unwrap().object.object_id > 0);
    }

    #[test]
    fn rejected_terminal_object_leaves_track_open() {
        let (mut registry, owner, key) = registry();
        let initial = stored(8, 0);
        let initial_location = initial.object.location();
        registry.ingest(&key, owner, initial).unwrap();

        let mut terminal = (*stored(8, 1)).clone();
        terminal.object.status = ObjectStatus::EndOfTrack;
        terminal.object.payload.clear();
        terminal.object.properties = vec![Property {
            kind: 0x4000,
            value: PropertyValue::VarInt(0),
        }];
        let error = registry
            .ingest(&key, owner, Arc::new(terminal))
            .unwrap_err();
        assert_eq!(error.to_string(), "mandatory track property in object");

        let metadata = registry.track_metadata(&key).unwrap();
        assert_eq!(metadata.largest, Some(initial_location));
        assert!(registry.tracks.get(&key).unwrap().terminal.is_none());
        assert!(registry.ingest(&key, owner, stored(8, 2)).unwrap());
    }

    #[test]
    fn fetch_terminal_status_becomes_end_indicator_not_empty_payload() {
        let (mut registry, owner, key) = registry();
        registry.ingest(&key, owner, stored(8, 0)).unwrap();
        let mut terminal = (*stored(8, 1)).clone();
        terminal.object.status = ObjectStatus::EndOfGroup;
        terminal.object.payload.clear();
        terminal.object.properties.clear();
        registry.ingest(&key, owner, Arc::new(terminal)).unwrap();
        let snapshot = registry
            .fetch_snapshot(
                &key,
                Location {
                    group_id: 8,
                    object_id: 0,
                },
                Location {
                    group_id: 8,
                    object_id: u64::MAX,
                },
            )
            .unwrap();
        let records = snapshot.records(false);
        assert!(matches!(records[0], wire::FetchRecord::Object(_)));
        assert!(matches!(records[1], wire::FetchRecord::EndOfGroup));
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

    #[test]
    fn inherited_priority_inside_immutable_properties_and_invalid_values() {
        let nested = wire::encode_properties(&[Property {
            kind: property::DEFAULT_PUBLISHER_PRIORITY,
            value: PropertyValue::VarInt(17),
        }])
        .unwrap();
        let properties = vec![Property {
            kind: property::IMMUTABLE_PROPERTIES,
            value: PropertyValue::Bytes(nested),
        }];
        validate_track_properties(&properties).unwrap();
        assert_eq!(
            property_value(&properties, property::DEFAULT_PUBLISHER_PRIORITY),
            Some(17)
        );
        assert!(validate_track_properties(&[Property {
            kind: property::DEFAULT_PUBLISHER_PRIORITY,
            value: PropertyValue::VarInt(256)
        }])
        .is_err());
    }

    #[test]
    fn stale_publication_generation_cannot_ingest_fin_or_reset_new_publication() {
        let (mut registry, old, key) = registry();
        let oldest = super::MAX_CLOSED_STREAMS as u64 + 1;
        for group in (1..=oldest).rev() {
            registry.open_stream(&key, old, group, 7).unwrap();
            registry.finish_stream(&key, old, group, 7);
        }
        // Duplicate FINs must not displace another entry from the window.
        registry.finish_stream(&key, old, 1, 7);
        assert!(registry.open_stream(&key, old, 1, 7).is_err());
        assert!(registry.open_stream(&key, old, oldest - 1, 7).is_err());
        registry.open_stream(&key, old, oldest, 7).unwrap();
        registry.reset_stream(&key, old, oldest, 7);
        registry.open_stream(&key, old, oldest, 7).unwrap();

        registry.unregister_publication(&key, old);
        let new = uuid::Uuid::new_v4();
        registry
            .register_publication(&key, new, &[], None, &crate::RelayLimits::default())
            .unwrap();
        registry.unregister_publication(&key, old);
        assert!(registry.owns_publication(&key, new));
        assert!(registry.publication_waiter(&key, new, 1).is_some());
        registry.open_stream(&key, new, 2, 7).unwrap();
        assert!(registry.ingest(&key, old, stored(1, 0)).is_err());
        registry.finish_stream(&key, old, 2, 7);
        registry.reset_stream(&key, old, 2, 7);
        assert!(registry.test_stream_active(&key, 2, 7));
        registry.reset_stream(&key, new, 2, 7);
        assert!(registry.publication_waiter(&key, new, 1).is_none());
        registry.open_stream(&key, new, 2, 7).unwrap();
        registry.ingest(&key, new, stored(2, 0)).unwrap();
        assert_eq!(
            registry.track_metadata(&key).unwrap().largest,
            Some(Location {
                group_id: 2,
                object_id: 0
            })
        );
    }

    // Removing a closed subscriber must release its subscription while retaining
    // process counters, including after the originating track is evicted.
    #[test]
    fn slow_subscriber_counters_survive_removal_and_track_eviction() {
        let (mut registry, owner, key) = registry();
        let (sender, receiver) = mpsc::channel::<Event>(8);
        drop(receiver);
        registry.test_add_subscriber(&key, sender, uuid::Uuid::new_v4(), 7);
        let mut stored = (*stored(3, 1)).clone();
        stored.object.priority = 200;
        stored.header.as_mut().unwrap().priority = Some(200);
        registry.ingest(&key, owner, Arc::new(stored)).unwrap();

        assert_eq!(registry.test_subscriber_count(&key), 0);
        let sums = registry.capture_stats().into_response(Default::default());
        assert!(sums.subscriber_stats.is_empty());
        let tracks = &sums.track_stats;
        assert_eq!(tracks.len(), 1);
        assert_eq!(tracks[0].slow_subscribers, 1);
        assert_eq!(tracks[0].subscriber_queue_dropped_delta, 1);
        assert_eq!(sums.slow_subscribers, 1);
        assert_eq!(sums.slow_subscriber_disconnects, 1);
        assert_eq!(sums.dropped_subscribers, 1);
        assert_eq!(sums.total_enqueued_fanout_objects, 0);
        assert_eq!(sums.subscriber_queue_dropped_delta, 1);

        registry.test_remove_track(&key);
        let after = registry.capture_stats().into_response(Default::default());
        assert!(after.track_stats.is_empty());
        assert_eq!(after.slow_subscribers, 1);
        assert_eq!(after.slow_subscriber_disconnects, 1);
        assert_eq!(after.dropped_subscribers, 1);
        assert_eq!(after.subscriber_queue_dropped_delta, 1);
    }

    // Signaling queue thresholds use payload bytes; cache accounting also includes
    // properties and overhead. Consuming the queued event must release both counts.
    #[test]
    fn draft23_property_scope_duplicates_and_grease() {
        let property = Property {
            kind: property::DEFAULT_PUBLISHER_PRIORITY,
            value: PropertyValue::VarInt(60),
        };
        assert!(validate_track_properties(&[property.clone(), property.clone()]).is_err());
        let (mut registry, owner, key) = registry();
        let mut invalid = (*stored(4, 0)).clone();
        invalid.object.properties = vec![property];
        assert!(registry.ingest(&key, owner, Arc::new(invalid)).is_err());
        let grease = (0x4000..=0x7fff).find(|v| (*v - 0x9d) % 0x7f == 0).unwrap();
        let unknown = Property {
            kind: grease,
            value: if grease % 2 == 0 {
                PropertyValue::VarInt(0)
            } else {
                PropertyValue::Bytes(vec![])
            },
        };
        assert!(validate_track_properties(&[unknown.clone(), unknown]).is_ok());
    }

    #[test]
    fn subscriber_stats_pending_bytes_use_payload_basis() {
        let (mut registry, owner, key) = registry();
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
        let (mut registry, owner, key) = registry();
        let (sender, mut receiver) = mpsc::channel::<Event>(4);
        registry.test_add_subscriber(&key, sender, uuid::Uuid::new_v4(), 5);

        const LIMIT: usize = 1024 * 1024;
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
        let (mut registry, owner, key) = registry();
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

    #[tokio::test]
    async fn publish_done_observes_last_fin_before_waiter_is_polled() {
        let (mut registry, owner, key) = registry();
        let (sender, mut receiver) = mpsc::channel(2);
        registry.test_add_subscriber(&key, sender, uuid::Uuid::new_v4(), 0);
        registry.open_stream(&key, owner, 1, 7).unwrap();
        let notified = registry
            .publication_waiter(&key, owner, 1)
            .expect("PUBLISH_DONE must wait for the open stream");

        registry.finish_stream(&key, owner, 1, 7);
        tokio::time::timeout(Duration::from_secs(1), notified)
            .await
            .expect("the final FIN must wake a waiter even before its first poll");
        assert!(registry.publication_waiter(&key, owner, 1).is_none());
        // The queue fits exactly one FIN and one Done. A duplicate Done would
        // incorrectly count a slow subscriber even though both events fit.
        registry.unregister_publication(&key, owner);
        registry.unregister_publication(&key, owner);
        assert!(matches!(receiver.try_recv(), Ok(Event::Fin { .. })));
        assert!(matches!(receiver.try_recv(), Ok(Event::Done)));
        assert_eq!(registry.aggregate_sums().slow_subscriber_disconnects, 0);
    }
}
