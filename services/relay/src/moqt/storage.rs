use crate::state::RelayLimits;
use moqcast_transport::media::object_priority;
use moqcast_transport::moqt::{self as wire, group_order, property, request_error};
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    ops::Deref,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use tokio::sync::{futures::OwnedNotified, mpsc, Notify};

#[cfg(feature = "bench")]
pub mod bench;
mod replay;
mod stats;

pub(super) use replay::{FetchSnapshot, PlannedRecord};

const CACHE_BYTES: usize = 64 * 1024 * 1024;
const TRACK_BYTES: usize = 8 * 1024 * 1024;
const TRACK_OBJECTS: usize = 4096;
const QUEUE_BYTES: usize = 1024 * 1024;
const QUEUE_OBJECTS: usize = 256;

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
    pub received: std::time::Instant,
}
impl Stored {
    fn object_overhead(&self) -> usize {
        self.object
            .properties
            .iter()
            .map(|p| match &p.value {
                wire::PropertyValue::Bytes(v) => v.len() + 32,
                _ => 32,
            })
            .sum::<usize>()
            + 256
    }

    fn queue_bytes(&self) -> usize {
        self.object.payload.len() + self.object_overhead()
    }

    fn cache_bytes(&self) -> usize {
        self.object.payload.estimated_storage_bytes() + self.object_overhead()
    }
}

#[derive(Default)]
struct PendingCounters {
    // The byte limit includes object overhead, while pressure stats use payload bytes.
    bytes: AtomicU64,
    payload_bytes: AtomicU64,
    objects: AtomicU64,
}

pub(super) struct TrackedObject {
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
pub(super) enum Event {
    Object(TrackedObject),
    Fin { group: u64, subgroup: u64 },
    Reset { group: u64, subgroup: u64 },
    Done,
}
struct TrackSubscriber {
    session: uuid::Uuid,
    request: u64,
    sender: mpsc::Sender<Event>,
    pending: Arc<PendingCounters>,
    total_enqueued_objects: u64,
    connected_at: Instant,
}

impl TrackSubscriber {
    fn new(session: uuid::Uuid, request: u64, sender: mpsc::Sender<Event>) -> Self {
        Self {
            session,
            request,
            sender,
            pending: Arc::default(),
            total_enqueued_objects: 0,
            connected_at: Instant::now(),
        }
    }

    fn try_enqueue(&mut self, stored: &Arc<Stored>, queue_bytes: usize) -> bool {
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
}

/// Per-track counters exposed to the /stats breakdown. Every field
/// is an `AtomicU64` so the publisher-side ingest path (inside the
/// registry lock) and the per-subscriber fanout path (lock-free)
/// can both bump them without contending on a single mutex. The
/// counter set is duplicated on `Registry::cumulative` for the
/// process-wide fields (`total_enqueued_fanout_objects`, the slow / drop
/// counts) so those survive when a track is evicted under the
/// `max_tracks` cap.
///
/// All fields are monotonically increasing via `fetch_add`. Reads
/// use `Relaxed` ordering because the projection to
/// `RelayTrackStats` is an instantaneous snapshot, not a synchronising
/// publish — the signaling pressure controller samples the field on
/// its own tick and treats any later decrease as a counter reset.
pub(super) struct TrackCounters {
    pub(super) ingested_objects: AtomicU64,
    pub(super) ingested_bytes: AtomicU64,
    pub(super) fanout_objects: AtomicU64,
    pub(super) fanout_bytes: AtomicU64,
    pub(super) ingested_datagram_objects: AtomicU64,
    pub(super) ingested_datagram_bytes: AtomicU64,
    pub(super) fanout_datagram_objects: AtomicU64,
    pub(super) fanout_datagram_send_failures: AtomicU64,
    pub(super) fanout_stream_objects: AtomicU64,
    pub(super) total_enqueued_fanout_objects: AtomicU64,
    pub(super) subscriber_queue_dropped_delta: AtomicU64,
    pub(super) subscriber_queue_dropped_non_delta: AtomicU64,
    /// Cumulative number of times a subscriber on this track went slow —
    /// either because the per-subscriber byte budget overflowed or because
    /// the delivery channel was closed mid-broadcast. Accumulated on the
    /// `Track` itself rather than derived from live subscriber entries, so
    /// the field stays monotonic even when individual subscriptions drop
    /// and their subscribers are reaped.
    pub(super) slow_subscribers: AtomicU64,
    /// Subscriptions removed after a queue overflow or a failed send.
    pub(super) slow_subscriber_disconnects: AtomicU64,
}

impl Default for TrackCounters {
    fn default() -> Self {
        Self {
            ingested_objects: AtomicU64::new(0),
            ingested_bytes: AtomicU64::new(0),
            fanout_objects: AtomicU64::new(0),
            fanout_bytes: AtomicU64::new(0),
            ingested_datagram_objects: AtomicU64::new(0),
            ingested_datagram_bytes: AtomicU64::new(0),
            fanout_datagram_objects: AtomicU64::new(0),
            fanout_datagram_send_failures: AtomicU64::new(0),
            fanout_stream_objects: AtomicU64::new(0),
            total_enqueued_fanout_objects: AtomicU64::new(0),
            subscriber_queue_dropped_delta: AtomicU64::new(0),
            subscriber_queue_dropped_non_delta: AtomicU64::new(0),
            slow_subscribers: AtomicU64::new(0),
            slow_subscriber_disconnects: AtomicU64::new(0),
        }
    }
}

pub(super) struct TrackMetadata {
    pub generation: uuid::Uuid,
    pub properties: Vec<wire::Property>,
    pub largest: Option<wire::Location>,
}

// Snapshotting the eviction queue copies only metadata. The cache and
// snapshots never need separate indexes or shared ownership of payloads.
#[derive(Clone, Copy)]
struct CacheEntry {
    location: wire::Location,
    payload_bytes: u64,
    expires_at: Option<Instant>,
}

impl CacheEntry {
    fn new(stored: &Stored, properties: &[wire::Property]) -> Self {
        Self {
            location: stored.object.location(),
            payload_bytes: stored.object.payload.len() as u64,
            expires_at: max_cache_duration(stored, properties)
                .and_then(|ttl| stored.received.checked_add(ttl)),
        }
    }
}

struct Track {
    owner: Option<uuid::Uuid>,
    generation: uuid::Uuid,
    properties: Vec<wire::Property>,
    largest: Option<wire::Location>,
    ended: bool,
    terminal: Option<wire::Location>,
    objects: BTreeMap<wire::Location, Arc<Stored>>,
    bytes: usize,
    order: VecDeque<CacheEntry>,
    streams: HashSet<(u64, u64)>,
    closed_streams: HashSet<(u64, u64)>,
    expected: Option<u64>,
    completed_streams: u64,
    subscribers: Vec<TrackSubscriber>,
    /// Per-track change notification. Publisher and subscriber
    /// waiters pick up this `Arc<Notify>` under the registry lock,
    /// drop the lock, and `notified().enable()` on the cloned
    /// handle. The waker (publisher / subscriber / datagram
    /// ingest / `finish_stream` / `IncomingStream::drop`) calls
    /// `track.notify.notify_waiters()` directly so only the
    /// waiters for *this* track are woken. The prior design used
    /// a single global `Notify` and woke every waiter on every
    /// track change, which produced O(publishers × subscribers)
    /// wasted wakeups under load.
    notify: Arc<Notify>,
    /// LiveOutput shares these counters so sends need no registry lock.
    counters: Arc<TrackCounters>,
}

impl Default for Track {
    /// Manual `Default` so each `Track` gets its own
    /// `Arc<Notify>` and `Arc<TrackCounters>` — deriving
    /// `Default` would not know to construct the `Arc<Notify>`.
    fn default() -> Self {
        Self::empty()
    }
}

impl Track {
    fn metadata(&self) -> TrackMetadata {
        TrackMetadata {
            generation: self.generation,
            properties: self.properties.clone(),
            largest: self.largest,
        }
    }

    fn accept_object(&mut self, owner: uuid::Uuid, stored: &Stored) -> anyhow::Result<bool> {
        if self.owner != Some(owner) {
            anyhow::bail!("publisher no longer owns track")
        }
        let location = stored.object.location();
        if let Some(previous) = self.objects.get(&location) {
            if previous.object != stored.object {
                anyhow::bail!("immutable object was modified")
            }
            return Ok(false);
        }
        if self.terminal.is_some_and(|end| location >= end) {
            anyhow::bail!("object at or after end of track")
        }
        validate_property_scope(&stored.object.properties, true, &mut HashSet::new())?;

        self.largest = Some(self.largest.map_or(location, |l| l.max(location)));
        if stored.object.status == wire::ObjectStatus::EndOfTrack {
            self.ended = true;
            self.terminal = Some(location);
        }
        // Ingress stats use payload bytes, excluding queue and cache overhead.
        let payload_bytes = stored.object.payload.len() as u64;
        self.counters
            .ingested_objects
            .fetch_add(1, Ordering::Relaxed);
        self.counters
            .ingested_bytes
            .fetch_add(payload_bytes, Ordering::Relaxed);
        if stored.datagram.is_some() {
            self.counters
                .ingested_datagram_objects
                .fetch_add(1, Ordering::Relaxed);
            self.counters
                .ingested_datagram_bytes
                .fetch_add(payload_bytes, Ordering::Relaxed);
        }
        Ok(true)
    }

    fn fanout(&mut self, stored: &Arc<Stored>, cumulative: &mut CumulativeCounters) {
        if self.subscribers.is_empty() {
            return;
        }
        let queue_bytes = stored.queue_bytes();
        let dropped = self.send_to_subscribers(cumulative, |subscriber| {
            subscriber.try_enqueue(stored, queue_bytes)
        });
        let enqueued = self.subscribers.len() as u64;
        self.counters
            .total_enqueued_fanout_objects
            .fetch_add(enqueued, Ordering::Relaxed);
        cumulative.total_enqueued_fanout_objects += enqueued;
        if dropped == 0 {
            return;
        }
        if stored.object.priority >= object_priority::RELAY_DELTA_MIN {
            self.counters
                .subscriber_queue_dropped_delta
                .fetch_add(dropped, Ordering::Relaxed);
            cumulative.subscriber_queue_dropped_delta += dropped;
        } else {
            self.counters
                .subscriber_queue_dropped_non_delta
                .fetch_add(dropped, Ordering::Relaxed);
            cumulative.subscriber_queue_dropped_non_delta += dropped;
        }
    }

    fn broadcast_control(
        &mut self,
        cumulative: &mut CumulativeCounters,
        event: impl Fn() -> Event,
    ) {
        self.send_to_subscribers(cumulative, |subscriber| {
            subscriber.sender.try_send(event()).is_ok()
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
        if disconnected > 0 {
            self.counters
                .slow_subscribers
                .fetch_add(disconnected, Ordering::Relaxed);
            self.counters
                .slow_subscriber_disconnects
                .fetch_add(disconnected, Ordering::Relaxed);
            cumulative.slow_subscribers += disconnected;
            cumulative.slow_subscriber_disconnects += disconnected;
            cumulative.dropped_subscribers += disconnected;
        }
        disconnected
    }

    fn cache_object(&mut self, stored: Arc<Stored>) {
        let bytes = stored.cache_bytes();
        if bytes > TRACK_BYTES {
            return;
        }
        let entry = CacheEntry::new(&stored, &self.properties);
        self.objects.insert(entry.location, stored);
        self.order.push_back(entry);
        self.bytes += bytes;
        while self.bytes > TRACK_BYTES || self.objects.len() > TRACK_OBJECTS {
            if self.evict_oldest().is_none() {
                break;
            }
        }
    }

    fn evict_oldest(&mut self) -> Option<usize> {
        let location = self.order.pop_front()?.location;
        let bytes = self.objects.remove(&location)?.cache_bytes();
        self.bytes -= bytes;
        Some(bytes)
    }

    fn empty() -> Self {
        Self {
            owner: None,
            generation: uuid::Uuid::nil(),
            properties: Vec::new(),
            largest: None,
            ended: false,
            terminal: None,
            objects: BTreeMap::new(),
            bytes: 0,
            order: VecDeque::new(),
            streams: HashSet::new(),
            closed_streams: HashSet::new(),
            expected: None,
            completed_streams: 0,
            subscribers: Vec::new(),
            notify: Arc::new(Notify::new()),
            counters: Arc::new(TrackCounters::default()),
        }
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
    /// Process-wide cumulative queue / drop / slow counters. These
    /// are the source of truth for the `RelayStatsResponse` top-level
    /// fields (`total_enqueued_fanout_objects`, `subscriber_queue_dropped_*`,
    /// `slow_subscribers`, `slow_subscriber_disconnects`) and the
    /// signaling `RelayStatsWindow` treats them as monotonic — a
    /// decreasing value would be misread as a counter reset and
    /// collapse the pressure delta to zero.
    ///
    /// Fanout updates both the track and relay totals. Only the relay
    /// totals survive track eviction.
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
                    && t.owner.is_none()
                    && t.subscribers.is_empty()
            })
            .min_by_key(|(_, t)| t.bytes)
            .map(|(k, _)| k.clone())
            .ok_or(request_error::INTERNAL_ERROR)?;
        if let Some(track) = self.tracks.remove(&unused) {
            self.bytes -= track.bytes;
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
        if let Some(previous) = self.tracks.get_mut(key) {
            if previous.owner.is_some() {
                return Err(request_error::MOQCAST_DUPLICATE_TRACK_REQUEST);
            }
            let bytes = previous.bytes;
            previous.objects.clear();
            previous.order.clear();
            previous.bytes = 0;
            // Old subscription guards still release their own admission slots.
            previous.subscribers.clear();
            self.bytes -= bytes;
            self.eviction_order.retain(|entry| entry != key);
        } else {
            self.make_room_for_track(key, limits)?;
        }
        let track = self.tracks.entry(key.clone()).or_insert_with(Track::empty);
        track.owner = Some(generation);
        track.generation = generation;
        track.properties = properties.to_vec();
        track.largest = largest;
        track.ended = false;
        track.terminal = None;
        track.streams.clear();
        track.closed_streams.clear();
        track.expected = None;
        track.completed_streams = 0;
        Ok(())
    }

    pub(super) fn finish_publication(&mut self, key: &Key, stream_count: u64) {
        if let Some(track) = self.tracks.get_mut(key) {
            track.expected = Some(stream_count);
            if track.streams.is_empty() && track.completed_streams >= stream_count {
                track.broadcast_control(&mut self.cumulative, || Event::Done);
            }
        }
    }

    pub(super) fn publication_waiter(
        &self,
        key: &Key,
        generation: uuid::Uuid,
    ) -> Option<OwnedNotified> {
        let track = self.tracks.get(key)?;
        if track.owner != Some(generation)
            || track
                .expected
                .is_some_and(|count| track.streams.is_empty() && track.completed_streams >= count)
        {
            return None;
        }
        // Stream completion takes the same registry lock. Capture notify_waiters
        // before releasing it so a FIN before the first poll is still observed.
        Some(Arc::clone(&track.notify).notified_owned())
    }

    pub(super) fn owns_publication(&self, key: &Key, generation: uuid::Uuid) -> bool {
        self.tracks
            .get(key)
            .is_some_and(|track| track.owner == Some(generation))
    }

    pub(super) fn unregister_publication(&mut self, key: &Key, generation: uuid::Uuid) {
        if let Some(track) = self.tracks.get_mut(key) {
            if track.owner == Some(generation) {
                track.owner = None;
                track.broadcast_control(&mut self.cumulative, || Event::Done);
            }
            track.notify.notify_waiters();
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
        if track.owner.is_none() {
            return Err(request_error::DOES_NOT_EXIST);
        }
        if track
            .subscribers
            .iter()
            .any(|subscriber| subscriber.session == session_id)
        {
            return Err(request_error::MOQCAST_DUPLICATE_TRACK_REQUEST);
        }
        let metadata = track.metadata();
        let (sender, receiver) = mpsc::channel(QUEUE_OBJECTS);
        track
            .subscribers
            .push(TrackSubscriber::new(session_id, request, sender));
        self.subscribers += 1;
        let counters = Arc::clone(&track.counters);
        Ok((receiver, metadata, counters))
    }

    pub(super) fn unsubscribe(&mut self, key: &Key, session_id: uuid::Uuid, request: u64) {
        if let Some(track) = self.tracks.get_mut(key) {
            track.subscribers.retain(|subscriber| {
                !(subscriber.session == session_id && subscriber.request == request)
            });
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
            .streams
            .contains(&(group, subgroup))
    }

    #[cfg(test)]
    pub fn test_properties(&mut self, key: &Key, properties: Vec<wire::Property>) {
        let track = self.tracks.get_mut(key).unwrap();
        track.properties = properties;
        for entry in &mut track.order {
            *entry = CacheEntry::new(&track.objects[&entry.location], &track.properties);
        }
    }

    #[cfg(test)]
    pub fn test_subscribers(&self) -> usize {
        self.subscribers
    }

    #[cfg(test)]
    pub fn test_publish(&mut self, key: Key, owner: uuid::Uuid) {
        let track = self.tracks.entry(key).or_insert_with(Track::empty);
        track.owner = Some(owner);
        track.generation = owner;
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
            self.bytes = self.bytes.saturating_sub(track.bytes);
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
        match property_value(&track.properties, property::DEFAULT_PUBLISHER_PRIORITY) {
            Some(value) => {
                u8::try_from(value).map_err(|_| anyhow::anyhow!("invalid publisher priority"))
            }
            None => Ok(wire::priority::DEFAULT_PUBLISHER),
        }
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
        if track.owner != Some(owner) {
            anyhow::bail!("publisher no longer owns track")
        }
        if track.streams.contains(&(group, subgroup))
            || track.closed_streams.contains(&(group, subgroup))
        {
            anyhow::bail!("duplicate subgroup stream")
        }
        if track.streams.len() >= 128 {
            anyhow::bail!("subgroup lifecycle limit")
        }
        track.streams.insert((group, subgroup));
        Ok(())
    }

    pub fn finish_stream(&mut self, key: &Key, owner: uuid::Uuid, group: u64, subgroup: u64) {
        if let Some(t) = self.tracks.get_mut(key) {
            if t.owner != Some(owner) {
                return;
            }
            if t.streams.remove(&(group, subgroup)) {
                t.completed_streams += 1;
            }
            t.closed_streams.insert((group, subgroup));
            if t.closed_streams.len() > 4096 {
                let keep = t.closed_streams.iter().copied().max();
                t.closed_streams.clear();
                t.closed_streams.extend(keep);
            }
            t.broadcast_control(&mut self.cumulative, || Event::Fin { group, subgroup });
            let done = t
                .expected
                .is_some_and(|count| t.streams.is_empty() && t.completed_streams >= count);
            if done {
                t.broadcast_control(&mut self.cumulative, || Event::Done);
            }
            // Wake any publisher waiting on this track's
            // completion. Cheap when no one is waiting
            // (notify_waiters is a no-op in that case) and
            // avoids the global-NOTIFY thundering herd.
            t.notify.notify_waiters();
        }
    }

    pub fn reset_stream(&mut self, key: &Key, owner: uuid::Uuid, group: u64, subgroup: u64) {
        if let Some(t) = self.tracks.get_mut(key) {
            if t.owner == Some(owner) && t.streams.remove(&(group, subgroup)) {
                t.completed_streams += 1;
                t.broadcast_control(&mut self.cumulative, || Event::Reset { group, subgroup });
                t.notify.notify_waiters();
            }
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
        if !track.accept_object(owner, &stored)? {
            return Ok(false);
        }
        track.fanout(&stored, &mut self.cumulative);

        let previous_bytes = track.bytes;
        track.cache_object(stored);
        self.bytes = self.bytes - previous_bytes + track.bytes;
        if previous_bytes == 0 && track.bytes > 0 {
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
            let Some(bytes) = track.evict_oldest() else {
                continue;
            };
            self.bytes -= bytes;
            if !track.objects.is_empty() {
                self.eviction_order.push_back(key);
            }
        }
    }
}

pub(super) fn property_value(properties: &[wire::Property], kind: u64) -> Option<u64> {
    for property in properties {
        if let wire::PropertyValue::VarInt(value) = property.value {
            if property.kind == kind {
                return Some(value);
            }
        }
        if property.kind == property::IMMUTABLE_PROPERTIES {
            if let wire::PropertyValue::Bytes(bytes) = &property.value {
                if let Ok(nested) = wire::decode_properties(bytes, wire::Limits::default()) {
                    if let Some(value) = nested.iter().find_map(|p| {
                        if p.kind == kind {
                            if let wire::PropertyValue::VarInt(v) = p.value {
                                Some(v)
                            } else {
                                None
                            }
                        } else {
                            None
                        }
                    }) {
                        return Some(value);
                    }
                }
            }
        }
    }
    None
}

pub(super) fn validate_properties(properties: &[wire::Property]) -> anyhow::Result<()> {
    validate_property_scope(properties, false, &mut HashSet::new())
}

fn validate_property_scope(
    properties: &[wire::Property],
    object: bool,
    seen: &mut HashSet<u64>,
) -> anyhow::Result<()> {
    for property in properties {
        if property::is_mandatory(property.kind) {
            anyhow::bail!(if object {
                "mandatory track property in object"
            } else {
                "mandatory track extension"
            });
        }
        if matches!(
            property.kind,
            property::OBJECT_DELIVERY_TIMEOUT
                | property::MAX_CACHE_DURATION
                | property::SUBGROUP_DELIVERY_TIMEOUT
                | property::IMMUTABLE_PROPERTIES
                | property::DEFAULT_PUBLISHER_PRIORITY
                | property::DEFAULT_PUBLISHER_GROUP_ORDER
                | property::DYNAMIC_GROUPS
        ) && !seen.insert(property.kind)
        {
            anyhow::bail!("duplicate supported property");
        }
        if object
            && matches!(
                property.kind,
                property::DEFAULT_PUBLISHER_PRIORITY
                    | property::DEFAULT_PUBLISHER_GROUP_ORDER
                    | property::DYNAMIC_GROUPS
            )
        {
            anyhow::bail!("track-only property in object");
        }
        if property.kind == property::IMMUTABLE_PROPERTIES {
            let wire::PropertyValue::Bytes(bytes) = &property.value else {
                anyhow::bail!("invalid immutable properties");
            };
            let nested = wire::decode_properties(bytes, wire::Limits::default())?;
            if nested
                .iter()
                .any(|p| p.kind == property::IMMUTABLE_PROPERTIES)
            {
                anyhow::bail!("nested immutable properties");
            }
            validate_property_scope(&nested, object, seen)?;
        }
        if matches!((&property.value, property.kind), (wire::PropertyValue::VarInt(v), property::DEFAULT_PUBLISHER_PRIORITY) if *v > u64::from(u8::MAX))
            || matches!((&property.value, property.kind), (wire::PropertyValue::VarInt(v), property::DEFAULT_PUBLISHER_GROUP_ORDER) if *v != u64::from(group_order::ASCENDING) && *v != u64::from(group_order::DESCENDING))
            || matches!((&property.value, property.kind), (wire::PropertyValue::VarInt(v), property::DYNAMIC_GROUPS) if *v > 1)
        {
            anyhow::bail!("invalid track property value");
        }
    }
    Ok(())
}

pub(super) fn max_cache_duration(
    stored: &Stored,
    properties: &[wire::Property],
) -> Option<Duration> {
    property_value(&stored.object.properties, property::MAX_CACHE_DURATION)
        .or_else(|| property_value(properties, property::MAX_CACHE_DURATION))
        .map(Duration::from_millis)
}

pub(super) fn expired(stored: &Stored, properties: &[wire::Property]) -> bool {
    max_cache_duration(stored, properties).is_some_and(|ttl| stored.received.elapsed() > ttl)
}

/// Process-wide totals for media delivery and forced disconnects.
#[derive(Default, Clone, Copy)]
struct CumulativeCounters {
    total_enqueued_fanout_objects: u64,
    subscriber_queue_dropped_delta: u64,
    subscriber_queue_dropped_non_delta: u64,
    slow_subscribers: u64,
    slow_subscriber_disconnects: u64,
    dropped_subscribers: u64,
}

#[cfg(test)]
mod tests {
    use super::{property, property_value, validate_properties, Event, Key, Registry};
    use crate::moqt::tests::support::{key, object, stored};
    use moqcast_transport::moqt::{self as wire, Location, ObjectStatus, Property, PropertyValue};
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
        assert!(!registry.tracks.get(&key).unwrap().ended);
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
        let (mut registry, owner, key) = registry();
        let mut object = (*stored(8, 0)).clone();
        object.received = std::time::Instant::now() - Duration::from_secs(1);
        registry.ingest(&key, owner, Arc::new(object)).unwrap();
        registry.test_properties(
            &key,
            vec![Property {
                kind: property::MAX_CACHE_DURATION,
                value: PropertyValue::VarInt(10),
            }],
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
        validate_properties(&properties).unwrap();
        assert_eq!(
            property_value(&properties, property::DEFAULT_PUBLISHER_PRIORITY),
            Some(17)
        );
        assert!(validate_properties(&[Property {
            kind: property::DEFAULT_PUBLISHER_PRIORITY,
            value: PropertyValue::VarInt(256)
        }])
        .is_err());
    }

    #[test]
    fn stale_publication_generation_cannot_ingest_fin_or_reset_new_publication() {
        let (mut registry, old, key) = registry();
        registry.open_stream(&key, old, 1, 7).unwrap();
        let new = uuid::Uuid::new_v4();
        registry.test_publish(key.clone(), new);
        registry.open_stream(&key, new, 2, 7).unwrap();
        assert!(registry.ingest(&key, old, stored(1, 0)).is_err());
        registry.finish_stream(&key, old, 2, 7);
        registry.reset_stream(&key, old, 2, 7);
        assert!(registry.test_stream_active(&key, 2, 7));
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
        assert!(validate_properties(&[property.clone(), property.clone()]).is_err());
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
        assert!(validate_properties(&[unknown.clone(), unknown]).is_ok());
    }

    #[test]
    fn subscriber_stats_pending_bytes_use_payload_basis() {
        let (mut registry, owner, key) = registry();
        let (sender, mut receiver) = mpsc::channel::<Event>(64);
        registry.test_add_subscriber(&key, sender, uuid::Uuid::new_v4(), 5);
        const PAYLOAD_LEN: usize = 1024;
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
        drop(receiver.try_recv().expect("event enqueued"));
        let drained = registry.capture_stats().into_response(Default::default());
        assert_eq!(drained.subscriber_stats[0].pending_payload_bytes, 0);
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
        registry.open_stream(&key, owner, 1, 7).unwrap();
        registry.finish_publication(&key, 1);
        let notified = registry
            .publication_waiter(&key, owner)
            .expect("PUBLISH_DONE must wait for the open stream");

        registry.finish_stream(&key, owner, 1, 7);
        tokio::time::timeout(Duration::from_secs(1), notified)
            .await
            .expect("the final FIN must wake a waiter even before its first poll");
        assert!(registry.publication_waiter(&key, owner).is_none());
    }
}
