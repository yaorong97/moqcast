use crate::state::RelayLimits;
use moqcast_transport::moqt as wire;
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    ops::Deref,
    sync::{
        atomic::{AtomicU32, AtomicU64, Ordering},
        Arc,
    },
    time::Instant,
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
pub(super) struct Queued {
    stored: Arc<Stored>,
    // Two parallel depth atomics so the per-subscriber accounting can be
    // reported on the basis the consumer expects:
    // - `queued_bytes` includes payload, properties, and fixed object overhead,
    //   independent of the storage layout. It gates QUEUE_BYTES.
    // - `queued_payload_bytes` uses only `object.payload.len()` and is
    //   what `subscriber_stats.queued_bytes` exposes. The signaling
    //   `relay_pressure_policy` reads this field and compares it
    //   directly against 262_144 (Congested) / 786_432 (Severe), so
    //   any over-counting here would trip pressure prematurely.
    queued_bytes: Arc<AtomicU64>,
    queued_payload_bytes: Arc<AtomicU64>,
    queued_objects: Arc<AtomicU64>,
    bytes: usize,
    payload_bytes: u64,
}
impl Deref for Queued {
    type Target = Stored;
    fn deref(&self) -> &Stored {
        &self.stored
    }
}
impl Drop for Queued {
    fn drop(&mut self) {
        // Mirror the broadcast's `fetch_add` so a locally-dropped Queued
        // (channel closed before the receiver took it) leaves the depth
        // atomics at exactly the value they had before the add.
        self.queued_bytes
            .fetch_sub(self.bytes as u64, Ordering::Relaxed);
        self.queued_payload_bytes
            .fetch_sub(self.payload_bytes, Ordering::Relaxed);
        self.queued_objects.fetch_sub(1, Ordering::Relaxed);
    }
}
pub(super) enum Event {
    Object(Queued),
    Fin { group: u64, subgroup: u64 },
    Reset { group: u64, subgroup: u64 },
    Done,
}
struct TrackSubscriber {
    session: uuid::Uuid,
    request: u64,
    sender: mpsc::Sender<Event>,
    // Per-subscriber queue depth — decremented when the consumer drops the Queued.
    // `queued_bytes` uses the logical object size and gates the
    // QUEUE_BYTES overflow check. `subscriber_stats.queued_bytes` exposes the
    // payload-only basis via `queued_payload_bytes` so the signaling
    // pressure controller compares a sensible number against
    // 262_144 / 786_432 byte thresholds.
    queued_bytes: Arc<AtomicU64>,
    queued_payload_bytes: Arc<AtomicU64>,
    queued_objects: Arc<AtomicU64>,
    // Cumulative counters — read at snapshot time.
    total_queued_objects: AtomicU64,
    dropped_delta: AtomicU64,
    dropped_non_delta: AtomicU64,
    slow_strikes: AtomicU32,
    slow_events: AtomicU64,
    connected_at: Instant,
    /// Shared reference to the parent `Track`'s per-track
    /// `TrackCounters`. The subscriber-side `LiveOutput::send` bumps
    /// `fanout_*` and `fanout_datagram_*` on this `Arc` directly
    /// without ever taking the registry lock — the prior design took
    /// `state.inner.lock()` once *per subscriber per object* just to
    /// attribute the fanout, which serialized every track's ingest
    /// behind the registry mutex. With the `Arc` the count is
    /// amortised to a single `Relaxed` fetch_add.
    ///
    /// `LiveOutput` keeps its own clone of this `Arc`; the
    /// `TrackSubscriber`'s copy is here as a backstop and to make the
    /// `Arc` lifetime unambiguous (the field is intentionally never
    /// read in `TrackSubscriber` itself).
    #[allow(dead_code)]
    track_counters: Arc<TrackCounters>,
    /// Set when the subscriber's per-call broadcast already routed it into
    /// the slow path. Subsequent ingests skip the subscriber entirely
    /// (no depth accounting, no try_send) and the relay-side subscriber
    /// struct is removed from `Track::subscribers` at the end of the
    /// broadcast call. The corresponding `mpsc::Sender` is dropped
    /// with it, so the subscriber's `events.recv()` returns `None` and
    /// its subscribe task breaks — finally reaping the `Subscription`
    /// and decrementing `Registry::subscribers`. Without this, a
    /// slow subscriber would block on `events.recv()` forever, leak the
    /// subscription slot, and tie up a publisher stream's resources.
    closed: bool,
}
/// Per-track counters exposed to the /stats breakdown. Every field
/// is an `AtomicU64` so the publisher-side ingest path (inside the
/// registry lock) and the per-subscriber fanout path (lock-free)
/// can both bump them without contending on a single mutex. The
/// counter set is duplicated on `Registry::cumulative` for the
/// process-wide fields (`queued_fanout_objects`, the slow / drop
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
    pub(super) queued_fanout_objects: AtomicU64,
    pub(super) subscriber_queue_dropped_delta: AtomicU64,
    pub(super) subscriber_queue_dropped_non_delta: AtomicU64,
    /// Cumulative number of times a subscriber on this track went slow —
    /// either because the per-subscriber byte budget overflowed or because
    /// the delivery channel was closed mid-broadcast. Accumulated on the
    /// `Track` itself rather than derived from live subscriber entries, so
    /// the field stays monotonic even when individual subscriptions drop
    /// and their subscribers are reaped.
    pub(super) slow_subscribers: AtomicU64,
    /// Cumulative number of transitions of `subscriber.closed` from
    /// `false` to `true` triggered by a slow event. Distinct from
    /// `slow_subscribers` because a subscriber can only ever close once
    /// per subscription, even if it overflows the byte budget on
    /// multiple ingests in the same call.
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
            queued_fanout_objects: AtomicU64::new(0),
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

struct Track {
    owner: Option<uuid::Uuid>,
    generation: uuid::Uuid,
    properties: Vec<wire::Property>,
    largest: Option<wire::Location>,
    ended: bool,
    terminal: Option<wire::Location>,
    objects: BTreeMap<wire::Location, Arc<Stored>>,
    bytes: usize,
    order: VecDeque<wire::Location>,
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
    /// Shared with every `TrackSubscriber` of this track. The publisher-side
    /// ingest path bumps `ingested_*` while holding the registry
    /// lock, the subscriber-side fanout path bumps `fanout_*` and
    /// the slow / drop fields without taking the lock. Cloning the
    /// `Arc` into each `TrackSubscriber` is what makes the per-subscriber
    /// counters lock-free.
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

    /// Construct an empty track with a fresh per-track `Notify` and
    /// `TrackCounters`. Used by the test-only publisher
    /// helper (`test_publish`) and by `Registry::register_publication` when
    /// it has to allocate a `Track` entry. Avoids `#[derive(Default)]`
    /// because `Notify` is not `Default` in older `tokio` versions
    /// and we need a distinct `Arc<Notify>` per track.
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
    /// fields (`queued_fanout_objects`, `subscriber_queue_dropped_*`,
    /// `slow_subscribers`, `slow_subscriber_disconnects`) and the
    /// signaling `RelayStatsWindow` treats them as monotonic — a
    /// decreasing value would be misread as a counter reset and
    /// collapse the pressure delta to zero.
    ///
    /// The corresponding per-track fields on `TrackCounters` are
    /// *projections* used by the per-track /stats breakdown. They
    /// disappear when a track is evicted (e.g. once the registry
    /// hits `max_tracks` and an unused track is dropped to make room
    /// for a new publication). The top-level fields must NOT depend
    /// on any individual track's lifetime, so they live here and are
    /// bumped in tandem with their per-track counterparts at every
    /// call site in `Registry::ingest`.
    cumulative: CumulativeCounters,
}
impl Registry {
    pub(super) fn register_publication(
        &mut self,
        key: &Key,
        generation: uuid::Uuid,
        properties: &[wire::Property],
        largest: Option<wire::Location>,
        limits: &RelayLimits,
    ) -> Result<(), u64> {
        if let Some(t) = self.tracks.get(key) {
            if t.owner.is_some() {
                return Err(0x19);
            }
        }
        let namespace_tracks = self
            .tracks
            .keys()
            .filter(|k| k.namespace == key.namespace)
            .count();
        if !self.tracks.contains_key(key) && namespace_tracks >= limits.max_tracks_per_namespace {
            return Err(0);
        }
        if !self.tracks.contains_key(key) && self.tracks.len() >= limits.max_tracks {
            let unused = self
                .tracks
                .iter()
                .find(|(_, t)| t.owner.is_none() && t.subscribers.is_empty())
                .map(|(key, _)| key.clone());
            if let Some(unused) = unused {
                if let Some(track) = self.tracks.remove(&unused) {
                    self.bytes -= track.bytes;
                    self.eviction_order.retain(|k| k != &unused);
                }
            } else {
                return Err(0);
            }
        }
        if let Some(previous) = self.tracks.get_mut(key) {
            let bytes = previous.bytes;
            previous.objects.clear();
            previous.order.clear();
            previous.bytes = 0;
            // Old subscription guards still release their own admission slots.
            previous.subscribers.clear();
            self.bytes -= bytes;
            self.eviction_order.retain(|entry| entry != key);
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
                broadcast(track, &mut self.cumulative, || Event::Done);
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
                broadcast(track, &mut self.cumulative, || Event::Done);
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
            return Err(0);
        }
        let track = self.tracks.get_mut(key).ok_or(0x10u64)?;
        if track.owner.is_none() {
            return Err(0x10);
        }
        if track
            .subscribers
            .iter()
            .any(|subscriber| subscriber.session == session_id)
        {
            return Err(0x19);
        }
        let metadata = track.metadata();
        let (sender, receiver) = mpsc::channel(QUEUE_OBJECTS);
        let track_counters = Arc::clone(&track.counters);
        track.subscribers.push(TrackSubscriber {
            session: session_id,
            request,
            sender,
            queued_bytes: Arc::new(AtomicU64::new(0)),
            queued_payload_bytes: Arc::new(AtomicU64::new(0)),
            queued_objects: Arc::new(AtomicU64::new(0)),
            total_queued_objects: AtomicU64::new(0),
            dropped_delta: AtomicU64::new(0),
            dropped_non_delta: AtomicU64::new(0),
            slow_strikes: AtomicU32::new(0),
            slow_events: AtomicU64::new(0),
            connected_at: Instant::now(),
            track_counters,
            closed: false,
        });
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
        self.tracks.get_mut(key).unwrap().properties = properties;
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
        let track_counters = Arc::clone(&track.counters);
        track.subscribers.push(TrackSubscriber {
            session,
            request,
            sender,
            queued_bytes: Arc::new(AtomicU64::new(0)),
            queued_payload_bytes: Arc::new(AtomicU64::new(0)),
            queued_objects: Arc::new(AtomicU64::new(0)),
            total_queued_objects: AtomicU64::new(0),
            dropped_delta: AtomicU64::new(0),
            dropped_non_delta: AtomicU64::new(0),
            slow_strikes: AtomicU32::new(0),
            slow_events: AtomicU64::new(0),
            connected_at: Instant::now(),
            track_counters,
            closed: false,
        });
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
            broadcast(t, &mut self.cumulative, || Event::Fin { group, subgroup });
            let done = t
                .expected
                .is_some_and(|count| t.streams.is_empty() && t.completed_streams >= count);
            if done {
                broadcast(t, &mut self.cumulative, || Event::Done);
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
                broadcast(t, &mut self.cumulative, || Event::Reset { group, subgroup });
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
        let t = self
            .tracks
            .get_mut(key)
            .ok_or_else(|| anyhow::anyhow!("unpublished track"))?;
        if t.owner != Some(owner) {
            anyhow::bail!("publisher no longer owns track")
        }
        let location = stored.object.location();
        if let Some(previous) = t.objects.get(&location) {
            if previous.object != stored.object {
                anyhow::bail!("immutable object was modified")
            }
            return Ok(false);
        }
        if t.terminal.is_some_and(|end| location >= end) {
            anyhow::bail!("object at or after end of track")
        }
        validate_property_scope(&stored.object.properties, true, &mut HashSet::new())?;

        t.largest = Some(t.largest.map(|l| l.max(location)).unwrap_or(location));
        if stored.object.status == wire::ObjectStatus::EndOfTrack {
            t.ended = true;
            t.terminal = Some(location)
        }
        let queue_bytes = stored.queue_bytes();
        let cache_bytes = stored.cache_bytes();
        let is_datagram = stored.datagram.is_some();
        let is_delta = stored.object.priority >= 128;
        // Per-track ingest counters and aggregate top-level counters
        // (`stats.ingested_*`) MUST agree on the byte basis; otherwise the
        // admin sharding overview totals would not match the per-track
        // breakdown. Payload bytes are the only honest choice — the
        // `Stored::cache_bytes()` helper used for cache accounting folds in
        // overhead (properties and retained fragments) that fanout bytes on
        // either side does not include.
        let payload_bytes = stored.object.payload.len() as u64;

        // Bump per-track ingest counters using the same byte basis as the
        // top-level aggregate. `t.counters` is shared with every
        // `TrackSubscriber` so the fanout path can
        // bump `fanout_*` without re-locking the registry — but the
        // ingest-side fields below are still incremented under the
        // registry lock. `fetch_add` with `Relaxed` is the same
        // cost as `+= 1` once the type is `AtomicU64`; using the
        // atomic API keeps the field type uniform and avoids
        // needing a separate plain snapshot for the lock-held path.
        t.counters.ingested_objects.fetch_add(1, Ordering::Relaxed);
        t.counters
            .ingested_bytes
            .fetch_add(payload_bytes, Ordering::Relaxed);
        if is_datagram {
            t.counters
                .ingested_datagram_objects
                .fetch_add(1, Ordering::Relaxed);
            t.counters
                .ingested_datagram_bytes
                .fetch_add(payload_bytes, Ordering::Relaxed);
        }

        // Fan the object out to each subscriber; record per-subscriber queue
        // depth and any drops so the relay pressure controller and admin
        // overview have real numbers to join on.
        //
        // A subscriber that overflows its byte budget or whose delivery
        // channel is closed mid-broadcast is dropped at the end of this
        // iteration — its `mpsc::Sender` is released, the subscriber's
        // `events.recv()` returns `None` on the next poll, the subscribe
        // task exits the `None` arm, and `Subscription::drop` reaps the
        // subscriber (no-op — already gone) and decrements
        // `Registry::subscribers`. Without this, slow subscribers would
        // hold their subscription slot forever, leak the publisher
        // stream's resources, and pin the active-subscribers count above
        // the configured limit.
        //
        // The historical slow / dropped accounting for the dropped
        // subscriber is preserved via the `Registry::cumulative` fields
        // (and the per-track `TrackCounters` projections) — both are
        // bumped in lockstep below and live on the `Registry` /
        // `Track`, not on the subscriber struct, so they survive subscriber
        // removal.
        let mut keep: Vec<TrackSubscriber> = Vec::with_capacity(t.subscribers.len());
        for mut subscriber in t.subscribers.drain(..) {
            if subscriber.closed {
                keep.push(subscriber);
                continue;
            }
            // Apply the same queue policy regardless of payload fragmentation.
            let queued = subscriber
                .queued_bytes
                .fetch_add(queue_bytes as u64, Ordering::Relaxed)
                + queue_bytes as u64;
            if queued > QUEUE_BYTES as u64 {
                subscriber
                    .queued_bytes
                    .fetch_sub(queue_bytes as u64, Ordering::Relaxed);
                if is_delta {
                    subscriber.dropped_delta.fetch_add(1, Ordering::Relaxed);
                    t.counters
                        .subscriber_queue_dropped_delta
                        .fetch_add(1, Ordering::Relaxed);
                    self.cumulative.subscriber_queue_dropped_delta += 1;
                } else {
                    subscriber.dropped_non_delta.fetch_add(1, Ordering::Relaxed);
                    t.counters
                        .subscriber_queue_dropped_non_delta
                        .fetch_add(1, Ordering::Relaxed);
                    self.cumulative.subscriber_queue_dropped_non_delta += 1;
                }
                subscriber.slow_strikes.fetch_add(1, Ordering::Relaxed);
                subscriber.slow_events.fetch_add(1, Ordering::Relaxed);
                t.counters.slow_subscribers.fetch_add(1, Ordering::Relaxed);
                self.cumulative.slow_subscribers += 1;
                t.counters
                    .slow_subscriber_disconnects
                    .fetch_add(1, Ordering::Relaxed);
                self.cumulative.slow_subscriber_disconnects += 1;
                // The relay is forcibly removing the subscriber (it
                // exhausted its per-subscriber byte budget). The web
                // demo's `断开的观看者` column reads
                // `RelayStatsResponse.dropped_subscribers` directly, so
                // this counter has to be bumped here in addition to
                // the slow-event counters above. Bumped at every
                // relay-initiated removal so the field stays in
                // lockstep with the per-subscriber closure rate.
                self.cumulative.dropped_subscribers += 1;
                // Drop the subscriber on this slow event. The mpsc::Sender
                // is released with it — the subscribe side's `events.recv()`
                // returns `None` and its task ends via the `None` arm.
                // Cumulative counters we just bumped are unaffected
                // because they live on the Registry/Track, not on the
                // subscriber struct.
                subscriber.closed = true;
                continue;
            }
            subscriber.queued_objects.fetch_add(1, Ordering::Relaxed);
            // Payload-only basis — this is the depth the signaling
            // pressure controller reads from `subscriber_stats` and
            // compares against 262_144/786_432 byte thresholds. Bumping
            // it from the same single source as `queued_bytes` keeps
            // the two views in lockstep without a second accounting pass.
            subscriber
                .queued_payload_bytes
                .fetch_add(payload_bytes, Ordering::Relaxed);
            subscriber
                .total_queued_objects
                .fetch_add(1, Ordering::Relaxed);
            let queued = Queued {
                stored: stored.clone(),
                queued_bytes: subscriber.queued_bytes.clone(),
                queued_payload_bytes: subscriber.queued_payload_bytes.clone(),
                queued_objects: subscriber.queued_objects.clone(),
                bytes: queue_bytes,
                payload_bytes,
            };
            match subscriber.sender.try_send(Event::Object(queued)) {
                Ok(()) => {
                    t.counters
                        .queued_fanout_objects
                        .fetch_add(1, Ordering::Relaxed);
                    self.cumulative.queued_fanout_objects += 1;
                    keep.push(subscriber);
                }
                Err(_) => {
                    // The unsent `queued` is dropped locally, which
                    // already ran `fetch_sub` on `queued_objects`,
                    // `queued_bytes`, and `queued_payload_bytes` via
                    // `Queued::drop`. Rolling those back again would
                    // drive the atomics below zero. Only
                    // `total_queued_objects` — never touched by
                    // `Queued::drop` — needs an explicit rollback
                    // because the object never reached the consumer.
                    subscriber
                        .total_queued_objects
                        .fetch_sub(1, Ordering::Relaxed);
                    if is_delta {
                        subscriber.dropped_delta.fetch_add(1, Ordering::Relaxed);
                        t.counters
                            .subscriber_queue_dropped_delta
                            .fetch_add(1, Ordering::Relaxed);
                        self.cumulative.subscriber_queue_dropped_delta += 1;
                    } else {
                        subscriber.dropped_non_delta.fetch_add(1, Ordering::Relaxed);
                        t.counters
                            .subscriber_queue_dropped_non_delta
                            .fetch_add(1, Ordering::Relaxed);
                        self.cumulative.subscriber_queue_dropped_non_delta += 1;
                    }
                    subscriber.slow_strikes.fetch_add(1, Ordering::Relaxed);
                    subscriber.slow_events.fetch_add(1, Ordering::Relaxed);
                    t.counters.slow_subscribers.fetch_add(1, Ordering::Relaxed);
                    self.cumulative.slow_subscribers += 1;
                    t.counters
                        .slow_subscriber_disconnects
                        .fetch_add(1, Ordering::Relaxed);
                    self.cumulative.slow_subscriber_disconnects += 1;
                    // Same accounting as the byte-budget branch: the
                    // delivery channel was closed mid-broadcast, the
                    // subscriber can't accept more, and the relay
                    // drops the subscriber — so the demo's
                    // `dropped_subscribers` total must advance.
                    self.cumulative.dropped_subscribers += 1;
                    // Drop the subscriber — same rationale as the budget
                    // branch: the channel is broken and the subscription
                    // must end. The cumulative counters we just bumped
                    // are the only historical record of the slow event.
                    subscriber.closed = true;
                    continue;
                }
            }
        }
        t.subscribers = keep;
        // Oversized objects may be forwarded if within queue policy, but never
        // consume more than the fixed per-track cache allowance.
        if cache_bytes <= TRACK_BYTES {
            let was_empty = t.objects.is_empty();
            t.objects.insert(location, stored);
            t.order.push_back(location);
            t.bytes += cache_bytes;
            self.bytes += cache_bytes;
            while t.bytes > TRACK_BYTES || t.objects.len() > TRACK_OBJECTS {
                let Some(old) = t.order.pop_front() else {
                    break;
                };
                if let Some(object) = t.objects.remove(&old) {
                    let size = object.cache_bytes();
                    t.bytes -= size;
                    self.bytes -= size;
                }
            }
            if !t.objects.is_empty() && was_empty {
                self.note_track_has_objects(key);
            }
        }
        // Round-robin global eviction: pop the head of `eviction_order`,
        // drop one object from that track, and re-queue it at the tail
        // if it still has objects. Every active track gets visited in
        // FIFO order so a hot publisher can't drain the budget while a
        // cold one starves. Stale keys (track removed) are skipped
        // lazily; the loop terminates when the queue is empty.
        while self.bytes > CACHE_BYTES {
            let Some(key) = self.eviction_order.pop_front() else {
                break;
            };
            let Some(t) = self.tracks.get_mut(&key) else {
                continue;
            };
            let Some(location) = t.order.pop_front() else {
                continue;
            };
            if let Some(object) = t.objects.remove(&location) {
                let size = object.cache_bytes();
                t.bytes -= size;
                self.bytes -= size;
            }
            if !t.objects.is_empty() {
                self.eviction_order.push_back(key);
            }
        }
        Ok(true)
    }
}
pub(super) fn property_value(properties: &[wire::Property], kind: u64) -> Option<u64> {
    for property in properties {
        if let wire::PropertyValue::VarInt(value) = property.value {
            if property.kind == kind {
                return Some(value);
            }
        }
        if property.kind == 11 {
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
fn mandatory_property(kind: u64) -> bool {
    (0x4000..=0x7fff).contains(&kind) && !(kind >= 0x9d && (kind - 0x9d).is_multiple_of(0x7f))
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
        if mandatory_property(property.kind) {
            anyhow::bail!(if object {
                "mandatory track property in object"
            } else {
                "mandatory track extension"
            });
        }
        if matches!(property.kind, 2 | 4 | 6 | 11 | 14 | 34 | 48) && !seen.insert(property.kind) {
            anyhow::bail!("duplicate supported property");
        }
        if object && matches!(property.kind, 14 | 34 | 48) {
            anyhow::bail!("track-only property in object");
        }
        if property.kind == 11 {
            let wire::PropertyValue::Bytes(bytes) = &property.value else {
                anyhow::bail!("invalid immutable properties");
            };
            let nested = wire::decode_properties(bytes, wire::Limits::default())?;
            if nested.iter().any(|p| p.kind == 11) {
                anyhow::bail!("nested immutable properties");
            }
            validate_property_scope(&nested, object, seen)?;
        }
        if matches!((&property.value, property.kind), (wire::PropertyValue::VarInt(v), 14) if *v > 255)
            || matches!((&property.value, property.kind), (wire::PropertyValue::VarInt(v), 34) if !matches!(*v, 1 | 2))
            || matches!((&property.value, property.kind), (wire::PropertyValue::VarInt(v), 48) if *v > 1)
        {
            anyhow::bail!("invalid track property value");
        }
    }
    Ok(())
}
pub(super) fn expired(stored: &Stored, properties: &[wire::Property]) -> bool {
    property_value(&stored.object.properties, 4)
        .or_else(|| property_value(properties, 4))
        .is_some_and(|ms| stored.received.elapsed() > std::time::Duration::from_millis(ms))
}

fn broadcast(
    track: &mut Track,
    cumulative: &mut CumulativeCounters,
    mut event: impl FnMut() -> Event,
) {
    track.subscribers.retain(|subscriber| {
        if subscriber.sender.try_send(event()).is_ok() {
            return true;
        }
        track
            .counters
            .slow_subscribers
            .fetch_add(1, Ordering::Relaxed);
        track
            .counters
            .slow_subscriber_disconnects
            .fetch_add(1, Ordering::Relaxed);
        cumulative.slow_subscribers += 1;
        cumulative.slow_subscriber_disconnects += 1;
        cumulative.dropped_subscribers += 1;
        false
    });
}

/// Process-wide cumulative counter snapshot. The relay bumps these
/// in `Registry::ingest` in lockstep with the per-track `TrackCounters`
/// fields so the top-level `RelayStatsResponse` fields never have to
/// re-derive from per-track projections — and never decrease when a
/// track is evicted.
#[derive(Default, Clone, Copy)]
struct CumulativeCounters {
    queued_fanout_objects: u64,
    subscriber_queue_dropped_delta: u64,
    subscriber_queue_dropped_non_delta: u64,
    slow_subscribers: u64,
    slow_subscriber_disconnects: u64,
    dropped_subscribers: u64,
}

#[cfg(test)]
mod tests {
    use super::{property_value, validate_properties, Event, Key, Registry};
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
                kind: 4,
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
            kind: 14,
            value: PropertyValue::VarInt(17),
        }])
        .unwrap();
        let properties = vec![Property {
            kind: 11,
            value: PropertyValue::Bytes(nested),
        }];
        validate_properties(&properties).unwrap();
        assert_eq!(property_value(&properties, 14), Some(17));
        assert!(validate_properties(&[Property {
            kind: 14,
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
        assert!(registry.subscriber_stats().is_empty());
        let tracks = registry.track_stats();
        assert_eq!(tracks.len(), 1);
        assert_eq!(tracks[0].slow_subscribers, 1);
        assert_eq!(tracks[0].subscriber_queue_dropped_delta, 1);
        let sums = registry.test_cumulative();
        assert_eq!(sums.slow_subscribers, 1);
        assert_eq!(sums.slow_subscriber_disconnects, 1);
        assert_eq!(sums.dropped_subscribers, 1);
        assert_eq!(sums.queued_fanout_objects, 0);
        assert_eq!(sums.subscriber_queue_dropped_delta, 1);

        registry.test_remove_track(&key);
        assert!(registry.track_stats().is_empty());
        let after = registry.test_cumulative();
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
            kind: 14,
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
    fn subscriber_stats_queued_bytes_uses_payload_basis_not_cache_budget() {
        let (mut registry, owner, key) = registry();
        let (sender, mut receiver) = mpsc::channel::<Event>(64);
        registry.test_add_subscriber(&key, sender, uuid::Uuid::new_v4(), 5);
        const PAYLOAD_LEN: usize = 1024;
        let mut stored = (*stored(4, 0)).clone();
        stored.object.priority = 200;
        stored.object.payload = vec![0xAB; PAYLOAD_LEN].into();
        stored.object.properties.push(Property {
            kind: 0x3800,
            value: PropertyValue::VarInt(60),
        });
        stored.header.as_mut().unwrap().priority = Some(200);
        registry.ingest(&key, owner, Arc::new(stored)).unwrap();

        let stats = registry.subscriber_stats();
        assert_eq!(stats.len(), 1);
        assert_eq!(stats[0].queued_bytes, PAYLOAD_LEN as u64);
        drop(receiver.try_recv().expect("event enqueued"));
        assert_eq!(registry.subscriber_stats()[0].queued_bytes, 0);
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

        let Event::Object(queued) = receiver.try_recv().expect("large frame enqueued") else {
            panic!("expected object");
        };
        assert_eq!(queued.object.payload.len(), LIMIT - 1024);
        assert_eq!(registry.test_cumulative().slow_subscriber_disconnects, 0);

        let mut next = (*stored(4, 1)).clone();
        next.object.payload = vec![0xCD; 2048].into();
        registry.ingest(&key, owner, Arc::new(next)).unwrap();
        assert_eq!(registry.test_subscriber_count(&key), 0);
        assert_eq!(registry.test_cumulative().slow_subscriber_disconnects, 1);
        drop(queued);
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
        assert_eq!(registry.test_cumulative().dropped_subscribers, 1);
        assert_eq!(registry.test_cumulative().slow_subscriber_disconnects, 1);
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
