use super::{Session, StateUnavailable};
use moqcast_core::protocol::{RelayReplayGroupStats, RelaySubscriberStats, RelayTrackStats};
use moqcast_transport::moqt::{self as wire, protocol as p};
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    ops::Deref,
    sync::{
        atomic::{AtomicU32, AtomicU64, Ordering},
        Arc,
    },
    time::Instant,
};
use tokio::sync::{mpsc, Notify};

#[cfg(feature = "bench")]
pub mod bench;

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
#[derive(Clone)]
pub(super) struct Stored {
    pub object: wire::Object,
    pub header: Option<wire::SubgroupHeader>,
    pub datagram: Option<wire::Datagram>,
    pub first: bool,
    pub received: std::time::Instant,
}
impl Stored {
    fn bytes(&self) -> usize {
        (self.object.payload.len()
            + self
                .object
                .properties
                .iter()
                .map(|p| match &p.value {
                    wire::PropertyValue::Bytes(v) => v.len() + 32,
                    _ => 32,
                })
                .sum::<usize>()
            + 256)
            * if self.datagram.is_some() { 2 } else { 1 }
    }
}
pub(super) struct Queued {
    stored: Arc<Stored>,
    // Two parallel depth atomics so the per-listener accounting can be
    // reported on the basis the consumer expects:
    // - `queued_bytes` uses `Stored::bytes()` (cache budget basis) and
    //   gates the relay's QUEUE_BYTES overflow check. Folds in
    //   properties, the 256-byte fixed overhead, and the datagram
    //   2× multiplier — never compared against the signaling pressure
    //   controller's payload thresholds.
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
struct Listener {
    session: uuid::Uuid,
    request: u64,
    sender: mpsc::Sender<Event>,
    // Per-subscriber queue depth — decremented when the consumer drops the Queued.
    // `queued_bytes` uses the cache-budget basis (Stored::bytes(), which
    // folds in properties, the 256-byte overhead, and the datagram 2×
    // multiplier) and gates the QUEUE_BYTES overflow check. It is
    // **internal-only** — `subscriber_stats.queued_bytes` exposes the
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
    /// `Listener`'s copy is here as a backstop and to make the
    /// `Arc` lifetime unambiguous (the field is intentionally never
    /// read in `Listener` itself).
    #[allow(dead_code)]
    track_counters: Arc<TrackCounters>,
    /// Set when the listener's per-call broadcast already routed it into
    /// the slow path. Subsequent ingests skip the listener entirely
    /// (no depth accounting, no try_send) and the relay-side listener
    /// struct is removed from `Track::listeners` at the end of the
    /// broadcast call. The corresponding `mpsc::Sender` is dropped
    /// with it, so the subscriber's `events.recv()` returns `None` and
    /// its subscribe task breaks — finally reaping the `Subscription`
    /// and decrementing `Registry::subscribers`. Without this, a
    /// slow listener would block on `events.recv()` forever, leak the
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
    /// either because the per-listener byte budget overflowed or because
    /// the delivery channel was closed mid-broadcast. Accumulated on the
    /// `Track` itself rather than derived from the live `listener`s so
    /// the field stays monotonic even when individual subscriptions drop
    /// and their listeners are reaped.
    pub(super) slow_subscribers: AtomicU64,
    /// Cumulative number of transitions of `listener.closed` from
    /// `false` to `true` triggered by a slow event. Distinct from
    /// `slow_subscribers` because a listener can only ever close once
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

impl TrackCounters {
    /// Snapshot every counter into the wire-shaped struct. Reads use
    /// `Relaxed` because the values are monotonic and the consumer
    /// (`RelayTrackStats` projection in `Registry::track_stats`)
    /// treats them as a point-in-time observation, not a
    /// synchronising publish.
    pub(super) fn snapshot(&self) -> RelayTrackCountersSnapshot {
        RelayTrackCountersSnapshot {
            ingested_objects: self.ingested_objects.load(Ordering::Relaxed),
            ingested_bytes: self.ingested_bytes.load(Ordering::Relaxed),
            fanout_objects: self.fanout_objects.load(Ordering::Relaxed),
            fanout_bytes: self.fanout_bytes.load(Ordering::Relaxed),
            ingested_datagram_objects: self.ingested_datagram_objects.load(Ordering::Relaxed),
            ingested_datagram_bytes: self.ingested_datagram_bytes.load(Ordering::Relaxed),
            fanout_datagram_objects: self.fanout_datagram_objects.load(Ordering::Relaxed),
            fanout_datagram_send_failures: self
                .fanout_datagram_send_failures
                .load(Ordering::Relaxed),
            fanout_stream_objects: self.fanout_stream_objects.load(Ordering::Relaxed),
            queued_fanout_objects: self.queued_fanout_objects.load(Ordering::Relaxed),
            subscriber_queue_dropped_delta: self
                .subscriber_queue_dropped_delta
                .load(Ordering::Relaxed),
            subscriber_queue_dropped_non_delta: self
                .subscriber_queue_dropped_non_delta
                .load(Ordering::Relaxed),
            slow_subscribers: self.slow_subscribers.load(Ordering::Relaxed),
        }
    }
}

/// Plain (non-atomic) snapshot of `TrackCounters`. Mirrors the wire
/// fields used by `Registry::track_stats`. Cheap to clone and free of
/// atomics, so a caller holding a snapshot doesn't keep the backing
/// `Arc<TrackCounters>` alive.
#[derive(Default, Clone, Copy)]
pub(super) struct RelayTrackCountersSnapshot {
    pub(super) ingested_objects: u64,
    pub(super) ingested_bytes: u64,
    pub(super) fanout_objects: u64,
    pub(super) fanout_bytes: u64,
    pub(super) ingested_datagram_objects: u64,
    pub(super) ingested_datagram_bytes: u64,
    pub(super) fanout_datagram_objects: u64,
    pub(super) fanout_datagram_send_failures: u64,
    pub(super) fanout_stream_objects: u64,
    pub(super) queued_fanout_objects: u64,
    pub(super) subscriber_queue_dropped_delta: u64,
    pub(super) subscriber_queue_dropped_non_delta: u64,
    pub(super) slow_subscribers: u64,
}
pub(super) struct Track {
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
    listeners: Vec<Listener>,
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
    pub(super) notify: Arc<Notify>,
    /// Shared with every `Listener` of this track. The publisher-side
    /// ingest path bumps `ingested_*` while holding the registry
    /// lock, the subscriber-side fanout path bumps `fanout_*` and
    /// the slow / drop fields without taking the lock. Cloning the
    /// `Arc` into each `Listener` is what makes the per-subscriber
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
    /// Construct an empty track with a fresh per-track `Notify` and
    /// `TrackCounters`. Used by the test-only publisher
    /// helper (`test_publish`) and by `Publication::register` when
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
            listeners: Vec::new(),
            notify: Arc::new(Notify::new()),
            counters: Arc::new(TrackCounters::default()),
        }
    }
}
#[derive(Default)]
pub(super) struct Registry {
    pub(super) tracks: HashMap<Key, Track>,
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
    fn subscribe(
        &mut self,
        key: &Key,
        session_id: uuid::Uuid,
        request: u64,
        max_subscribers: usize,
    ) -> Result<(mpsc::Receiver<Event>, TrackSnapshot, Arc<TrackCounters>), u64> {
        if self.subscribers >= max_subscribers {
            return Err(0);
        }
        let track = self.tracks.get_mut(key).ok_or(0x10u64)?;
        if track.owner.is_none() {
            return Err(0x10);
        }
        if track.listeners.iter().any(|l| l.session == session_id) {
            return Err(0x19);
        }
        let snapshot = TrackSnapshot {
            generation: track.generation,
            properties: track.properties.clone(),
            largest: track.largest,
            end: track.largest.unwrap_or_default(),
            ended: track.ended,
            objects: Vec::new(),
            start: wire::Location::default(),
        };
        let (sender, receiver) = mpsc::channel(QUEUE_OBJECTS);
        let track_counters = Arc::clone(&track.counters);
        track.listeners.push(Listener {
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
        Ok((receiver, snapshot, counters))
    }

    fn unsubscribe(&mut self, key: &Key, session_id: uuid::Uuid, request: u64) {
        if let Some(track) = self.tracks.get_mut(key) {
            track
                .listeners
                .retain(|l| !(l.session == session_id && l.request == request));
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

    pub fn active_publishers(&self) -> u64 {
        self.tracks.values().filter(|t| t.owner.is_some()).count() as u64
    }
    pub fn active_subscribers(&self) -> u64 {
        self.subscribers as u64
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
    pub fn test_add_listener(
        &mut self,
        key: &Key,
        sender: mpsc::Sender<Event>,
        session: uuid::Uuid,
        request: u64,
    ) {
        let track = self.tracks.get_mut(key).unwrap();
        let track_counters = Arc::clone(&track.counters);
        track.listeners.push(Listener {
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
    pub fn test_listener_count(&self, key: &Key) -> usize {
        self.tracks.get(key).map(|t| t.listeners.len()).unwrap_or(0)
    }
    #[cfg(test)]
    pub fn test_remove_track(&mut self, key: &Key) {
        if let Some(track) = self.tracks.remove(key) {
            self.bytes = self.bytes.saturating_sub(track.bytes);
            self.eviction_order.retain(|k| k != key);
        }
    }
    /// Process-wide cumulative queue / drop / slow counters. Test-only
    /// because the production path goes through `aggregate_sums`, which
    /// returns the same fields in the wire-facing `AggregateSums` shape.
    #[cfg(test)]
    pub fn test_cumulative(&self) -> AggregateSums {
        self.aggregate_sums()
    }
    pub fn snapshot(&self, key: &Key) -> Option<TrackSnapshot> {
        self.tracks.get(key).map(|t| TrackSnapshot {
            generation: t.generation,
            properties: t.properties.clone(),
            largest: t.largest,
            end: t.largest.unwrap_or_default(),
            ended: t.ended,
            objects: Vec::new(),
            start: wire::Location::default(),
        })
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
        t.largest = Some(t.largest.map(|l| l.max(location)).unwrap_or(location));
        if stored.object.status == wire::ObjectStatus::EndOfTrack {
            t.ended = true;
            t.terminal = Some(location)
        }
        let size = stored.bytes();
        let is_datagram = stored.datagram.is_some();
        let is_delta = stored.object.priority >= 128;
        // Per-track ingest counters and aggregate top-level counters
        // (`stats.ingested_*`) MUST agree on the byte basis; otherwise the
        // admin sharding overview totals would not match the per-track
        // breakdown. Payload bytes are the only honest choice — the
        // `Stored::bytes()` helper used for cache accounting folds in
        // overhead (properties, datagram doubling) that fanout bytes on
        // either side does not include.
        let payload_bytes = stored.object.payload.len() as u64;

        if stored
            .object
            .properties
            .iter()
            .any(|p| (0x4000..=0x7fff).contains(&p.kind))
        {
            anyhow::bail!("mandatory track property in object")
        }

        // Bump per-track ingest counters using the same byte basis as the
        // top-level aggregate. `t.counters` is shared with every
        // subscriber's `Listener` so the per-subscriber fanout path can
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

        // Fan the object out to each listener; record per-subscriber queue
        // depth and any drops so the relay pressure controller and admin
        // overview have real numbers to join on.
        //
        // A listener that overflows its byte budget or whose delivery
        // channel is closed mid-broadcast is dropped at the end of this
        // iteration — its `mpsc::Sender` is released, the subscriber's
        // `events.recv()` returns `None` on the next poll, the subscribe
        // task exits the `None` arm, and `Subscription::drop` reaps the
        // listener (no-op — already gone) and decrements
        // `Registry::subscribers`. Without this, slow subscribers would
        // hold their subscription slot forever, leak the publisher
        // stream's resources, and pin the active-subscribers count above
        // the configured limit.
        //
        // The historical slow / dropped accounting for the dropped
        // listener is preserved via the `Registry::cumulative` fields
        // (and the per-track `TrackCounters` projections) — both are
        // bumped in lockstep below and live on the `Registry` /
        // `Track`, not on the listener struct, so they survive listener
        // removal.
        let mut keep: Vec<Listener> = Vec::with_capacity(t.listeners.len());
        for mut listener in t.listeners.drain(..) {
            if listener.closed {
                keep.push(listener);
                continue;
            }
            // Cache-budget basis is the gate for overflow: includes
            // properties, the 256-byte fixed overhead, and the datagram
            // 2× multiplier. We compare against `QUEUE_BYTES` so the
            // budget is consistent with the cache accounting the
            // listener's queued_bytes is also tracking.
            let queued = listener
                .queued_bytes
                .fetch_add(size as u64, Ordering::Relaxed)
                + size as u64;
            if queued > QUEUE_BYTES as u64 {
                listener
                    .queued_bytes
                    .fetch_sub(size as u64, Ordering::Relaxed);
                if is_delta {
                    listener.dropped_delta.fetch_add(1, Ordering::Relaxed);
                    t.counters
                        .subscriber_queue_dropped_delta
                        .fetch_add(1, Ordering::Relaxed);
                    self.cumulative.subscriber_queue_dropped_delta += 1;
                } else {
                    listener.dropped_non_delta.fetch_add(1, Ordering::Relaxed);
                    t.counters
                        .subscriber_queue_dropped_non_delta
                        .fetch_add(1, Ordering::Relaxed);
                    self.cumulative.subscriber_queue_dropped_non_delta += 1;
                }
                listener.slow_strikes.fetch_add(1, Ordering::Relaxed);
                listener.slow_events.fetch_add(1, Ordering::Relaxed);
                t.counters.slow_subscribers.fetch_add(1, Ordering::Relaxed);
                self.cumulative.slow_subscribers += 1;
                t.counters
                    .slow_subscriber_disconnects
                    .fetch_add(1, Ordering::Relaxed);
                self.cumulative.slow_subscriber_disconnects += 1;
                // The relay is forcibly removing the listener (it
                // exhausted its per-listener byte budget). The web
                // demo's `断开的观看者` column reads
                // `RelayStatsResponse.dropped_subscribers` directly, so
                // this counter has to be bumped here in addition to
                // the slow-event counters above. Bumped at every
                // relay-initiated removal so the field stays in
                // lockstep with the per-listener closure rate.
                self.cumulative.dropped_subscribers += 1;
                // Drop the listener on this slow event. The mpsc::Sender
                // is released with it — the subscribe side's `events.recv()`
                // returns `None` and its task ends via the `None` arm.
                // Cumulative counters we just bumped are unaffected
                // because they live on the Registry/Track, not on the
                // listener struct.
                listener.closed = true;
                continue;
            }
            listener.queued_objects.fetch_add(1, Ordering::Relaxed);
            // Payload-only basis — this is the depth the signaling
            // pressure controller reads from `subscriber_stats` and
            // compares against 262_144/786_432 byte thresholds. Bumping
            // it from the same single source as `queued_bytes` keeps
            // the two views in lockstep without a second accounting pass.
            listener
                .queued_payload_bytes
                .fetch_add(payload_bytes, Ordering::Relaxed);
            listener
                .total_queued_objects
                .fetch_add(1, Ordering::Relaxed);
            let queued = Queued {
                stored: stored.clone(),
                queued_bytes: listener.queued_bytes.clone(),
                queued_payload_bytes: listener.queued_payload_bytes.clone(),
                queued_objects: listener.queued_objects.clone(),
                bytes: size,
                payload_bytes,
            };
            match listener.sender.try_send(Event::Object(queued)) {
                Ok(()) => {
                    t.counters
                        .queued_fanout_objects
                        .fetch_add(1, Ordering::Relaxed);
                    self.cumulative.queued_fanout_objects += 1;
                    keep.push(listener);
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
                    listener
                        .total_queued_objects
                        .fetch_sub(1, Ordering::Relaxed);
                    if is_delta {
                        listener.dropped_delta.fetch_add(1, Ordering::Relaxed);
                        t.counters
                            .subscriber_queue_dropped_delta
                            .fetch_add(1, Ordering::Relaxed);
                        self.cumulative.subscriber_queue_dropped_delta += 1;
                    } else {
                        listener.dropped_non_delta.fetch_add(1, Ordering::Relaxed);
                        t.counters
                            .subscriber_queue_dropped_non_delta
                            .fetch_add(1, Ordering::Relaxed);
                        self.cumulative.subscriber_queue_dropped_non_delta += 1;
                    }
                    listener.slow_strikes.fetch_add(1, Ordering::Relaxed);
                    listener.slow_events.fetch_add(1, Ordering::Relaxed);
                    t.counters.slow_subscribers.fetch_add(1, Ordering::Relaxed);
                    self.cumulative.slow_subscribers += 1;
                    t.counters
                        .slow_subscriber_disconnects
                        .fetch_add(1, Ordering::Relaxed);
                    self.cumulative.slow_subscriber_disconnects += 1;
                    // Same accounting as the byte-budget branch: the
                    // delivery channel was closed mid-broadcast, the
                    // subscriber can't accept more, and the relay
                    // drops the listener — so the demo's
                    // `dropped_subscribers` total must advance.
                    self.cumulative.dropped_subscribers += 1;
                    // Drop the listener — same rationale as the budget
                    // branch: the channel is broken and the subscription
                    // must end. The cumulative counters we just bumped
                    // are the only historical record of the slow event.
                    listener.closed = true;
                    continue;
                }
            }
        }
        t.listeners = keep;
        // Oversized objects may be forwarded if within queue policy, but never
        // consume more than the fixed per-track cache allowance.
        if size <= TRACK_BYTES {
            let was_empty = t.objects.is_empty();
            t.objects.insert(location, stored);
            t.order.push_back(location);
            t.bytes += size;
            self.bytes += size;
            while t.bytes > TRACK_BYTES || t.objects.len() > TRACK_OBJECTS {
                let Some(old) = t.order.pop_front() else {
                    break;
                };
                if let Some(object) = t.objects.remove(&old) {
                    let size = object.bytes();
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
                let size = object.bytes();
                t.bytes -= size;
                self.bytes -= size;
            }
            if !t.objects.is_empty() {
                self.eviction_order.push_back(key);
            }
        }
        Ok(true)
    }
    pub fn fetch_snapshot(
        &self,
        key: &Key,
        start: wire::Location,
        end: wire::Location,
    ) -> Result<TrackSnapshot, u64> {
        let t = self.tracks.get(key).ok_or(0x10u64)?;
        let largest = t.largest.ok_or(0x11u64)?;
        if start > largest
            || end.group_id < start.group_id
            || end.group_id == start.group_id
                && end.object_id != 0
                && end.object_id <= start.object_id
        {
            return Err(0x11);
        }
        let requested_end = wire::Location {
            group_id: end.group_id,
            object_id: if end.object_id == 0 {
                u64::MAX
            } else {
                end.object_id - 1
            },
        };
        let actual = requested_end.min(largest);
        let objects = t
            .objects
            .range(start..=actual)
            .filter(|(_, object)| !expired(object, &t.properties))
            .map(|(_, object)| object.clone())
            .collect();
        Ok(TrackSnapshot {
            generation: t.generation,
            properties: t.properties.clone(),
            largest: Some(largest),
            end: actual,
            ended: t.ended,
            objects,
            start,
        })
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
pub(super) fn validate_properties(properties: &[wire::Property]) -> anyhow::Result<()> {
    for property in properties {
        if (0x4000..=0x7fff).contains(&property.kind) {
            anyhow::bail!("mandatory track extension")
        }
        if property.kind == 11 {
            let wire::PropertyValue::Bytes(bytes) = &property.value else {
                anyhow::bail!("invalid immutable properties")
            };
            let nested = wire::decode_properties(bytes, wire::Limits::default())?;
            if nested.iter().any(|p| p.kind == 11) {
                anyhow::bail!("nested immutable properties")
            }
            validate_properties(&nested)?;
        }
    }
    if property_value(properties, 14).is_some_and(|v| v > 255)
        || property_value(properties, 34).is_some_and(|v| !matches!(v, 1 | 2))
        || property_value(properties, 48).is_some_and(|v| v > 1)
    {
        anyhow::bail!("invalid track property value")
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
    track.listeners.retain(|listener| {
        if listener.sender.try_send(event()).is_ok() {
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

pub(super) struct Publication {
    session: Arc<Session>,
    key: Key,
    alias: u64,
    generation: uuid::Uuid,
}

#[derive(Debug)]
pub(super) enum RegisterError {
    Rejected(u64),
    State(StateUnavailable),
}

impl From<StateUnavailable> for RegisterError {
    fn from(error: StateUnavailable) -> Self {
        Self::State(error)
    }
}

impl Publication {
    pub fn register(
        session: Arc<Session>,
        key: Key,
        alias: u64,
        generation: uuid::Uuid,
        request: &p::Request,
    ) -> Result<Self, RegisterError> {
        let max_tracks = session.state.limits.max_tracks;
        {
            let mut registry = session.registry()?;
            if let Some(t) = registry.tracks.get(&key) {
                if t.owner.is_some() {
                    return Err(RegisterError::Rejected(0x19));
                }
            }
            let namespace_tracks = registry
                .tracks
                .keys()
                .filter(|k| k.namespace == key.namespace)
                .count();
            if !registry.tracks.contains_key(&key)
                && namespace_tracks >= session.state.limits.max_tracks_per_namespace
            {
                return Err(RegisterError::Rejected(0));
            }
            if !registry.tracks.contains_key(&key) && registry.tracks.len() >= max_tracks {
                let unused = registry
                    .tracks
                    .iter()
                    .find(|(_, t)| t.owner.is_none() && t.listeners.is_empty())
                    .map(|(key, _)| key.clone());
                if let Some(unused) = unused {
                    if let Some(track) = registry.tracks.remove(&unused) {
                        registry.bytes -= track.bytes;
                        registry.eviction_order.retain(|k| k != &unused);
                    }
                } else {
                    return Err(RegisterError::Rejected(0));
                }
            }
            if let Some(previous) = registry.tracks.get_mut(&key) {
                let bytes = previous.bytes;
                previous.objects.clear();
                previous.order.clear();
                previous.bytes = 0;
                // Old subscription guards still release their own admission slots.
                previous.listeners.clear();
                registry.bytes -= bytes;
                registry.eviction_order.retain(|entry| entry != &key);
            }
            let track = registry
                .tracks
                .entry(key.clone())
                .or_insert_with(Track::empty);
            track.owner = Some(generation);
            track.generation = generation;
            track.properties = request.track_properties.clone();
            track.largest = request.parameters.iter().find_map(|p| {
                if let (9, p::ParameterValue::Location(l)) = (p.kind, &p.value) {
                    Some(*l)
                } else {
                    None
                }
            });
            track.ended = false;
            track.terminal = None;
            track.streams.clear();
            track.closed_streams.clear();
            track.expected = None;
            track.completed_streams = 0;
        }
        Ok(Self {
            session,
            key,
            alias,
            generation,
        })
    }
    pub fn finish(&self, stream_count: u64) -> Result<(), StateUnavailable> {
        let mut registry = self.session.registry()?;
        let Registry {
            tracks, cumulative, ..
        } = &mut *registry;
        if let Some(t) = tracks.get_mut(&self.key) {
            t.expected = Some(stream_count);
            if t.streams.is_empty() && t.completed_streams >= stream_count {
                broadcast(t, cumulative, || Event::Done);
            }
        }
        Ok(())
    }
    pub fn complete(&self) -> Result<bool, StateUnavailable> {
        Ok(self
            .session
            .registry()?
            .tracks
            .get(&self.key)
            .is_none_or(|t| {
                t.expected
                    .is_some_and(|count| t.streams.is_empty() && t.completed_streams >= count)
            }))
    }
}
impl Drop for Publication {
    fn drop(&mut self) {
        if let Ok(mut aliases) = self.session.lock(&self.session.aliases, "track aliases") {
            aliases.remove(&self.alias);
        }
        if let Ok(mut aliases) = self
            .session
            .lock(&self.session.retired_aliases, "retired aliases")
        {
            aliases.insert(self.alias);
        }
        let Ok(mut registry) = self.session.registry() else {
            return;
        };
        let Registry {
            tracks, cumulative, ..
        } = &mut *registry;
        if let Some(track) = tracks.get_mut(&self.key) {
            if track.owner == Some(self.generation) {
                track.owner = None;
                broadcast(track, cumulative, || Event::Done);
            }
            // Wake only the waiters for this track (any subscriber
            // rendezvousing on `Track::notify` for this `key`).
            track.notify.notify_waiters();
        }
    }
}
pub(super) struct Subscription {
    session: Arc<Session>,
    key: Key,
    request: u64,
}
impl Subscription {
    pub fn register(
        session: Arc<Session>,
        key: Key,
        request: u64,
    ) -> Result<
        (
            Self,
            mpsc::Receiver<Event>,
            TrackSnapshot,
            Arc<TrackCounters>,
        ),
        RegisterError,
    > {
        let (receiver, snapshot, track_counters) = session
            .registry()?
            .subscribe(
                &key,
                session.id,
                request,
                session.state.limits.max_subscribers,
            )
            .map_err(RegisterError::Rejected)?;
        Ok((
            Self {
                session,
                key,
                request,
            },
            receiver,
            snapshot,
            track_counters,
        ))
    }
}
impl Drop for Subscription {
    fn drop(&mut self) {
        if let Ok(mut subscriptions) = self
            .session
            .lock(&self.session.subscriptions, "joining subscriptions")
        {
            subscriptions.remove(&self.request);
        }
        if let Ok(mut registry) = self.session.registry() {
            registry.unsubscribe(&self.key, self.session.id, self.request);
        }
    }
}

fn namespace_string(namespace: &wire::Namespace) -> String {
    namespace
        .iter()
        .map(|segment| String::from_utf8_lossy(segment).into_owned())
        .collect::<Vec<_>>()
        .join("/")
}
fn track_string(track: &wire::TrackName) -> String {
    String::from_utf8_lossy(track).into_owned()
}
fn subscriber_id(session: uuid::Uuid, request: u64) -> u64 {
    let id = session.to_u128_le();
    let lo = id as u64;
    let hi = (id >> 64) as u64;
    lo.wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .wrapping_add(hi)
        .wrapping_add(request)
}

impl Registry {
    /// Per-track counters as exposed to the signaling/admin consumers.
    /// Includes any track that has been registered (currently publishing or
    /// being subscribed to), even if it has not yet produced traffic.
    pub(super) fn replay_groups(&self) -> Vec<RelayReplayGroupStats> {
        let mut result = Vec::new();
        for (key, track) in &self.tracks {
            let mut groups = BTreeMap::<u64, (u64, u64)>::new();
            for stored in track
                .objects
                .values()
                .filter(|s| !expired(s, &track.properties))
            {
                let group = groups.entry(stored.object.group_id).or_default();
                group.0 += 1;
                group.1 += stored.object.payload.len() as u64;
            }
            for (group_id, (objects, payload_bytes)) in groups {
                result.push(RelayReplayGroupStats {
                    namespace: namespace_string(&key.namespace),
                    track: track_string(&key.track),
                    group_id,
                    objects,
                    payload_bytes,
                });
            }
        }
        result
    }

    pub(super) fn track_stats(&self) -> Vec<RelayTrackStats> {
        self.tracks
            .iter()
            .map(|(key, track)| {
                let snap = track.counters.snapshot();
                RelayTrackStats {
                    namespace: namespace_string(&key.namespace),
                    track: track_string(&key.track),
                    ingested_objects: snap.ingested_objects,
                    ingested_bytes: snap.ingested_bytes,
                    fanout_objects: snap.fanout_objects,
                    fanout_bytes: snap.fanout_bytes,
                    queued_fanout_objects: snap.queued_fanout_objects,
                    subscriber_queue_dropped_delta: snap.subscriber_queue_dropped_delta,
                    subscriber_queue_dropped_non_delta: snap.subscriber_queue_dropped_non_delta,
                    // Cumulative on the track itself, NOT a sum of live
                    // `listener.slow_events`. The signaling
                    // `RelayStatsWindow` treats this as monotonic and
                    // computes deltas against the previous snapshot, so a
                    // value that drops when subscriptions disconnect
                    // would be mis-read as a counter reset and break the
                    // pressure window.
                    slow_subscribers: snap.slow_subscribers,
                    ingested_datagram_objects: snap.ingested_datagram_objects,
                    ingested_datagram_bytes: snap.ingested_datagram_bytes,
                    fanout_datagram_objects: snap.fanout_datagram_objects,
                    fanout_datagram_send_failures: snap.fanout_datagram_send_failures,
                    fanout_stream_objects: snap.fanout_stream_objects,
                }
            })
            .collect()
    }
    /// Per-subscriber counters as exposed to the signaling/admin consumers.
    /// Includes every listener still attached to a track — both the open
    /// ones and the recently-closed ones (whose budget overflowed or whose
    /// channel died during broadcast). The latter are kept around for one
    /// or more snapshot cycles so the slow-strike / dropped accounting
    /// actually reaches the consumer.
    pub(super) fn subscriber_stats(&self) -> Vec<RelaySubscriberStats> {
        let now = Instant::now();
        let mut out = Vec::new();
        for (key, track) in &self.tracks {
            let namespace = namespace_string(&key.namespace);
            let track_name = track_string(&key.track);
            for listener in &track.listeners {
                let connected_seconds = now
                    .saturating_duration_since(listener.connected_at)
                    .as_secs();
                out.push(RelaySubscriberStats {
                    subscriber_id: subscriber_id(listener.session, listener.request),
                    namespace: namespace.clone(),
                    track: track_name.clone(),
                    connected_seconds,
                    queued_objects: listener.queued_objects.load(Ordering::Relaxed),
                    // Payload-only basis — the signaling
                    // `relay_track_pressure` compares this against
                    // 262_144 / 786_432 byte thresholds. Reporting the
                    // cache-budget basis (`queued_bytes`) here would
                    // mis-state every payload by the properties +
                    // 256-byte overhead + datagram 2× multiplier, tripping
                    // the Congested threshold prematurely.
                    queued_bytes: listener.queued_payload_bytes.load(Ordering::Relaxed),
                    slow_strikes: listener.slow_strikes.load(Ordering::Relaxed),
                    total_queued_objects: listener.total_queued_objects.load(Ordering::Relaxed),
                    dropped_delta: listener.dropped_delta.load(Ordering::Relaxed),
                    dropped_non_delta: listener.dropped_non_delta.load(Ordering::Relaxed),
                    slow_events: listener.slow_events.load(Ordering::Relaxed),
                    closed: listener.closed,
                });
            }
        }
        out
    }

    /// Process-wide cumulative sums of the per-track queue / slow
    /// counters. The wire contract documents these as relay-level
    /// counters — monotonic, from relay start, never reset.
    ///
    /// The accounting is duplicated on each `Track` (for the per-track
    /// /stats breakdown) and on the `Registry` (so the totals survive
    /// when a track is evicted under the `MAX_TRACKS` cap). Reads from
    /// `self.cumulative` directly so the values never decrease just
    /// because a track was reaped, and so the slow / drop / disconnect
    /// deltas that the signaling `RelayStatsWindow` consumes stay
    /// non-decreasing across evictions.
    pub(super) fn aggregate_sums(&self) -> AggregateSums {
        AggregateSums {
            queued_fanout_objects: self.cumulative.queued_fanout_objects,
            subscriber_queue_dropped_delta: self.cumulative.subscriber_queue_dropped_delta,
            subscriber_queue_dropped_non_delta: self.cumulative.subscriber_queue_dropped_non_delta,
            slow_subscribers: self.cumulative.slow_subscribers,
            slow_subscriber_disconnects: self.cumulative.slow_subscriber_disconnects,
            dropped_subscribers: self.cumulative.dropped_subscribers,
        }
    }
}

#[derive(Default, Clone, Copy)]
pub(super) struct AggregateSums {
    pub(super) queued_fanout_objects: u64,
    pub(super) subscriber_queue_dropped_delta: u64,
    pub(super) subscriber_queue_dropped_non_delta: u64,
    pub(super) slow_subscribers: u64,
    pub(super) slow_subscriber_disconnects: u64,
    /// Subscribers forcibly removed by the relay — currently the
    /// union of the byte-budget overflow and the delivery-channel
    /// closed paths in `Registry::ingest`. Distinct from
    /// `slow_subscriber_disconnects` in intent: the latter is the
    /// narrow "transition triggered by a slow event" count, while
    /// this is the broad "relay initiated the close" total that the
    /// web demo's `断开的观看者` column reads from
    /// `RelayStatsResponse.dropped_subscribers`.
    pub(super) dropped_subscribers: u64,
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

pub(super) struct TrackSnapshot {
    pub generation: uuid::Uuid,
    pub properties: Vec<wire::Property>,
    pub largest: Option<wire::Location>,
    pub end: wire::Location,
    pub ended: bool,
    pub objects: Vec<Arc<Stored>>,
    pub start: wire::Location,
}
pub(super) enum PlannedRecord {
    Object(usize),
    Range {
        kind: wire::RangeKind,
        location: wire::Location,
    },
}
impl TrackSnapshot {
    /// Every hole in a relay cache has unknown status, never asserted nonexistent.
    /// This remains correct after eviction or loss of the original publisher.
    #[cfg(test)]
    pub fn records(&self, descending: bool) -> Vec<wire::FetchRecord> {
        self.plan(descending)
            .into_iter()
            .map(|p| match p {
                PlannedRecord::Object(i) => {
                    wire::FetchRecord::Object(self.objects[i].object.clone())
                }
                PlannedRecord::Range { kind, location } => {
                    wire::FetchRecord::EndOfRange { kind, location }
                }
            })
            .collect()
    }
    pub fn plan(&self, descending: bool) -> Vec<PlannedRecord> {
        let mut groups: BTreeMap<u64, Vec<usize>> = BTreeMap::new();
        for (index, object) in self.objects.iter().enumerate() {
            groups
                .entry(object.object.group_id)
                .or_default()
                .push(index);
        }
        groups.entry(self.start.group_id).or_default();
        groups.entry(self.end.group_id).or_default();
        let mut groups = groups.into_iter().collect::<Vec<_>>();
        if descending {
            groups.reverse()
        }
        let mut records = Vec::new();
        let mut previous_group: Option<u64> = None;
        for (group, objects) in groups {
            if let Some(previous) = previous_group {
                if !descending && group > previous.saturating_add(1) {
                    records.push(PlannedRecord::Range {
                        kind: wire::RangeKind::Unknown,
                        location: wire::Location {
                            group_id: group - 1,
                            object_id: u64::MAX,
                        },
                    })
                }
                if descending && previous > group.saturating_add(1) {
                    records.push(PlannedRecord::Range {
                        kind: wire::RangeKind::Unknown,
                        location: wire::Location {
                            group_id: group + 1,
                            object_id: u64::MAX,
                        },
                    })
                }
            }
            let mut terminal = false;
            let mut next = if group == self.start.group_id {
                self.start.object_id
            } else {
                0
            };
            let end = if group == self.end.group_id {
                self.end.object_id
            } else {
                u64::MAX
            };
            for index in objects {
                let stored = &self.objects[index];
                let location = stored.object.location();
                if location.object_id > next {
                    records.push(PlannedRecord::Range {
                        kind: wire::RangeKind::Unknown,
                        location: wire::Location {
                            group_id: group,
                            object_id: location.object_id - 1,
                        },
                    })
                }
                if stored.object.status == wire::ObjectStatus::Normal {
                    records.push(PlannedRecord::Object(index));
                    next = location.object_id.saturating_add(1);
                } else {
                    records.push(PlannedRecord::Range {
                        kind: wire::RangeKind::NonExistent,
                        location: wire::Location {
                            group_id: group,
                            object_id: end,
                        },
                    });
                    next = end.saturating_add(1);
                    terminal = true;
                    break;
                }
            }
            if !terminal && next <= end {
                records.push(PlannedRecord::Range {
                    kind: wire::RangeKind::Unknown,
                    location: wire::Location {
                        group_id: group,
                        object_id: end,
                    },
                })
            }
            previous_group = Some(group);
        }
        records
    }
}
