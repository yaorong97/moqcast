use super::Session;
use moqcast_transport::moqt::{self as wire, protocol as p};
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    ops::Deref,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};
use tokio::sync::mpsc;

const CACHE_BYTES: usize = 64 * 1024 * 1024;
const TRACK_BYTES: usize = 8 * 1024 * 1024;
const TRACK_OBJECTS: usize = 4096;
const QUEUE_BYTES: usize = 1024 * 1024;
const QUEUE_OBJECTS: usize = 256;
// Includes binary keys and up to 64 KiB of track properties per track.
const MAX_TRACKS: usize = 256;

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
    budget: Arc<AtomicUsize>,
    bytes: usize,
}
impl Deref for Queued {
    type Target = Stored;
    fn deref(&self) -> &Stored {
        &self.stored
    }
}
impl Drop for Queued {
    fn drop(&mut self) {
        self.budget.fetch_sub(self.bytes, Ordering::Relaxed);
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
    budget: Arc<AtomicUsize>,
}
#[derive(Default)]
pub(super) struct Track {
    owner: Option<uuid::Uuid>,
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
}
#[derive(Default)]
pub(super) struct Registry {
    pub(super) tracks: HashMap<Key, Track>,
    bytes: usize,
    subscribers: usize,
}
impl Registry {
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
        self.tracks.entry(key).or_default().owner = Some(owner);
    }
    pub fn snapshot(&self, key: &Key) -> Option<TrackSnapshot> {
        self.tracks.get(key).map(|t| TrackSnapshot {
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
                let keep = t.closed_streams.iter().copied().max().unwrap();
                t.closed_streams.clear();
                t.closed_streams.insert(keep);
            }
            broadcast(t, || Event::Fin { group, subgroup });
            if t.expected
                .is_some_and(|count| t.streams.is_empty() && t.completed_streams >= count)
            {
                broadcast(t, || Event::Done);
            }
        }
    }
    pub fn reset_stream(&mut self, key: &Key, owner: uuid::Uuid, group: u64, subgroup: u64) {
        if let Some(t) = self.tracks.get_mut(key) {
            if t.owner == Some(owner) && t.streams.remove(&(group, subgroup)) {
                t.completed_streams += 1;
                broadcast(t, || Event::Reset { group, subgroup });
            }
        }
    }
    pub fn ingest(
        &mut self,
        key: &Key,
        owner: uuid::Uuid,
        stored: Arc<Stored>,
    ) -> anyhow::Result<()> {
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
            return Ok(());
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

        if stored
            .object
            .properties
            .iter()
            .any(|p| (0x4000..=0x7fff).contains(&p.kind))
        {
            anyhow::bail!("mandatory track property in object")
        }
        t.listeners.retain(|listener| {
            if listener.budget.fetch_add(size, Ordering::Relaxed) + size > QUEUE_BYTES {
                listener.budget.fetch_sub(size, Ordering::Relaxed);
                return false;
            }
            let queued = Queued {
                stored: stored.clone(),
                budget: listener.budget.clone(),
                bytes: size,
            };
            listener.sender.try_send(Event::Object(queued)).is_ok()
        });
        // Oversized objects may be forwarded if within queue policy, but never
        // consume more than the fixed per-track cache allowance.
        if size <= TRACK_BYTES {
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
        }
        while self.bytes > CACHE_BYTES {
            let key = self
                .tracks
                .iter()
                .find(|(_, t)| !t.objects.is_empty())
                .map(|(k, _)| k.clone());
            let Some(key) = key else { break };
            let t = self.tracks.get_mut(&key).unwrap();
            let Some(location) = t.order.pop_front() else {
                break;
            };
            if let Some(object) = t.objects.remove(&location) {
                let size = object.bytes();
                t.bytes -= size;
                self.bytes -= size;
            }
        }
        Ok(())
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
    property_value(properties, 4)
        .is_some_and(|ms| stored.received.elapsed() > std::time::Duration::from_millis(ms))
}

fn broadcast(track: &mut Track, mut event: impl FnMut() -> Event) {
    track
        .listeners
        .retain(|l| l.sender.try_send(event()).is_ok());
}

pub(super) struct Publication {
    session: Arc<Session>,
    key: Key,
    alias: u64,
    graceful: bool,
    generation: uuid::Uuid,
}
impl Publication {
    pub fn register(
        session: Arc<Session>,
        key: Key,
        alias: u64,
        generation: uuid::Uuid,
        request: &p::Request,
    ) -> Result<Self, u64> {
        {
            let mut registry = session.state.inner.lock().unwrap();
            if let Some(t) = registry.tracks.get(&key) {
                if t.owner.is_some() {
                    return Err(0x19);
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
                return Err(0);
            }
            if !registry.tracks.contains_key(&key) && registry.tracks.len() >= MAX_TRACKS {
                let unused = registry
                    .tracks
                    .iter()
                    .find(|(_, t)| t.owner.is_none() && t.listeners.is_empty())
                    .map(|(key, _)| key.clone());
                if let Some(unused) = unused {
                    if let Some(track) = registry.tracks.remove(&unused) {
                        registry.bytes -= track.bytes
                    }
                } else {
                    return Err(0);
                }
            }
            let track = registry.tracks.entry(key.clone()).or_default();
            track.owner = Some(generation);
            track.properties = request.track_properties.clone();
            let previous_largest = track.largest;
            track.largest = request
                .parameters
                .iter()
                .find_map(|p| {
                    if let (9, p::ParameterValue::Location(l)) = (p.kind, &p.value) {
                        Some(*l)
                    } else {
                        None
                    }
                })
                .max(previous_largest);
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
            graceful: false,
            generation,
        })
    }
    pub fn finish(&mut self, stream_count: u64) {
        self.graceful = true;
        let mut registry = self.session.state.inner.lock().unwrap();
        if let Some(t) = registry.tracks.get_mut(&self.key) {
            t.expected = Some(stream_count);
            if t.streams.is_empty() && t.completed_streams >= stream_count {
                broadcast(t, || Event::Done);
            }
        }
    }
    pub fn complete(&self) -> bool {
        self.session
            .state
            .inner
            .lock()
            .unwrap()
            .tracks
            .get(&self.key)
            .is_none_or(|t| {
                t.expected
                    .is_some_and(|count| t.streams.is_empty() && t.completed_streams >= count)
            })
    }
}
impl Drop for Publication {
    fn drop(&mut self) {
        self.session.aliases.lock().unwrap().remove(&self.alias);
        self.session
            .retired_aliases
            .lock()
            .unwrap()
            .insert(self.alias);
        let mut registry = self.session.state.inner.lock().unwrap();
        if let Some(track) = registry.tracks.get_mut(&self.key) {
            if track.owner == Some(self.generation) {
                track.owner = None;
                broadcast(track, || Event::Done);
            }
        }
        self.session.state.changed.notify_waiters();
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
    ) -> Result<(Self, mpsc::Receiver<Event>, TrackSnapshot), u64> {
        let (receiver, snapshot) = {
            let mut registry = session.state.inner.lock().unwrap();
            if registry.subscribers >= session.state.limits.max_subscribers {
                return Err(0);
            }
            let track = registry.tracks.get_mut(&key).ok_or(0x10u64)?;
            if track.owner.is_none() {
                return Err(0x10);
            }
            if track.listeners.iter().any(|l| l.session == session.id) {
                return Err(0x19);
            }
            let snapshot = TrackSnapshot {
                properties: track.properties.clone(),
                largest: track.largest,
                end: track.largest.unwrap_or_default(),
                ended: track.ended,
                objects: Vec::new(),
                start: wire::Location::default(),
            };
            let (sender, receiver) = mpsc::channel(QUEUE_OBJECTS);
            track.listeners.push(Listener {
                session: session.id,
                request,
                sender,
                budget: Arc::new(AtomicUsize::new(0)),
            });
            registry.subscribers += 1;
            (receiver, snapshot)
        };
        Ok((
            Self {
                session,
                key,
                request,
            },
            receiver,
            snapshot,
        ))
    }
}
impl Drop for Subscription {
    fn drop(&mut self) {
        self.session
            .subscriptions
            .lock()
            .unwrap()
            .remove(&self.request);
        let mut registry = self.session.state.inner.lock().unwrap();
        if let Some(track) = registry.tracks.get_mut(&self.key) {
            track
                .listeners
                .retain(|l| !(l.session == self.session.id && l.request == self.request));
        }
        registry.subscribers = registry.subscribers.saturating_sub(1);
    }
}

pub(super) struct TrackSnapshot {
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
