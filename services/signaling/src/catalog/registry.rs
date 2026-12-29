use crate::room::RoomKey;
use moqcast_core::protocol::{CatalogTrackEvent, TrackCatalogEntry};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, RwLock},
    time::{Duration, Instant},
};

use uuid::Uuid;

const MAX_BATCH_TRACKS: usize = 32;
pub(crate) const MAX_ROOMS: usize = 8192;
const MAX_TRACKS: usize = 8192;
const MAX_ROOM_TRACKS: usize = 256;
const MAX_PUBLISHER_TRACKS: usize = 32;
const MAX_ROOM_BYTES: usize = 256 * 1024;
const MAX_CATALOG_BYTES: usize = 8 * 1024 * 1024;
const KEYFRAME_COOLDOWN: Duration = Duration::from_secs(1);

pub(super) type SharedRegistry = Arc<RwLock<Arc<RoomRegistry>>>;

#[derive(Clone, Debug, PartialEq)]
pub(super) struct RoomRevisions {
    pub(super) floor: u64,
    // Oldest idle rooms first. Active rooms become idle on restart.
    pub(super) rooms: Vec<(Arc<RoomKey>, u64)>,
}

#[derive(Clone, Debug, Default)]
struct RoomHistory {
    by_room: HashMap<Arc<RoomKey>, u64>,
    by_age: BTreeMap<u64, (Arc<RoomKey>, u64)>,
    sequence: u64,
    // Unknown rooms may have been evicted. Their snapshots and next publish
    // must both respect the highest revision we've discarded.
    floor: u64,
    evictions: u64,
}

impl RoomHistory {
    fn insert(&mut self, key: Arc<RoomKey>, revision: u64) {
        self.sequence += 1;
        self.by_room.insert(Arc::clone(&key), self.sequence);
        self.by_age.insert(self.sequence, (key, revision));
    }

    fn revision(&self, room: &RoomKey) -> Option<u64> {
        match self.by_room.get(room) {
            Some(sequence) => self.by_age.get(sequence).map(|(_, revision)| *revision),
            None => (self.floor > 0).then_some(self.floor),
        }
    }

    fn activate(&mut self, room: &RoomKey, full: bool) -> (Arc<RoomKey>, u64) {
        if let Some(entry) = self
            .by_room
            .remove(room)
            .and_then(|seq| self.by_age.remove(&seq))
        {
            return entry;
        }
        if full {
            self.evict_oldest();
        }
        (Arc::new(room.clone()), self.floor)
    }

    fn evict_oldest(&mut self) {
        if let Some((_, (key, revision))) = self.by_age.pop_first() {
            self.by_room.remove(&key);
            self.floor = self.floor.max(revision);
            self.evictions += 1;
        }
    }
}

/// Readers share an immutable directory. On a concurrent write only the room
/// index and the affected room need copying, never unrelated track entries.
#[derive(Clone, Debug, Default)]
pub(super) struct RoomRegistry {
    rooms: HashMap<Arc<RoomKey>, Arc<RoomState>>,
    history: Arc<RoomHistory>,
    track_count: usize,
    total_bytes: usize,
}

#[derive(Clone, Debug, Default)]
struct RoomState {
    revision: u64,
    tracks: HashMap<String, OwnedTrack>,
    bytes: usize,
}

#[derive(Clone, Debug)]
struct OwnedTrack {
    entry: TrackCatalogEntry,
    owner_session_id: Uuid,
    last_keyframe_request: Option<Instant>,
}

#[derive(Debug, Default)]
pub(crate) struct CatalogCounts {
    pub(crate) active_rooms: usize,
    pub(crate) tracks: usize,
    pub(crate) idle_rooms: usize,
    pub(crate) evictions: u64,
}

pub(crate) struct CatalogSnapshot(pub(super) Arc<RoomRegistry>);

impl CatalogSnapshot {
    pub(crate) fn active_rooms(
        &self,
    ) -> impl Iterator<Item = (&RoomKey, impl Iterator<Item = &TrackCatalogEntry>)> {
        self.0.rooms.iter().map(|(room, state)| {
            (
                room.as_ref(),
                state.tracks.values().map(|owned| &owned.entry),
            )
        })
    }

    pub(crate) fn publisher_publishes_track(
        &self,
        room: &RoomKey,
        publisher_id: &str,
        track: &str,
    ) -> bool {
        self.0.publisher_publishes_track(room, publisher_id, track)
    }
}

impl RoomRegistry {
    /// Validate the complete batch against its projected final state before mutation.
    fn can_publish(&self, room: &RoomKey, tracks: &[TrackCatalogEntry]) -> bool {
        if tracks.is_empty()
            || tracks.len() > MAX_BATCH_TRACKS
            || (self.rooms.len() >= MAX_ROOMS && !self.rooms.contains_key(room))
            || tracks.iter().any(|t| {
                !valid_track(t)
                    || t.namespace.tenant_id != room.tenant_id
                    || t.namespace.room_id != room.room_id
            })
        {
            return false;
        }
        // Validate the final entry for each key, including duplicates within a batch.
        let current = self.rooms.get(room);
        let previous_count = current.map_or(0, |state| state.tracks.len());
        let previous_bytes = current.map_or(0, |state| state.bytes);
        let mut projected = HashMap::with_capacity(previous_count + tracks.len());
        for entry in current
            .into_iter()
            .flat_map(|state| state.tracks.values().map(|t| &t.entry))
            .chain(tracks)
        {
            projected.insert((&entry.namespace.publisher_id, &entry.track), entry);
        }
        let bytes = projected.values().map(|t| track_bytes(t)).sum::<usize>();
        let mut publishers = HashMap::new();
        for track in projected.values() {
            let count = publishers
                .entry(&track.namespace.publisher_id)
                .or_insert(0usize);
            *count += 1;
            if *count > MAX_PUBLISHER_TRACKS {
                return false;
            }
        }
        projected.len() <= MAX_ROOM_TRACKS
            && bytes <= MAX_ROOM_BYTES
            && self.track_count - previous_count + projected.len() <= MAX_TRACKS
            && self.total_bytes - previous_bytes + bytes <= MAX_CATALOG_BYTES
    }

    pub(super) fn allow_keyframe_request(
        &mut self,
        room: &RoomKey,
        publisher: &str,
        name: &str,
        now: Instant,
    ) -> bool {
        let Some(track) = self.rooms.get_mut(room).and_then(|r| {
            Arc::make_mut(r)
                .tracks
                .values_mut()
                .find(|t| t.entry.namespace.publisher_id == publisher && t.entry.track == name)
        }) else {
            return false;
        };
        if track
            .last_keyframe_request
            .is_some_and(|at| now.saturating_duration_since(at) < KEYFRAME_COOLDOWN)
        {
            return false;
        }
        track.last_keyframe_request = Some(now);
        true
    }

    #[cfg(test)]
    pub(super) fn snapshot(&self, room: &RoomKey) -> Option<Vec<TrackCatalogEntry>> {
        Some(self.snapshot_with_revision(room)?.1)
    }

    pub(super) fn snapshot_with_revision(
        &self,
        room: &RoomKey,
    ) -> Option<(u64, Vec<TrackCatalogEntry>)> {
        let Some(state) = self.rooms.get(room) else {
            return Some((self.history.revision(room)?, Vec::new()));
        };
        let mut tracks = state
            .tracks
            .values()
            .map(|track| track.entry.clone())
            .collect::<Vec<_>>();
        tracks.sort_by(|left, right| left.track.cmp(&right.track));
        Some((state.revision, tracks))
    }

    pub(super) fn publish_track(
        &mut self,
        room: &RoomKey,
        track: TrackCatalogEntry,
        owner_session_id: Uuid,
    ) -> Option<CatalogTrackEvent> {
        if !self.can_publish(room, std::slice::from_ref(&track)) {
            return None;
        }
        self.publish_unchecked(room, track, owner_session_id)
    }

    /// Returns the number of mutations, or None if the batch was rejected.
    pub(super) fn publish_tracks(
        &mut self,
        room: &RoomKey,
        tracks: &[TrackCatalogEntry],
        owner: Uuid,
    ) -> Option<usize> {
        if !self.can_publish(room, tracks) {
            return None;
        }
        let changed = tracks
            .iter()
            .filter_map(|track| self.publish_unchecked(room, track.clone(), owner))
            .count();
        Some(changed)
    }

    fn publish_unchecked(
        &mut self,
        room: &RoomKey,
        track: TrackCatalogEntry,
        owner_session_id: Uuid,
    ) -> Option<CatalogTrackEvent> {
        let state = match self.rooms.get_mut(room) {
            Some(state) => state,
            None => {
                let full = self.room_count() >= MAX_ROOMS;
                let (key, revision) = Arc::make_mut(&mut self.history).activate(room, full);
                self.rooms.entry(key).or_insert_with(|| {
                    Arc::new(RoomState {
                        revision,
                        ..RoomState::default()
                    })
                })
            }
        };
        let key = track_key(&track);
        if state.tracks.get(&key).is_some_and(|current| {
            current.owner_session_id == owner_session_id && current.entry == track
        }) {
            return None;
        }
        let state = Arc::make_mut(state);
        let last_keyframe_request = if let Some(previous) = state.tracks.get(&key) {
            let bytes = track_bytes(&previous.entry);
            state.bytes -= bytes;
            self.total_bytes -= bytes;
            previous.last_keyframe_request
        } else {
            self.track_count += 1;
            None
        };
        let bytes = track_bytes(&track);
        state.bytes += bytes;
        self.total_bytes += bytes;
        state.revision = next_revision(state.revision);
        state.tracks.insert(
            key,
            OwnedTrack {
                entry: track.clone(),
                owner_session_id,
                last_keyframe_request,
            },
        );
        Some(CatalogTrackEvent {
            revision: state.revision,
            track,
        })
    }

    pub(super) fn unpublish_track(
        &mut self,
        room: &RoomKey,
        track: &TrackCatalogEntry,
        owner_session_id: Uuid,
    ) -> Option<CatalogTrackEvent> {
        self.remove_owned_track(room, &track_key(track), owner_session_id)
    }

    /// Returns the number of mutations, or None if the batch was rejected.
    pub(super) fn unpublish_tracks(
        &mut self,
        room: &RoomKey,
        tracks: &[TrackCatalogEntry],
        owner: Uuid,
    ) -> Option<usize> {
        if tracks.is_empty()
            || tracks.len() > MAX_BATCH_TRACKS
            || (!self.rooms.contains_key(room) && !self.history.by_room.contains_key(room))
        {
            return None;
        }
        let changed = tracks
            .iter()
            .filter_map(|track| self.unpublish_track(room, track, owner))
            .count();
        Some(changed)
    }

    fn remove_owned_track(
        &mut self,
        room: &RoomKey,
        key: &str,
        owner: Uuid,
    ) -> Option<CatalogTrackEvent> {
        let state = self.rooms.get_mut(room)?;
        if state.tracks.get(key)?.owner_session_id != owner {
            return None;
        }
        let state = Arc::make_mut(state);
        let removed = state.tracks.remove(key)?;
        let bytes = track_bytes(&removed.entry);
        state.bytes -= bytes;
        self.total_bytes -= bytes;
        self.track_count -= 1;
        state.revision = next_revision(state.revision);
        let revision = state.revision;
        if state.tracks.is_empty() {
            let (key, _) = self.rooms.remove_entry(room)?;
            Arc::make_mut(&mut self.history).insert(key, revision);
        }
        Some(CatalogTrackEvent {
            revision,
            track: removed.entry,
        })
    }

    /// Different publishers in a room can use the same track name.
    pub(super) fn publisher_publishes_track(
        &self,
        room: &RoomKey,
        publisher_id: &str,
        track: &str,
    ) -> bool {
        self.rooms
            .get(room)
            .map(|state| {
                state.tracks.values().any(|owned| {
                    owned.entry.namespace.publisher_id == publisher_id && owned.entry.track == track
                })
            })
            .unwrap_or(false)
    }

    pub(super) fn remove_session_tracks(
        &mut self,
        room: &RoomKey,
        publisher_id: &str,
        owner_session_id: Uuid,
    ) -> Vec<CatalogTrackEvent> {
        let Some(state) = self.rooms.get(room) else {
            return Vec::new();
        };
        let mut keys = state
            .tracks
            .iter()
            .filter(|(_, track)| {
                track.entry.namespace.publisher_id == publisher_id
                    && track.owner_session_id == owner_session_id
            })
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>();
        keys.sort();
        keys.into_iter()
            .filter_map(|key| self.remove_owned_track(room, &key, owner_session_id))
            .collect()
    }

    pub(super) fn restore_floor(&mut self, floor: u64) {
        Arc::make_mut(&mut self.history).floor = floor;
    }

    pub(super) fn restore_revision(&mut self, room: RoomKey, revision: u64) {
        let full = self.room_count() >= MAX_ROOMS;
        let history = Arc::make_mut(&mut self.history);
        if let Some((_, current)) = history
            .by_room
            .get(&room)
            .and_then(|seq| history.by_age.get_mut(seq))
        {
            *current = (*current).max(revision);
            return;
        }
        if full {
            history.evict_oldest();
        }
        history.insert(Arc::new(room), revision);
    }

    pub(super) fn revisions(&self) -> RoomRevisions {
        let mut rooms = Vec::with_capacity(self.room_count());
        rooms.extend(self.history.by_age.values().cloned());
        rooms.extend(
            self.rooms
                .iter()
                .map(|(key, state)| (Arc::clone(key), state.revision)),
        );
        RoomRevisions {
            floor: self.history.floor,
            rooms,
        }
    }

    pub(super) fn room_count(&self) -> usize {
        self.rooms.len() + self.history.by_room.len()
    }

    pub(super) fn counts(&self) -> CatalogCounts {
        CatalogCounts {
            active_rooms: self.rooms.len(),
            tracks: self.track_count,
            idle_rooms: self.history.by_room.len(),
            evictions: self.history.evictions,
        }
    }
}

fn valid_track(track: &TrackCatalogEntry) -> bool {
    [
        &track.namespace.tenant_id,
        &track.namespace.room_id,
        &track.namespace.publisher_id,
    ]
    .iter()
    .all(|s| moqcast_core::is_valid_namespace_component(s))
        && !track.track.trim().is_empty()
        && track.track.len() <= 256
        && !track.kind.trim().is_empty()
        && track.kind.len() <= 32
        && !track.codec.trim().is_empty()
        && track.codec.len() <= 128
}

fn track_bytes(track: &TrackCatalogEntry) -> usize {
    // Include fixed allocation/index overhead, not only string payload.
    512 + 2
        * (track.namespace.tenant_id.len()
            + track.namespace.room_id.len()
            + track.namespace.publisher_id.len()
            + track.track.len())
        + track.kind.len()
        + track.codec.len()
}

fn next_revision(revision: u64) -> u64 {
    revision.saturating_add(1)
}

fn track_key(track: &TrackCatalogEntry) -> String {
    format!(
        "{}/{}/{}/{}",
        track.namespace.tenant_id,
        track.namespace.room_id,
        track.namespace.publisher_id,
        track.track
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::{room, track};

    #[test]
    fn catalog_rejects_oversized_batches_and_fields_without_mutation() {
        let mut registry = RoomRegistry::default();
        let room = room("live_123");
        let owner = Uuid::new_v4();
        let mut tracks = vec![track("publisher-1", "video"); MAX_BATCH_TRACKS + 1];
        assert_eq!(registry.publish_tracks(&room, &tracks, owner), None);
        assert!(registry.rooms.is_empty());
        tracks.truncate(2);
        tracks[1].codec = "x".repeat(129);
        assert_eq!(registry.publish_tracks(&room, &tracks, owner), None);
        assert!(registry.rooms.is_empty());
    }

    #[test]
    fn publisher_quota_allows_updates_but_rejects_whole_overflow_batch() {
        let mut registry = RoomRegistry::default();
        let room = room("live_123");
        let owner = Uuid::new_v4();
        let tracks: Vec<_> = (0..MAX_PUBLISHER_TRACKS)
            .map(|i| track("publisher-1", &format!("video/{i}")))
            .collect();
        assert_eq!(
            registry.publish_tracks(&room, &tracks, owner),
            Some(tracks.len())
        );
        assert_eq!(registry.publish_tracks(&room, &tracks, owner), Some(0));
        let mut update = tracks[0].clone();
        update.codec = "h264".into();
        assert!(registry
            .publish_track(&room, update.clone(), owner)
            .is_some());
        let before = registry.snapshot_with_revision(&room).unwrap();
        assert_eq!(
            registry.publish_tracks(&room, &[track("publisher-1", "new"), update], owner),
            None
        );
        assert_eq!(registry.snapshot_with_revision(&room).unwrap(), before);
    }

    #[test]
    fn room_global_and_history_quotas_are_bounded() {
        let mut registry = RoomRegistry::default();
        let room = room("live_123");
        let owner = Uuid::new_v4();
        for publisher in 0..8 {
            let tracks: Vec<_> = (0..32)
                .map(|i| track(&format!("pub-{publisher}"), &format!("video/{i}")))
                .collect();
            assert_eq!(
                registry.publish_tracks(&room, &tracks, owner),
                Some(tracks.len())
            );
        }
        assert_eq!(registry.track_count, MAX_ROOM_TRACKS);
        assert!(registry
            .publish_track(&room, track("other", "new"), owner)
            .is_none());
        for i in 1..MAX_TRACKS / MAX_ROOM_TRACKS {
            let other = crate::tests::room(&format!("room-{i}"));
            for publisher in 0..8 {
                let tracks: Vec<_> = (0..32)
                    .map(|n| {
                        let mut entry = track(&format!("pub-{publisher}"), &format!("video/{n}"));
                        entry.namespace.room_id.clone_from(&other.room_id);
                        entry
                    })
                    .collect();
                assert_eq!(
                    registry.publish_tracks(&other, &tracks, owner),
                    Some(tracks.len())
                );
            }
        }
        assert_eq!(registry.track_count, MAX_TRACKS);
        let mut new_track = track("other", "new");
        new_track.namespace.room_id = "new-room".into();
        let new_room = RoomKey {
            tenant_id: "demo".into(),
            room_id: "new-room".into(),
        };
        assert!(!registry.can_publish(&new_room, &[new_track]));
        let mut registry = RoomRegistry::default();
        for i in 0..MAX_ROOMS {
            registry.restore_revision(
                RoomKey {
                    tenant_id: "demo".into(),
                    room_id: format!("r-{i}"),
                },
                10,
            );
        }
        let oldest = crate::tests::room("r-0");
        let next = crate::tests::room("r-1");
        let video = track("publisher-1", "video");
        assert_eq!(registry.publish_tracks(&room, &[], owner), None);
        assert_eq!(registry.counts().evictions, 0);
        assert!(registry
            .publish_track(&room, video.clone(), owner)
            .is_some());
        assert_eq!(registry.room_count(), MAX_ROOMS);
        assert_eq!(registry.counts().active_rooms, 1);
        assert_eq!(registry.counts().evictions, 1);
        assert!(!registry.history.by_room.contains_key(&oldest));
        assert_eq!(registry.snapshot_with_revision(&oldest), Some((10, vec![])));

        let mut other = video.clone();
        other.namespace.room_id.clone_from(&next.room_id);
        assert_eq!(
            registry.publish_tracks(&next, std::slice::from_ref(&other), owner),
            Some(1)
        );
        assert_eq!(registry.counts().evictions, 1);
        assert_eq!(
            registry
                .unpublish_track(&next, &other, owner)
                .unwrap()
                .revision,
            12
        );
        other.namespace.room_id.clone_from(&oldest.room_id);
        let event = registry.publish_track(&oldest, other, owner).unwrap();
        assert!(event.revision > 10);
        assert_eq!(registry.snapshot_with_revision(&next), Some((12, vec![])));
        assert_eq!(registry.snapshot(&room), Some(vec![video]));
        assert_eq!(registry.room_count(), MAX_ROOMS);
        assert_eq!(registry.counts().evictions, 2);
        assert_eq!(registry.history.by_age.len(), MAX_ROOMS - 2);
    }

    #[test]
    fn byte_budgets_reject_large_catalogs_before_the_object_count_limits() {
        let mut registry = RoomRegistry::default();
        let owner = Uuid::new_v4();
        let mut total_limit_hit = false;
        for room_index in 0..100 {
            let room = RoomKey {
                tenant_id: "t".repeat(256),
                room_id: format!("{room_index:0>256}"),
            };
            let mut room_limit_hit = false;
            for publisher in 0..8 {
                let tracks: Vec<_> = (0..32)
                    .map(|i| {
                        let mut entry = track(&format!("{publisher:0>256}"), &format!("{i:0>256}"));
                        entry.namespace.tenant_id = room.tenant_id.clone();
                        entry.namespace.room_id = room.room_id.clone();
                        entry.kind = "v".repeat(32);
                        entry.codec = "c".repeat(128);
                        entry
                    })
                    .collect();
                let before = registry.track_count;
                if registry.publish_tracks(&room, &tracks, owner).is_none() {
                    assert_eq!(registry.track_count, before);
                    if publisher == 0 {
                        total_limit_hit = true;
                    } else {
                        room_limit_hit = true;
                    }
                    break;
                }
            }
            if total_limit_hit {
                break;
            }
            // Oversized entries hit the byte budget with fewer than 256 tracks.
            assert!(room_limit_hit);
            assert!(registry.rooms[&room].tracks.len() < MAX_ROOM_TRACKS);
        }
        assert!(total_limit_hit);
        assert!(registry.track_count < MAX_TRACKS);
    }

    #[test]
    fn keyframe_requests_share_a_cooldown_per_publisher_track_and_reset_on_removal() {
        let mut registry = RoomRegistry::default();
        let room = room("live_123");
        let owner = Uuid::new_v4();
        let entry = track("publisher-1", "video");
        registry.publish_track(&room, entry.clone(), owner);
        registry.publish_track(&room, track("publisher-2", "video"), owner);
        registry.publish_track(&room, track("publisher-1", "screen"), owner);
        let now = Instant::now();
        assert!(registry.allow_keyframe_request(&room, "publisher-1", "video", now));
        for _ in 0..100 {
            assert!(!registry.allow_keyframe_request(&room, "publisher-1", "video", now));
        }
        assert!(registry.allow_keyframe_request(&room, "publisher-2", "video", now));
        assert!(registry.allow_keyframe_request(&room, "publisher-1", "screen", now));
        assert!(!registry.allow_keyframe_request(&room, "publisher-1", "missing", now));
        registry.publish_track(&room, entry.clone(), owner);
        assert!(!registry.allow_keyframe_request(
            &room,
            "publisher-1",
            "video",
            now + KEYFRAME_COOLDOWN / 2
        ));
        assert!(registry.allow_keyframe_request(
            &room,
            "publisher-1",
            "video",
            now + KEYFRAME_COOLDOWN
        ));
        registry.unpublish_track(&room, &entry, owner);
        registry.publish_track(&room, entry, owner);
        assert!(registry.allow_keyframe_request(
            &room,
            "publisher-1",
            "video",
            now + KEYFRAME_COOLDOWN
        ));
    }

    #[test]
    fn room_registry_snapshots_are_isolated() {
        let mut registry = RoomRegistry::default();
        registry.publish_track(
            &room("live_123"),
            track("publisher-1", "camera/main/video"),
            Uuid::new_v4(),
        );

        assert_eq!(registry.snapshot(&room("live_123")).unwrap().len(), 1);
        assert!(registry.snapshot(&room("other_room")).is_none());
    }

    #[test]
    fn removing_publisher_tracks_keeps_other_publishers() {
        let mut registry = RoomRegistry::default();
        let first_session = Uuid::new_v4();
        let second_session = Uuid::new_v4();
        registry.publish_track(
            &room("live_123"),
            track("publisher-1", "camera/main/video"),
            first_session,
        );
        registry.publish_track(
            &room("live_123"),
            track("publisher-1", "screen/main/video"),
            first_session,
        );
        registry.publish_track(
            &room("live_123"),
            track("publisher-2", "camera/main/video"),
            second_session,
        );

        let removed =
            registry.remove_session_tracks(&room("live_123"), "publisher-1", first_session);
        let remaining = registry.snapshot(&room("live_123")).unwrap();

        assert_eq!(removed.len(), 2);
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].namespace.publisher_id, "publisher-2");
    }

    #[test]
    fn stale_session_cannot_remove_replacement_track() {
        let mut registry = RoomRegistry::default();
        let stale_session = Uuid::new_v4();
        let current_session = Uuid::new_v4();
        let entry = track("publisher-1", "camera/main/video");
        registry.publish_track(&room("live_123"), entry.clone(), stale_session);
        registry.publish_track(&room("live_123"), entry, current_session);

        assert!(registry
            .remove_session_tracks(&room("live_123"), "publisher-1", stale_session)
            .is_empty());
        assert_eq!(registry.snapshot(&room("live_123")).unwrap().len(), 1);
    }

    #[test]
    fn revisions_advance_for_cleanup_and_survive_empty_catalogs() {
        let mut registry = RoomRegistry::default();
        let session = Uuid::new_v4();
        registry.publish_track(
            &room("live_123"),
            track("publisher-1", "camera/main/video"),
            session,
        );
        let removed = registry.remove_session_tracks(&room("live_123"), "publisher-1", session);
        assert_eq!(removed[0].revision, 2);
        assert_eq!(
            registry.snapshot_with_revision(&room("live_123")),
            Some((2, Vec::new()))
        );
    }

    /// Regression for the `publisher_for_track` bug: when several
    /// publishers in the same room publish a track with the same
    /// name, the lookup is supposed to be scoped to the calling
    /// publisher. The previous `find_map(|owned| owned.entry.track ==
    /// track)` returned whichever matching publisher the
    /// `HashMap` happened to iterate first, so a subscriber bound to
    /// a *different* publisher would have its QoE reports and
    /// keyframe requests randomly rejected whenever the catalog
    /// iteration order put the bound publisher second.
    ///
    /// The new `publisher_publishes_track(room, publisher_id, track)`
    /// is a predicate scoped to a single publisher, so the answer
    /// depends only on whether the named publisher has registered
    /// the track — not on catalog iteration order. This test
    /// populates two publishers with the same track name and
    /// verifies each lookup returns the right truth value.
    #[test]
    fn publisher_publishes_track_is_scoped_to_publisher_id() {
        let mut registry = RoomRegistry::default();
        let live_room = room("live_123");
        let track_name = "camera/main/video";
        registry.publish_track(&live_room, track("publisher-1", track_name), Uuid::new_v4());
        registry.publish_track(&live_room, track("publisher-2", track_name), Uuid::new_v4());
        registry.publish_track(
            &live_room,
            track("publisher-1", "screen/main/video"),
            Uuid::new_v4(),
        );

        // The bound publisher IS publishing the track — accept.
        assert!(
            registry.publisher_publishes_track(&live_room, "publisher-1", track_name),
            "publisher-1 owns `camera/main/video`"
        );
        assert!(
            registry.publisher_publishes_track(&live_room, "publisher-2", track_name),
            "publisher-2 owns `camera/main/video`"
        );

        // The bound publisher does NOT publish this specific track
        // name (publisher-2 only registered `camera/main/video`).
        assert!(
            !registry.publisher_publishes_track(&live_room, "publisher-2", "screen/main/video"),
            "publisher-2 never registered `screen/main/video`"
        );

        // Track name no one publishes — reject.
        assert!(
            !registry.publisher_publishes_track(&live_room, "publisher-1", "unknown/track"),
            "no publisher registered `unknown/track`"
        );

        // Room no one joined — reject (no false positives from
        // another room's catalog entries).
        assert!(!registry.publisher_publishes_track(
            &room("other_room"),
            "publisher-1",
            track_name,
        ));
    }
}
