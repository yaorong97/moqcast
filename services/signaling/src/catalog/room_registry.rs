use crate::signaling::ws_protocol::{CatalogTrackEvent, TrackCatalogEntry};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

use uuid::Uuid;

pub(crate) const MAX_BATCH_TRACKS: usize = 32;
const MAX_ROOMS: usize = 8192;
const MAX_TRACKS: usize = 8192;
const MAX_ROOM_TRACKS: usize = 256;
const MAX_PUBLISHER_TRACKS: usize = 32;
const MAX_ROOM_BYTES: usize = 256 * 1024;
const MAX_CATALOG_BYTES: usize = 8 * 1024 * 1024;
const KEYFRAME_COOLDOWN: Duration = Duration::from_secs(1);

#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub(crate) struct RoomKey {
    pub(crate) tenant_id: String,
    pub(crate) room_id: String,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct RoomRegistry {
    pub(crate) rooms: HashMap<RoomKey, RoomState>,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct RoomState {
    pub(crate) revision: u64,
    pub(crate) tracks: HashMap<String, OwnedTrack>,
}

#[derive(Clone, Debug)]
pub(crate) struct OwnedTrack {
    pub(crate) entry: TrackCatalogEntry,
    pub(crate) owner_session_id: Uuid,
    last_keyframe_request: Option<Instant>,
}

impl RoomRegistry {
    /// Validate the complete batch against its projected final state before mutation.
    pub(crate) fn can_publish(&self, room: &RoomKey, tracks: &[TrackCatalogEntry]) -> bool {
        if tracks.is_empty()
            || tracks.len() > MAX_BATCH_TRACKS
            || (!self.rooms.contains_key(room) && self.rooms.len() >= MAX_ROOMS)
            || tracks.iter().any(|t| {
                !valid_track(t)
                    || t.namespace.tenant_id != room.tenant_id
                    || t.namespace.room_id != room.room_id
            })
        {
            return false;
        }
        let mut projected: HashMap<String, &TrackCatalogEntry> = self
            .rooms
            .get(room)
            .map(|r| {
                r.tracks
                    .iter()
                    .map(|(k, v)| (k.clone(), &v.entry))
                    .collect()
            })
            .unwrap_or_default();
        for track in tracks {
            projected.insert(track_key(track), track);
        }
        let previous_count = self.rooms.get(room).map_or(0, |r| r.tracks.len());
        let previous_bytes = self.rooms.get(room).map_or(0, |r| {
            r.tracks
                .values()
                .map(|t| track_bytes(&t.entry))
                .sum::<usize>()
        });
        let bytes = projected.values().map(|t| track_bytes(t)).sum::<usize>();
        let total_bytes = self
            .rooms
            .values()
            .flat_map(|r| r.tracks.values())
            .map(|t| track_bytes(&t.entry))
            .sum::<usize>();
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
            && self.track_count() - previous_count + projected.len() <= MAX_TRACKS
            && total_bytes - previous_bytes + bytes <= MAX_CATALOG_BYTES
    }

    pub(crate) fn allow_keyframe_request(
        &mut self,
        room: &RoomKey,
        publisher: &str,
        name: &str,
        now: Instant,
    ) -> bool {
        let Some(track) = self.rooms.get_mut(room).and_then(|r| {
            r.tracks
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
    pub(crate) fn snapshot(&self, room: &RoomKey) -> Option<Vec<TrackCatalogEntry>> {
        Some(self.snapshot_with_revision(room)?.1)
    }

    pub(crate) fn snapshot_with_revision(
        &self,
        room: &RoomKey,
    ) -> Option<(u64, Vec<TrackCatalogEntry>)> {
        let state = self.rooms.get(room)?;
        let mut tracks = state
            .tracks
            .values()
            .map(|track| track.entry.clone())
            .collect::<Vec<_>>();
        tracks.sort_by(|left, right| left.track.cmp(&right.track));
        Some((state.revision, tracks))
    }

    pub(crate) fn publish_track(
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

    pub(crate) fn publish_tracks(
        &mut self,
        room: &RoomKey,
        tracks: &[TrackCatalogEntry],
        owner: Uuid,
    ) -> bool {
        if !self.can_publish(room, tracks) {
            return false;
        }
        for track in tracks {
            self.publish_unchecked(room, track.clone(), owner);
        }
        true
    }

    fn publish_unchecked(
        &mut self,
        room: &RoomKey,
        track: TrackCatalogEntry,
        owner_session_id: Uuid,
    ) -> Option<CatalogTrackEvent> {
        let state = self.rooms.entry(room.clone()).or_default();
        let key = track_key(&track);
        if state.tracks.get(&key).is_some_and(|current| {
            current.owner_session_id == owner_session_id && current.entry == track
        }) {
            return None;
        }
        let last_keyframe_request = state.tracks.get(&key).and_then(|t| t.last_keyframe_request);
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

    pub(crate) fn unpublish_track(
        &mut self,
        room: &RoomKey,
        track: &TrackCatalogEntry,
        owner_session_id: Uuid,
    ) -> Option<CatalogTrackEvent> {
        let state = self.rooms.get_mut(room)?;
        let key = track_key(track);
        let owned = state.tracks.get(&key)?;
        if owned.owner_session_id != owner_session_id {
            return None;
        }
        let removed = state.tracks.remove(&key)?;
        state.revision = next_revision(state.revision);
        Some(CatalogTrackEvent {
            revision: state.revision,
            track: removed.entry,
        })
    }

    /// Returns `true` when `publisher_id` is the owner of a track named
    /// `track` in `room`.
    ///
    /// Multiple publishers in the same room can legitimately publish
    /// tracks with the same name (e.g. several cameras all exposing
    /// `camera/main/video`). The previous `find_map(|owned|
    /// owned.entry.track == track)` returned whichever matching
    /// publisher the `HashMap` happened to iterate first, which made
    /// the result non-deterministic from the caller's point of view.
    /// The QoE / keyframe request validators used the returned
    /// publisher to compare against the subscriber's bound publisher
    /// and would randomly reject reports/requests whenever the bound
    /// publisher was not the one the HashMap surfaced first.
    ///
    /// The lookup is now scoped to a single `publisher_id` — the
    /// predicate either confirms "this specific publisher publishes
    /// this track in this room" or it doesn't, so the answer is
    /// independent of catalog iteration order.
    pub(crate) fn publisher_publishes_track(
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

    pub(crate) fn remove_session_tracks(
        &mut self,
        room: &RoomKey,
        publisher_id: &str,
        owner_session_id: Uuid,
    ) -> Vec<CatalogTrackEvent> {
        let Some(state) = self.rooms.get_mut(room) else {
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
            .filter_map(|key| {
                let removed = state.tracks.remove(&key)?;
                state.revision = next_revision(state.revision);
                Some(CatalogTrackEvent {
                    revision: state.revision,
                    track: removed.entry,
                })
            })
            .collect()
    }

    pub(crate) fn restore_revision(&mut self, room: RoomKey, revision: u64) {
        if self.rooms.contains_key(&room) || self.rooms.len() < MAX_ROOMS {
            self.rooms.entry(room).or_default().revision = revision;
        }
    }

    pub(crate) fn active_room_count(&self) -> usize {
        self.rooms
            .values()
            .filter(|room| !room.tracks.is_empty())
            .count()
    }

    pub(crate) fn track_count(&self) -> usize {
        self.rooms.values().map(|room| room.tracks.len()).sum()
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
        assert!(!registry.publish_tracks(&room, &tracks, owner));
        assert!(registry.rooms.is_empty());
        tracks.truncate(2);
        tracks[1].codec = "x".repeat(129);
        assert!(!registry.publish_tracks(&room, &tracks, owner));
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
        assert!(registry.publish_tracks(&room, &tracks, owner));
        let mut update = tracks[0].clone();
        update.codec = "h264".into();
        assert!(registry
            .publish_track(&room, update.clone(), owner)
            .is_some());
        let before = registry.snapshot_with_revision(&room).unwrap();
        assert!(!registry.publish_tracks(&room, &[track("publisher-1", "new"), update], owner));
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
            assert!(registry.publish_tracks(&room, &tracks, owner));
        }
        assert_eq!(registry.track_count(), MAX_ROOM_TRACKS);
        assert!(registry
            .publish_track(&room, track("other", "new"), owner)
            .is_none());
        let full_room = registry.rooms[&room].clone();
        for i in 1..32 {
            registry.rooms.insert(
                RoomKey {
                    tenant_id: "demo".into(),
                    room_id: format!("room-{i}"),
                },
                full_room.clone(),
            );
        }
        assert_eq!(registry.track_count(), MAX_TRACKS);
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
        assert!(registry
            .publish_track(&room, track("publisher-1", "video"), owner)
            .is_none());
        registry.restore_revision(room, 10);
        assert_eq!(registry.rooms.len(), MAX_ROOMS);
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
                let before = registry.track_count();
                if !registry.publish_tracks(&room, &tracks, owner) {
                    assert_eq!(registry.track_count(), before);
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
        assert!(registry.track_count() < MAX_TRACKS);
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
