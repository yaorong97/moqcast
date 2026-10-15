use crate::signaling::ws_protocol::{CatalogTrackEvent, TrackCatalogEntry};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use uuid::Uuid;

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
}

impl RoomRegistry {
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
        let state = self.rooms.entry(room.clone()).or_default();
        let key = track_key(&track);
        if state.tracks.get(&key).is_some_and(|current| {
            current.owner_session_id == owner_session_id && current.entry == track
        }) {
            return None;
        }
        state.revision = next_revision(state.revision);
        state.tracks.insert(
            key,
            OwnedTrack {
                entry: track.clone(),
                owner_session_id,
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
        self.rooms.entry(room).or_default().revision = revision;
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
