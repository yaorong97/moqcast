use super::ws_events::TrackCatalogEntry;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub(super) struct RoomKey {
    pub(super) tenant_id: String,
    pub(super) room_id: String,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub(super) struct RoomRegistry {
    pub(super) rooms: HashMap<RoomKey, RoomState>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub(super) struct RoomState {
    #[serde(default)]
    pub(super) revision: u64,
    pub(super) tracks: HashMap<String, TrackCatalogEntry>,
}

impl RoomRegistry {
    #[cfg(test)]
    pub(super) fn snapshot(&self, room: &RoomKey) -> Option<Vec<TrackCatalogEntry>> {
        Some(self.snapshot_with_revision(room)?.1)
    }

    pub(super) fn snapshot_with_revision(
        &self,
        room: &RoomKey,
    ) -> Option<(u64, Vec<TrackCatalogEntry>)> {
        let state = self.rooms.get(room)?;
        let mut tracks = state.tracks.values().cloned().collect::<Vec<_>>();
        tracks.sort_by(|left, right| left.track.cmp(&right.track));
        Some((state.revision, tracks))
    }

    pub(super) fn publish_track(&mut self, room: &RoomKey, track: TrackCatalogEntry) {
        let state = self.rooms.entry(room.clone()).or_default();
        state.revision = state.revision.wrapping_add(1);
        state.tracks.insert(track_key(&track), track);
    }

    pub(super) fn unpublish_track(&mut self, room: &RoomKey, track: &TrackCatalogEntry) {
        if let Some(state) = self.rooms.get_mut(room) {
            state.tracks.remove(&track_key(track));
            state.revision = state.revision.wrapping_add(1);
            if state.tracks.is_empty() {
                self.rooms.remove(room);
            }
        }
    }

    pub(super) fn publisher_for_track(&self, room: &RoomKey, track: &str) -> Option<String> {
        self.rooms
            .get(room)?
            .tracks
            .values()
            .find_map(|entry| (entry.track == track).then(|| entry.namespace.publisher_id.clone()))
    }

    pub(super) fn remove_publisher_tracks(
        &mut self,
        room: &RoomKey,
        publisher_id: &str,
    ) -> Vec<TrackCatalogEntry> {
        let Some(state) = self.rooms.get_mut(room) else {
            return Vec::new();
        };
        let keys = state
            .tracks
            .iter()
            .filter(|(_, track)| track.namespace.publisher_id == publisher_id)
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>();
        let removed = keys
            .into_iter()
            .filter_map(|key| state.tracks.remove(&key))
            .collect::<Vec<_>>();
        if state.tracks.is_empty() {
            self.rooms.remove(room);
        }
        removed
    }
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
        registry.publish_track(&room("live_123"), track("publisher-1", "camera/main/video"));

        assert_eq!(registry.snapshot(&room("live_123")).unwrap().len(), 1);
        assert!(registry.snapshot(&room("other_room")).is_none());
    }

    #[test]
    fn removing_publisher_tracks_keeps_other_publishers() {
        let mut registry = RoomRegistry::default();
        registry.publish_track(&room("live_123"), track("publisher-1", "camera/main/video"));
        registry.publish_track(&room("live_123"), track("publisher-1", "screen/main/video"));
        registry.publish_track(&room("live_123"), track("publisher-2", "camera/main/video"));

        let removed = registry.remove_publisher_tracks(&room("live_123"), "publisher-1");
        let remaining = registry.snapshot(&room("live_123")).unwrap();

        assert_eq!(removed.len(), 2);
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].namespace.publisher_id, "publisher-2");
    }
}
