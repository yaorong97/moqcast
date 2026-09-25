use super::{state::AppState, ws_events::TrackCatalogEntry};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    fs,
    io::Write,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
use tokio::{
    sync::{watch, Mutex as AsyncMutex},
    task::JoinHandle,
};
use tracing::{info, warn};

const REGISTRY_SNAPSHOT_VERSION: u32 = 1;
const PERSIST_RETRY_ATTEMPTS: u32 = 3;
const PERSIST_RETRY_DELAY: std::time::Duration = std::time::Duration::from_millis(50);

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
    pub(super) tracks: HashMap<String, TrackCatalogEntry>,
}

#[derive(Debug, Deserialize, Serialize)]
pub(super) struct RegistrySnapshot {
    version: u32,
    rooms: Vec<PersistedRoom>,
}

#[derive(Debug, Deserialize, Serialize)]
struct PersistedRoom {
    key: RoomKey,
    state: RoomState,
}

pub(super) struct RegistryStore {
    pub(super) path: PathBuf,
    pub(super) write_lock: Mutex<()>,
}

#[derive(Clone)]
pub(super) struct RegistryPersistence {
    sender: watch::Sender<Option<RoomRegistry>>,
    shutdown: watch::Sender<bool>,
    worker: Arc<AsyncMutex<Option<JoinHandle<()>>>>,
    store: Arc<RegistryStore>,
}

impl RoomRegistry {
    pub(super) fn snapshot(&self, room: &RoomKey) -> Option<Vec<TrackCatalogEntry>> {
        let mut tracks = self
            .rooms
            .get(room)?
            .tracks
            .values()
            .cloned()
            .collect::<Vec<_>>();
        tracks.sort_by(|left, right| left.track.cmp(&right.track));
        Some(tracks)
    }

    pub(super) fn publish_track(&mut self, room: &RoomKey, track: TrackCatalogEntry) {
        self.rooms
            .entry(room.clone())
            .or_default()
            .tracks
            .insert(track_key(&track), track);
    }

    pub(super) fn unpublish_track(&mut self, room: &RoomKey, track: &TrackCatalogEntry) {
        if let Some(state) = self.rooms.get_mut(room) {
            state.tracks.remove(&track_key(track));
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

impl RegistrySnapshot {
    pub(super) fn from_registry(registry: &RoomRegistry) -> Self {
        let mut rooms = registry
            .rooms
            .iter()
            .map(|(key, state)| PersistedRoom {
                key: key.clone(),
                state: state.clone(),
            })
            .collect::<Vec<_>>();
        rooms.sort_by(|left, right| {
            (&left.key.tenant_id, &left.key.room_id)
                .cmp(&(&right.key.tenant_id, &right.key.room_id))
        });
        Self {
            version: REGISTRY_SNAPSHOT_VERSION,
            rooms,
        }
    }

    pub(super) fn into_registry(self) -> anyhow::Result<RoomRegistry> {
        if self.version != REGISTRY_SNAPSHOT_VERSION {
            anyhow::bail!(
                "unsupported registry snapshot version {}; expected {}",
                self.version,
                REGISTRY_SNAPSHOT_VERSION
            );
        }
        Ok(RoomRegistry {
            rooms: self
                .rooms
                .into_iter()
                .map(|room| (room.key, room.state))
                .collect(),
        })
    }
}

impl RegistryStore {
    pub(super) fn load(path: &Path) -> RoomRegistry {
        let contents = match fs::read_to_string(path) {
            Ok(contents) => contents,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                info!(path = %path.display(), "room registry snapshot does not exist; starting empty");
                return RoomRegistry::default();
            }
            Err(error) => {
                warn!(path = %path.display(), %error, "could not read room registry snapshot; starting empty");
                return RoomRegistry::default();
            }
        };
        match serde_json::from_str::<RegistrySnapshot>(&contents)
            .map_err(anyhow::Error::from)
            .and_then(RegistrySnapshot::into_registry)
        {
            Ok(registry) => {
                let room_count = registry.rooms.len();
                let track_count = registry
                    .rooms
                    .values()
                    .map(|room| room.tracks.len())
                    .sum::<usize>();
                info!(path = %path.display(), room_count, track_count, "restored room registry snapshot");
                registry
            }
            Err(error) => {
                warn!(path = %path.display(), %error, "invalid room registry snapshot; starting empty");
                RoomRegistry::default()
            }
        }
    }

    pub(super) fn persist(&self, registry: &RoomRegistry) -> anyhow::Result<()> {
        let _write_guard = self
            .write_lock
            .lock()
            .map_err(|_| anyhow::anyhow!("room registry write lock poisoned"))?;
        self.persist_locked(registry)
    }

    fn persist_locked(&self, registry: &RoomRegistry) -> anyhow::Result<()> {
        let snapshot = RegistrySnapshot::from_registry(registry);
        let encoded = serde_json::to_vec_pretty(&snapshot)?;
        if let Some(parent) = self
            .path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            fs::create_dir_all(parent)?;
        }

        let temporary_path = self.path.with_extension("json.tmp");
        let mut file = fs::File::create(&temporary_path)?;
        file.write_all(&encoded)?;
        file.write_all(b"\n")?;
        file.sync_all()?;
        fs::rename(&temporary_path, &self.path)?;
        Ok(())
    }
}

impl RegistryPersistence {
    pub(super) fn start(store: Arc<RegistryStore>) -> Self {
        let (sender, mut receiver) = watch::channel::<Option<RoomRegistry>>(None);
        let (shutdown, mut shutdown_receiver) = watch::channel(false);
        let worker_store = Arc::clone(&store);
        let worker = tokio::spawn(async move {
            loop {
                tokio::select! {
                    result = shutdown_receiver.changed() => {
                        if result.is_err() || *shutdown_receiver.borrow() {
                            break;
                        }
                    }
                    result = receiver.changed() => {
                        if result.is_err() {
                            break;
                        }
                        let Some(snapshot) = receiver.borrow_and_update().clone() else {
                            continue;
                        };
                        if let Err(error) = persist_with_retry(Arc::clone(&worker_store), snapshot).await {
                            warn!(path = %worker_store.path.display(), %error, "could not persist room registry snapshot");
                        }
                    }
                }
            }
        });
        Self {
            sender,
            shutdown,
            worker: Arc::new(AsyncMutex::new(Some(worker))),
            store,
        }
    }

    pub(super) fn enqueue(&self, snapshot: RoomRegistry) {
        if self.sender.send(Some(snapshot)).is_err() {
            warn!("room registry persistence worker is unavailable");
        }
    }

    pub(super) async fn shutdown_and_flush(&self, snapshot: RoomRegistry) -> anyhow::Result<()> {
        self.shutdown.send_replace(true);
        if let Some(worker) = self.worker.lock().await.take() {
            worker.await.map_err(|error| {
                anyhow::anyhow!("room registry persistence worker failed: {error}")
            })?;
        }
        persist_with_retry(Arc::clone(&self.store), snapshot).await
    }
}

async fn persist_with_retry(
    store: Arc<RegistryStore>,
    snapshot: RoomRegistry,
) -> anyhow::Result<()> {
    let mut last_error = None;
    for attempt in 1..=PERSIST_RETRY_ATTEMPTS {
        let attempt_store = Arc::clone(&store);
        let attempt_snapshot = snapshot.clone();
        match tokio::task::spawn_blocking(move || attempt_store.persist(&attempt_snapshot)).await {
            Ok(Ok(())) => return Ok(()),
            Ok(Err(error)) => last_error = Some(error),
            Err(error) => last_error = Some(anyhow::anyhow!("persistence task failed: {error}")),
        }
        if attempt < PERSIST_RETRY_ATTEMPTS {
            warn!(
                path = %store.path.display(),
                attempt,
                "room registry persistence failed; retrying"
            );
            tokio::time::sleep(PERSIST_RETRY_DELAY).await;
        }
    }
    Err(last_error.unwrap_or_else(|| anyhow::anyhow!("room registry persistence failed")))
}

pub(super) fn persist_room_registry(state: &AppState) {
    let Some(persistence) = state.registry_persistence.as_ref() else {
        return;
    };
    let snapshot = match state.rooms.lock() {
        Ok(registry) => registry.clone(),
        Err(_) => {
            warn!("room registry lock poisoned; skipping snapshot write");
            return;
        }
    };
    persistence.enqueue(snapshot);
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

#[cfg(test)]
mod persistence_tests {
    use crate::tests::{room, track};
    use uuid::Uuid;

    use super::*;

    fn registry_store_path(test_name: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "moqcast-signaling-{test_name}-{}.json",
            Uuid::new_v4()
        ))
    }

    #[test]
    fn registry_snapshot_round_trip_preserves_room_catalog() {
        let mut registry = RoomRegistry::default();
        registry.publish_track(&room("live_123"), track("publisher-1", "camera/main/video"));
        registry.publish_track(
            &room("other_room"),
            track("publisher-2", "screen/main/video"),
        );

        let encoded = serde_json::to_string(&RegistrySnapshot::from_registry(&registry))
            .expect("snapshot serializes");
        let restored = serde_json::from_str::<RegistrySnapshot>(&encoded)
            .expect("snapshot deserializes")
            .into_registry()
            .expect("snapshot version is supported");

        assert_eq!(restored.snapshot(&room("live_123")).unwrap().len(), 1);
        assert_eq!(restored.snapshot(&room("other_room")).unwrap().len(), 1);
    }

    #[test]
    fn missing_registry_snapshot_starts_empty() {
        let path = registry_store_path("missing");
        let registry = RegistryStore::load(&path);

        assert!(registry.rooms.is_empty());
    }

    #[test]
    fn corrupt_registry_snapshot_starts_empty() {
        let path = registry_store_path("corrupt");
        fs::write(&path, b"not json").expect("write corrupt fixture");

        let registry = RegistryStore::load(&path);
        assert!(registry.rooms.is_empty());

        fs::remove_file(path).expect("remove corrupt fixture");
    }

    #[test]
    fn registry_store_atomically_replaces_previous_snapshot() {
        let path = registry_store_path("atomic-replace");
        let store = RegistryStore {
            path: path.clone(),
            write_lock: Mutex::new(()),
        };
        let mut first = RoomRegistry::default();
        first.publish_track(&room("live_123"), track("publisher-1", "camera/main/video"));
        store.persist(&first).expect("persist first registry");

        let mut second = RoomRegistry::default();
        second.publish_track(&room("live_123"), track("publisher-2", "screen/main/video"));
        store
            .persist(&second)
            .expect("persist replacement registry");

        let restored = RegistryStore::load(&path);
        let tracks = restored.snapshot(&room("live_123")).expect("room restored");
        assert_eq!(tracks.len(), 1);
        assert_eq!(tracks[0].namespace.publisher_id, "publisher-2");
        assert!(!path.with_extension("json.tmp").exists());

        fs::remove_file(path).expect("remove snapshot fixture");
    }

    #[tokio::test]
    async fn registry_persistence_writes_latest_pending_snapshot() {
        let path = registry_store_path("async-latest");
        let persistence = RegistryPersistence::start(Arc::new(RegistryStore {
            path: path.clone(),
            write_lock: Mutex::new(()),
        }));
        let mut first = RoomRegistry::default();
        first.publish_track(&room("live_123"), track("publisher-1", "camera/main/video"));
        let mut latest = RoomRegistry::default();
        latest.publish_track(&room("live_123"), track("publisher-2", "screen/main/video"));

        persistence.enqueue(first);
        persistence
            .shutdown_and_flush(latest)
            .await
            .expect("flush latest registry snapshot");

        let tracks = RegistryStore::load(&path)
            .snapshot(&room("live_123"))
            .expect("latest registry snapshot is persisted");
        assert_eq!(tracks.len(), 1);
        assert_eq!(tracks[0].namespace.publisher_id, "publisher-2");

        fs::remove_file(path).expect("remove snapshot fixture");
    }

    #[test]
    fn unpublishing_publisher_tracks_is_reflected_in_persisted_snapshot() {
        let path = registry_store_path("publisher-cleanup");
        let store = RegistryStore {
            path: path.clone(),
            write_lock: Mutex::new(()),
        };
        let mut registry = RoomRegistry::default();
        registry.publish_track(&room("live_123"), track("publisher-1", "camera/main/video"));
        registry.publish_track(&room("live_123"), track("publisher-2", "screen/main/video"));
        store
            .persist(&registry)
            .expect("persist populated registry");

        registry.remove_publisher_tracks(&room("live_123"), "publisher-1");
        store.persist(&registry).expect("persist publisher cleanup");

        let tracks = RegistryStore::load(&path)
            .snapshot(&room("live_123"))
            .expect("room still exists");
        assert_eq!(tracks.len(), 1);
        assert_eq!(tracks[0].namespace.publisher_id, "publisher-2");

        fs::remove_file(path).expect("remove snapshot fixture");
    }
}
