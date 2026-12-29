//! Durable room revision cursors and their asynchronous persistence worker.

use super::registry::{RoomRegistry, RoomRevisions, SharedRegistry};
use crate::room::RoomKey;
use serde::{Deserialize, Serialize};
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, RwLock},
};
use tokio::{
    sync::{watch, Mutex as AsyncMutex},
    task::JoinHandle,
};
use tracing::{info, warn};

const ROOM_REVISION_SNAPSHOT_VERSION: u32 = 2;
const PERSIST_RETRY_ATTEMPTS: u32 = 3;
const PERSIST_RETRY_DELAY: std::time::Duration = std::time::Duration::from_millis(50);

#[derive(Debug, Deserialize, Serialize)]
struct RoomRevisionSnapshot {
    version: u32,
    #[serde(default)]
    revision_floor: u64,
    rooms: Vec<PersistedRoomRevision>,
}

#[derive(Debug, Deserialize, Serialize)]
struct PersistedRoomRevision {
    key: RoomKey,
    revision: u64,
}

#[derive(Debug, Deserialize)]
struct LegacyRegistrySnapshot {
    version: u32,
    rooms: Vec<LegacyPersistedRoom>,
}

#[derive(Debug, Deserialize)]
struct LegacyPersistedRoom {
    key: RoomKey,
    state: LegacyRoomState,
}

#[derive(Debug, Deserialize)]
struct LegacyRoomState {
    #[serde(default)]
    revision: u64,
    #[serde(default)]
    tracks: serde_json::Map<String, serde_json::Value>,
}

struct RoomRevisionStore {
    path: PathBuf,
    write_lock: Mutex<()>,
}

pub(super) struct RoomRevisionPersistence {
    sender: watch::Sender<()>,
    shutdown: watch::Sender<bool>,
    worker: AsyncMutex<Option<JoinHandle<()>>>,
    store: Arc<RoomRevisionStore>,
}

impl RoomRevisionSnapshot {
    fn from_revisions(revisions: &RoomRevisions) -> Self {
        let rooms = revisions
            .rooms
            .iter()
            .map(|(key, revision)| PersistedRoomRevision {
                key: key.as_ref().clone(),
                revision: *revision,
            })
            .collect();
        Self {
            version: ROOM_REVISION_SNAPSHOT_VERSION,
            revision_floor: revisions.floor,
            rooms,
        }
    }

    fn into_registry(self) -> anyhow::Result<RoomRegistry> {
        if self.version != ROOM_REVISION_SNAPSHOT_VERSION {
            anyhow::bail!(
                "unsupported registry snapshot version {}; expected {}",
                self.version,
                ROOM_REVISION_SNAPSHOT_VERSION
            );
        }
        let mut registry = RoomRegistry::default();
        registry.restore_floor(self.revision_floor);
        for room in self.rooms {
            registry.restore_revision(room.key, room.revision);
        }
        Ok(registry)
    }
}

impl LegacyRegistrySnapshot {
    fn into_registry(self) -> anyhow::Result<RoomRegistry> {
        if self.version != 1 {
            anyhow::bail!(
                "unsupported legacy registry snapshot version {}",
                self.version
            );
        }
        let mut registry = RoomRegistry::default();
        for room in self.rooms {
            let revision = if room.state.tracks.is_empty() {
                room.state.revision
            } else {
                room.state.revision.saturating_add(1)
            };
            registry.restore_revision(room.key, revision);
        }
        Ok(registry)
    }
}

impl RoomRevisionStore {
    fn load(path: &Path) -> RoomRegistry {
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
        let version = serde_json::from_str::<serde_json::Value>(&contents)
            .ok()
            .and_then(|value| value.get("version").and_then(serde_json::Value::as_u64));
        let restored = match version {
            Some(1) => serde_json::from_str::<LegacyRegistrySnapshot>(&contents)
                .map_err(anyhow::Error::from)
                .and_then(LegacyRegistrySnapshot::into_registry),
            Some(2) => serde_json::from_str::<RoomRevisionSnapshot>(&contents)
                .map_err(anyhow::Error::from)
                .and_then(RoomRevisionSnapshot::into_registry),
            Some(version) => Err(anyhow::anyhow!(
                "unsupported registry snapshot version {version}; expected {ROOM_REVISION_SNAPSHOT_VERSION}"
            )),
            None => Err(anyhow::anyhow!("registry snapshot is missing a numeric version")),
        };
        match restored {
            Ok(registry) => {
                let room_count = registry.room_count();
                info!(path = %path.display(), room_count, "restored room catalog revision snapshot");
                registry
            }
            Err(error) => {
                warn!(path = %path.display(), %error, "invalid room registry snapshot; starting empty");
                RoomRegistry::default()
            }
        }
    }

    fn persist(&self, revisions: &RoomRevisions) -> anyhow::Result<()> {
        let _write_guard = self
            .write_lock
            .lock()
            .map_err(|_| anyhow::anyhow!("room registry write lock poisoned"))?;
        let snapshot = RoomRevisionSnapshot::from_revisions(revisions);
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

impl RoomRevisionPersistence {
    pub(super) fn open(path: PathBuf) -> (SharedRegistry, Self) {
        let restored = RoomRevisionStore::load(&path);
        let registry = Arc::new(RwLock::new(Arc::new(restored)));
        let store = Arc::new(RoomRevisionStore {
            path,
            write_lock: Mutex::new(()),
        });
        let persistence = Self::start(store, Arc::clone(&registry));
        (registry, persistence)
    }

    fn start(store: Arc<RoomRevisionStore>, registry: SharedRegistry) -> Self {
        let (sender, mut receiver) = watch::channel(());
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
                        // Coalesce notifications, then read one consistent set of live
                        // cursors, idle cursors and the floor. Release the registry view
                        // before disk I/O so slow writes never pin the catalog.
                        let view = match registry.read() {
                            Ok(guard) => Arc::clone(&guard),
                            Err(_) => {
                                warn!("room registry lock poisoned; skipping revision snapshot");
                                continue;
                            }
                        };
                        let snapshot = Arc::new(view.revisions());
                        drop(view);
                        if let Err(error) =
                            persist_with_retry(Arc::clone(&worker_store), snapshot).await
                        {
                            warn!(
                                path = %worker_store.path.display(),
                                %error,
                                "could not persist room registry snapshot"
                            );
                        }
                    }
                }
            }
        });
        Self {
            sender,
            shutdown,
            worker: AsyncMutex::new(Some(worker)),
            store,
        }
    }

    pub(super) fn enqueue(&self) {
        if self.sender.send(()).is_err() {
            warn!("room registry persistence worker is unavailable");
        }
    }

    pub(super) async fn shutdown_and_flush(&self, snapshot: RoomRevisions) -> anyhow::Result<()> {
        self.shutdown.send_replace(true);
        if let Some(worker) = self.worker.lock().await.take() {
            worker.await.map_err(|error| {
                anyhow::anyhow!("room registry persistence worker failed: {error}")
            })?;
        }
        persist_with_retry(Arc::clone(&self.store), Arc::new(snapshot)).await
    }
}

async fn persist_with_retry(
    store: Arc<RoomRevisionStore>,
    snapshot: Arc<RoomRevisions>,
) -> anyhow::Result<()> {
    let mut last_error = None;
    for attempt in 1..=PERSIST_RETRY_ATTEMPTS {
        let attempt_store = Arc::clone(&store);
        let attempt_snapshot = Arc::clone(&snapshot);
        match tokio::task::spawn_blocking(move || attempt_store.persist(&attempt_snapshot)).await {
            Ok(Ok(())) => return Ok(()),
            Ok(Err(error)) => last_error = Some(error),
            Err(error) => last_error = Some(anyhow::anyhow!("persistence task failed: {error}")),
        }
        if attempt < PERSIST_RETRY_ATTEMPTS {
            warn!(path = %store.path.display(), attempt, "room registry persistence failed; retrying");
            tokio::time::sleep(PERSIST_RETRY_DELAY).await;
        }
    }
    Err(last_error.unwrap_or_else(|| anyhow::anyhow!("room registry persistence failed")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::{room, track};
    use uuid::Uuid;

    fn room_revision_store_path(test_name: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "moqcast-signaling-{test_name}-{}.json",
            Uuid::new_v4()
        ))
    }

    #[test]
    fn room_revision_snapshot_round_trip_omits_live_tracks() {
        let mut registry = RoomRegistry::default();
        registry.publish_track(
            &room("live_123"),
            track("publisher-1", "camera/main/video"),
            Uuid::new_v4(),
        );
        let mut other_track = track("publisher-2", "screen/main/video");
        other_track.namespace.room_id = "other_room".into();
        registry.publish_track(&room("other_room"), other_track, Uuid::new_v4());

        let encoded =
            serde_json::to_string(&RoomRevisionSnapshot::from_revisions(&registry.revisions()))
                .expect("snapshot serializes");
        let restored = serde_json::from_str::<RoomRevisionSnapshot>(&encoded)
            .expect("snapshot deserializes")
            .into_registry()
            .expect("snapshot version is supported");

        assert_eq!(
            restored.snapshot_with_revision(&room("live_123")),
            Some((1, Vec::new()))
        );
        assert_eq!(
            restored.snapshot_with_revision(&room("other_room")),
            Some((1, Vec::new()))
        );
    }

    #[test]
    fn corrupt_room_revision_snapshot_starts_empty() {
        let path = room_revision_store_path("corrupt");
        fs::write(&path, b"not json").expect("write corrupt fixture");

        assert_eq!(RoomRevisionStore::load(&path).room_count(), 0);
        fs::remove_file(path).expect("remove corrupt fixture");
    }

    #[test]
    fn missing_room_revision_snapshot_starts_empty() {
        let path = room_revision_store_path("missing");
        assert_eq!(RoomRevisionStore::load(&path).room_count(), 0);
    }

    #[test]
    fn version_one_snapshot_drops_stale_tracks_and_advances_revision() {
        let path = room_revision_store_path("version-one-migration");
        let legacy = serde_json::json!({
            "version": 1,
            "rooms": [{
                "key": { "tenant_id": "demo", "room_id": "live_123" },
                "state": {
                    "revision": 7,
                    "tracks": {
                        "demo/live_123/publisher-1/camera/main/video": {
                            "namespace": {
                                "tenant_id": "demo",
                                "room_id": "live_123",
                                "publisher_id": "publisher-1"
                            },
                            "track": "camera/main/video",
                            "kind": "video",
                            "codec": "vp8"
                        }
                    }
                }
            }]
        });
        fs::write(
            &path,
            serde_json::to_vec(&legacy).expect("serialize legacy fixture"),
        )
        .expect("write legacy fixture");

        assert_eq!(
            RoomRevisionStore::load(&path).snapshot_with_revision(&room("live_123")),
            Some((8, Vec::new()))
        );
        fs::remove_file(path).expect("remove legacy fixture");
    }

    #[test]
    fn room_revision_store_atomically_replaces_previous_snapshot() {
        let path = room_revision_store_path("atomic-replace");
        let store = RoomRevisionStore {
            path: path.clone(),
            write_lock: Mutex::new(()),
        };
        let mut first = RoomRegistry::default();
        first.publish_track(
            &room("live_123"),
            track("publisher-1", "camera/main/video"),
            Uuid::new_v4(),
        );
        store
            .persist(&first.revisions())
            .expect("persist first registry");

        let mut second = RoomRegistry::default();
        let second_session = Uuid::new_v4();
        second.publish_track(
            &room("live_123"),
            track("publisher-2", "screen/main/video"),
            second_session,
        );
        second.publish_track(
            &room("live_123"),
            track("publisher-2", "microphone/main/audio"),
            second_session,
        );
        store
            .persist(&second.revisions())
            .expect("persist replacement registry");

        assert_eq!(
            RoomRevisionStore::load(&path).snapshot_with_revision(&room("live_123")),
            Some((2, Vec::new()))
        );
        assert!(!path.with_extension("json.tmp").exists());
        fs::remove_file(path).expect("remove snapshot fixture");
    }

    #[tokio::test]
    async fn room_revision_persistence_writes_latest_pending_snapshot() {
        let path = room_revision_store_path("async-latest");
        // Old v2 snapshots have no floor. Fill one to exercise the first
        // eviction, background flush and restart with the new format.
        let mut old = serde_json::json!({"version": 2, "rooms": []});
        for i in 0..crate::catalog::MAX_ROOMS {
            old["rooms"]
                .as_array_mut()
                .unwrap()
                .push(serde_json::json!({
                    "key": room(&format!("r-{i}")),
                    "revision": if i == 0 { 87 } else { 3 },
                }));
        }
        fs::write(&path, serde_json::to_vec(&old).unwrap()).unwrap();
        let (registry, persistence) = RoomRevisionPersistence::open(path.clone());
        let owner = Uuid::new_v4();
        for name in ["video", "audio"] {
            let mut guard = registry.write().unwrap();
            let event = Arc::make_mut(&mut guard)
                .publish_track(&room("live_123"), track("publisher-1", name), owner)
                .unwrap();
            assert!(event.revision > 87);
            persistence.enqueue();
        }
        let latest = registry.read().unwrap().revisions();
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            while !path.exists() || RoomRevisionStore::load(&path).revisions() != latest {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("persist coalesced revision updates");

        Arc::make_mut(&mut registry.write().unwrap()).remove_session_tracks(
            &room("live_123"),
            "publisher-1",
            owner,
        );
        let latest = registry.read().unwrap().revisions();
        persistence
            .shutdown_and_flush(latest.clone())
            .await
            .expect("flush latest registry snapshot");

        let mut restored = RoomRevisionStore::load(&path);
        assert_eq!(restored.revisions(), latest);
        assert_eq!(restored.room_count(), crate::catalog::MAX_ROOMS);
        assert_eq!(
            restored.snapshot_with_revision(&room("r-0")),
            Some((87, vec![]))
        );
        assert_eq!(
            restored.snapshot_with_revision(&room("r-1")),
            Some((3, vec![]))
        );
        let mut returning = track("publisher-1", "video");
        returning.namespace.room_id = "r-0".into();
        assert_eq!(
            restored
                .publish_track(&room("r-0"), returning, owner)
                .unwrap()
                .revision,
            88
        );
        assert_eq!(
            restored.snapshot_with_revision(&room("r-1")),
            Some((87, vec![]))
        );
        fs::remove_file(path).expect("remove snapshot fixture");
    }

    #[test]
    fn publisher_cleanup_revision_is_reflected_in_persisted_snapshot() {
        let path = room_revision_store_path("publisher-cleanup");
        let store = RoomRevisionStore {
            path: path.clone(),
            write_lock: Mutex::new(()),
        };
        let mut registry = RoomRegistry::default();
        let first_session = Uuid::new_v4();
        registry.publish_track(
            &room("live_123"),
            track("publisher-1", "camera/main/video"),
            first_session,
        );
        registry.publish_track(
            &room("live_123"),
            track("publisher-2", "screen/main/video"),
            Uuid::new_v4(),
        );
        store
            .persist(&registry.revisions())
            .expect("persist populated registry");

        registry.remove_session_tracks(&room("live_123"), "publisher-1", first_session);
        store
            .persist(&registry.revisions())
            .expect("persist publisher cleanup");

        assert_eq!(
            RoomRevisionStore::load(&path).snapshot_with_revision(&room("live_123")),
            Some((3, Vec::new()))
        );
        fs::remove_file(path).expect("remove snapshot fixture");
    }
}
