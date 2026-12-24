//! Own the forwarding rules and the lifetime of their bridge tasks.
use super::{
    bridge::{self, Progress, ProgressSnapshot},
    PeerSpec, RuleError,
};
use serde::Serialize;
use std::{collections::BTreeMap, net::SocketAddr, sync::Arc};
use tokio::task::JoinHandle;

const MAX_RULES: usize = 256;

fn loopback_addr(addr: SocketAddr) -> SocketAddr {
    match addr {
        SocketAddr::V4(mut value) => {
            if value.ip().is_unspecified() {
                value.set_ip(std::net::Ipv4Addr::LOCALHOST);
            }
            SocketAddr::V4(value)
        }
        SocketAddr::V6(mut value) => {
            if value.ip().is_unspecified() {
                value.set_ip(std::net::Ipv6Addr::LOCALHOST);
            }
            SocketAddr::V6(value)
        }
    }
}

pub(crate) enum PutOutcome {
    Created(RuleStatus),
    Existing(RuleStatus),
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct RuleStatus {
    id: String,
    #[serde(flatten)]
    spec: PeerSpec,
    #[serde(flatten)]
    progress: ProgressSnapshot,
}

struct Entry {
    spec: PeerSpec,
    progress: Arc<Progress>,
    task: JoinHandle<()>,
}

impl Entry {
    fn status(&self, id: &str) -> RuleStatus {
        RuleStatus {
            id: id.into(),
            spec: self.spec.clone(),
            progress: self.progress.snapshot(),
        }
    }
}

impl Drop for Entry {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(crate) struct PeerManager {
    local_endpoint: String,
    media_token_secret: Option<String>,
    entries: Arc<tokio::sync::Mutex<BTreeMap<String, Entry>>>,
}

impl PeerManager {
    pub(crate) fn new(local_addr: SocketAddr, media_token_secret: Option<String>) -> Self {
        Self {
            local_endpoint: format!("https://{}/moq", loopback_addr(local_addr)),
            media_token_secret: media_token_secret.filter(|s| !s.trim().is_empty()),
            entries: Arc::default(),
        }
    }

    pub(crate) async fn list(&self) -> Vec<RuleStatus> {
        self.entries
            .lock()
            .await
            .iter()
            .map(|(id, entry)| entry.status(id))
            .collect()
    }

    pub(crate) async fn get(&self, id: &str) -> Option<RuleStatus> {
        self.entries
            .lock()
            .await
            .get(id)
            .map(|entry| entry.status(id))
    }

    pub(crate) async fn put(
        &self,
        id: String,
        mut spec: PeerSpec,
    ) -> Result<PutOutcome, RuleError> {
        if id.is_empty()
            || id.len() > 128
            || !id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
        {
            return Err(RuleError::Invalid(
                "rule ID must contain 1..128 ASCII letters, digits, underscores or hyphens",
            ));
        }
        spec.validate_and_normalize()?;
        if spec.endpoint == self.local_endpoint {
            return Err(RuleError::Invalid(
                "cannot forward a track to the same relay endpoint",
            ));
        }
        let mut entries = self.entries.lock().await;
        if let Some(entry) = entries.get(&id) {
            if entry.spec == spec {
                return Ok(PutOutcome::Existing(entry.status(&id)));
            }
            return Err(RuleError::IdConflict);
        }
        if entries.values().any(|e| spec.conflicts(&e.spec)) {
            return Err(RuleError::DestinationConflict);
        }
        if entries.len() >= MAX_RULES {
            return Err(RuleError::LimitReached);
        }
        let progress = Arc::new(Progress::default());
        let task = tokio::spawn(bridge::run(
            spec.clone(),
            self.local_endpoint.clone(),
            self.media_token_secret.clone(),
            progress.clone(),
        ));
        let entry = Entry {
            spec,
            progress,
            task,
        };
        let status = entry.status(&id);
        entries.insert(id, entry);
        Ok(PutOutcome::Created(status))
    }

    pub(crate) async fn delete(&self, id: &str) {
        let mut entries = Arc::clone(&self.entries).lock_owned().await;
        let Some(mut entry) = entries.remove(id) else {
            return;
        };
        entry.task.abort();
        // Cleanup owns the lock until the old task exits, even if the
        // caller is cancelled. A replacement cannot overlap the old bridge.
        let cleanup = tokio::spawn(async move {
            let _ = (&mut entry.task).await;
            drop(entries);
        });
        if let Err(error) = cleanup.await {
            tracing::error!(%error, id, "forwarding rule cleanup failed");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::peer::Direction;
    use moqcast_core::{Namespace, RoomId, UserId};

    #[tokio::test]
    async fn concurrent_create_is_idempotent_and_delete_cancels_connecting_task() {
        let manager = PeerManager::new("127.0.0.1:4443".parse().unwrap(), None);
        let rule = PeerSpec {
            direction: Direction::Pull,
            endpoint: "https://127.0.0.1:1/moq".into(),
            namespace: Namespace {
                tenant_id: "demo".into(),
                room_id: RoomId("room".into()),
                publisher_id: UserId("camera".into()),
            },
            track: "video".into(),
        };
        let (first, second) = tokio::join!(
            manager.put("one".into(), rule.clone()),
            manager.put("one".into(), rule.clone())
        );
        assert!(matches!(
            (first.unwrap(), second.unwrap()),
            (PutOutcome::Created(_), PutOutcome::Existing(_))
                | (PutOutcome::Existing(_), PutOutcome::Created(_))
        ));
        let (abort, progress) = {
            let entries = manager.entries.lock().await;
            assert_eq!(entries.len(), 1);
            let entry = entries.get("one").unwrap();
            (entry.task.abort_handle(), entry.progress.clone())
        };
        assert!(matches!(
            manager.put("one".into(), rule.clone()).await.unwrap(),
            PutOutcome::Existing(_)
        ));
        assert!(Arc::ptr_eq(
            &progress,
            &manager.entries.lock().await["one"].progress
        ));
        manager.delete("one").await;
        assert!(abort.is_finished());
        assert!(manager.list().await.is_empty());
        assert!(matches!(
            manager.put("one".into(), rule).await.unwrap(),
            PutOutcome::Created(_)
        ));
        assert!(!Arc::ptr_eq(
            &progress,
            &manager.entries.lock().await["one"].progress
        ));
        manager.delete("one").await;
    }
}
