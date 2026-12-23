//! Runtime forwarding rules. Signaling owns placement; the Relay owns tasks.
use super::{loopback_addr, run};
use axum::{
    extract::{DefaultBodyLimit, Path, State},
    http::StatusCode,
    routing::get,
    Json, Router,
};
use moqcast_core::{is_valid_namespace_component, Namespace};
use reqwest::Url;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    net::SocketAddr,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};
use tokio::task::JoinHandle;

const MAX_RULES: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Direction {
    Pull,
    Push,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PeerSpec {
    pub direction: Direction,
    pub endpoint: String,
    pub namespace: Namespace,
    pub track: String,
}

impl PeerSpec {
    fn validate(&mut self) -> Result<(), ApiError> {
        let url = Url::parse(&self.endpoint).map_err(|_| bad_request("invalid endpoint URL"))?;
        if url.scheme() != "https"
            || url.host_str().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(bad_request(
                "endpoint must be an HTTPS URL without credentials, query or fragment",
            ));
        }
        if !is_valid_namespace_component(&self.namespace.tenant_id)
            || !is_valid_namespace_component(&self.namespace.room_id.0)
            || !is_valid_namespace_component(&self.namespace.publisher_id.0)
            || self.track.is_empty()
            || self.track.len() > 256
        {
            return Err(bad_request("invalid namespace or track (1..256 bytes)"));
        }
        self.endpoint = url.to_string();
        Ok(())
    }

    fn conflicts(&self, other: &Self) -> bool {
        self.namespace == other.namespace && self.track == other.track
            && self.direction == other.direction
            // A pulled track has one local owner, irrespective of upstream.
            && (self.direction == Direction::Pull || self.endpoint == other.endpoint)
    }
}

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum Phase {
    Connecting,
    Forwarding,
    Retrying,
}

#[derive(Debug, Clone, Serialize)]
pub(super) struct Progress {
    pub state: Phase,
    pub attempts: u64,
    pub forwarded_objects: u64,
    pub last_error: Option<String>,
}

impl Default for Progress {
    fn default() -> Self {
        Self {
            state: Phase::Connecting,
            attempts: 0,
            forwarded_objects: 0,
            last_error: None,
        }
    }
}

pub(super) fn lock_progress(progress: &Mutex<Progress>) -> MutexGuard<'_, Progress> {
    // Progress is only for reporting. A partial update does not affect
    // rule ownership or the forwarding task's retry decisions.
    progress.lock().unwrap_or_else(PoisonError::into_inner)
}

#[derive(Debug, Clone, Serialize)]
struct RuleStatus {
    id: String,
    #[serde(flatten)]
    spec: PeerSpec,
    #[serde(flatten)]
    progress: Progress,
}

struct Entry {
    spec: PeerSpec,
    progress: Arc<Mutex<Progress>>,
    task: JoinHandle<()>,
}
impl Entry {
    fn status(&self, id: &str) -> RuleStatus {
        RuleStatus {
            id: id.into(),
            spec: self.spec.clone(),
            progress: lock_progress(&self.progress).clone(),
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

    async fn put(
        &self,
        id: String,
        mut spec: PeerSpec,
    ) -> Result<(StatusCode, Json<RuleStatus>), ApiError> {
        if id.is_empty()
            || id.len() > 128
            || !id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
        {
            return Err(bad_request(
                "rule ID must contain 1..128 ASCII letters, digits, underscores or hyphens",
            ));
        }
        spec.validate()?;
        if spec.endpoint == self.local_endpoint {
            return Err(bad_request(
                "cannot forward a track to the same relay endpoint",
            ));
        }
        let mut entries = self.entries.lock().await;
        if let Some(entry) = entries.get(&id) {
            if entry.spec == spec {
                return Ok((StatusCode::OK, Json(entry.status(&id))));
            }
            return Err(api_error(
                StatusCode::CONFLICT,
                "rule ID already exists with different configuration; delete it first",
            ));
        }
        if entries.values().any(|e| spec.conflicts(&e.spec)) {
            return Err(api_error(
                StatusCode::CONFLICT,
                "a rule already forwards this track to that destination",
            ));
        }
        if entries.len() >= MAX_RULES {
            return Err(api_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "forwarding rule limit reached",
            ));
        }
        let progress = Arc::new(Mutex::new(Progress::default()));
        let task = tokio::spawn(run(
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
        Ok((StatusCode::CREATED, Json(status)))
    }

    async fn delete(&self, id: &str) {
        let mut entries = Arc::clone(&self.entries).lock_owned().await;
        let Some(mut entry) = entries.remove(id) else {
            return;
        };
        entry.task.abort();
        // Cleanup owns the lock until the old task exits, even if the HTTP
        // request is cancelled. A replacement cannot overlap the old bridge.
        let cleanup = tokio::spawn(async move {
            let _ = (&mut entry.task).await;
            drop(entries);
        });
        if let Err(error) = cleanup.await {
            tracing::error!(%error, id, "forwarding rule cleanup failed");
        }
    }
}

#[derive(Debug, Serialize)]
struct ErrorBody {
    error: &'static str,
}
type ApiError = (StatusCode, Json<ErrorBody>);
fn api_error(code: StatusCode, error: &'static str) -> ApiError {
    (code, Json(ErrorBody { error }))
}

fn bad_request(error: &'static str) -> ApiError {
    api_error(StatusCode::BAD_REQUEST, error)
}

pub(crate) fn router(manager: Arc<PeerManager>) -> Router {
    Router::new()
        .route("/v1/forwarding", get(list))
        .route(
            "/v1/forwarding/:id",
            get(get_rule).put(put_rule).delete(delete_rule),
        )
        .layer(DefaultBodyLimit::max(16 * 1024))
        .with_state(manager)
}

async fn list(State(manager): State<Arc<PeerManager>>) -> Json<Vec<RuleStatus>> {
    Json(
        manager
            .entries
            .lock()
            .await
            .iter()
            .map(|(id, e)| e.status(id))
            .collect(),
    )
}

async fn get_rule(
    State(manager): State<Arc<PeerManager>>,
    Path(id): Path<String>,
) -> Result<Json<RuleStatus>, ApiError> {
    manager
        .entries
        .lock()
        .await
        .get(&id)
        .map(|e| Json(e.status(&id)))
        .ok_or_else(|| api_error(StatusCode::NOT_FOUND, "forwarding rule not found"))
}

async fn put_rule(
    State(manager): State<Arc<PeerManager>>,
    Path(id): Path<String>,
    Json(spec): Json<PeerSpec>,
) -> Result<(StatusCode, Json<RuleStatus>), ApiError> {
    manager.put(id, spec).await
}

async fn delete_rule(
    State(manager): State<Arc<PeerManager>>,
    Path(id): Path<String>,
) -> StatusCode {
    manager.delete(&id).await;
    StatusCode::NO_CONTENT
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::{to_bytes, Body},
        http::Request,
        response::Response,
    };
    use moqcast_core::{RoomId, UserId};
    use serde_json::Value;
    use tower::ServiceExt;

    fn spec() -> PeerSpec {
        PeerSpec {
            direction: Direction::Pull,
            endpoint: "https://127.0.0.1:1/moq".into(),
            namespace: Namespace {
                tenant_id: "demo".into(),
                room_id: RoomId("room".into()),
                publisher_id: UserId("camera".into()),
            },
            track: "video".into(),
        }
    }

    fn manager() -> Arc<PeerManager> {
        Arc::new(PeerManager::new("127.0.0.1:4443".parse().unwrap(), None))
    }

    async fn request(app: &Router, method: &str, path: &str, body: String) -> Response {
        app.clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(path)
                    .header("content-type", "application/json")
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap()
    }

    async fn json(response: Response) -> Value {
        let bytes = to_bytes(response.into_body(), 16 * 1024).await.unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    #[tokio::test]
    async fn http_rejects_invalid_rules_and_malformed_json() {
        let manager = manager();
        let app = router(manager.clone());
        let rule = spec();
        let mut invalid_rules = Vec::new();
        for endpoint in [
            "http://relay/moq",
            "https://relay/moq?token=secret",
            "https://user:pass@relay/moq",
        ] {
            let mut invalid = rule.clone();
            invalid.endpoint = endpoint.into();
            invalid_rules.push(invalid);
        }
        let mut invalid = rule.clone();
        invalid.track.clear();
        invalid_rules.push(invalid);
        let mut invalid = rule.clone();
        invalid.namespace.tenant_id = "bad/tenant".into();
        invalid_rules.push(invalid);
        for invalid in invalid_rules {
            let response = request(
                &app,
                "PUT",
                "/v1/forwarding/invalid",
                serde_json::to_string(&invalid).unwrap(),
            )
            .await;
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        }
        assert_eq!(
            request(&app, "PUT", "/v1/forwarding/invalid", "{".into())
                .await
                .status(),
            StatusCode::BAD_REQUEST
        );
        let mut unknown = serde_json::to_value(&rule).unwrap();
        unknown["tracks"] = serde_json::json!(["video"]);
        assert_eq!(
            request(&app, "PUT", "/v1/forwarding/invalid", unknown.to_string())
                .await
                .status(),
            StatusCode::UNPROCESSABLE_ENTITY
        );
        assert!(manager.entries.lock().await.is_empty());
    }

    #[tokio::test]
    async fn http_rules_are_idempotent_and_conflicts_are_rejected() {
        let manager = manager();
        let app = router(manager.clone());
        let rule = spec();
        let body = serde_json::to_string(&rule).unwrap();
        let path = "/v1/forwarding/video-rule";
        assert_eq!(
            request(&app, "PUT", path, body.clone()).await.status(),
            StatusCode::CREATED
        );
        let progress = manager
            .entries
            .lock()
            .await
            .get("video-rule")
            .unwrap()
            .progress
            .clone();
        assert_eq!(
            request(&app, "PUT", path, body.clone()).await.status(),
            StatusCode::OK
        );
        assert!(Arc::ptr_eq(
            &progress,
            &manager
                .entries
                .lock()
                .await
                .get("video-rule")
                .unwrap()
                .progress
        ));
        assert_eq!(
            request(&app, "PUT", "/v1/forwarding/duplicate", body.clone())
                .await
                .status(),
            StatusCode::CONFLICT
        );
        let mut changed = rule;
        changed.track = "audio".into();
        assert_eq!(
            request(&app, "PUT", path, serde_json::to_string(&changed).unwrap())
                .await
                .status(),
            StatusCode::CONFLICT
        );
        let response = request(&app, "GET", path, String::new()).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(json(response).await["track"], "video");
        let response = request(&app, "GET", "/v1/forwarding", String::new()).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(json(response).await.as_array().unwrap().len(), 1);
        for _ in 0..2 {
            assert_eq!(
                request(&app, "DELETE", path, String::new()).await.status(),
                StatusCode::NO_CONTENT
            );
        }
        assert_eq!(
            request(&app, "GET", path, String::new()).await.status(),
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            request(&app, "PUT", path, body).await.status(),
            StatusCode::CREATED
        );
        assert!(!Arc::ptr_eq(
            &progress,
            &manager
                .entries
                .lock()
                .await
                .get("video-rule")
                .unwrap()
                .progress
        ));
        manager.delete("video-rule").await;
    }

    #[tokio::test]
    async fn concurrent_create_is_idempotent_and_delete_cancels_connecting_task() {
        let manager = manager();
        let rule = spec();
        let (first, second) = tokio::join!(
            manager.put("one".into(), rule.clone()),
            manager.put("one".into(), rule)
        );
        assert_eq!(first.unwrap().0, StatusCode::CREATED);
        assert_eq!(second.unwrap().0, StatusCode::OK);
        let abort = {
            let entries = manager.entries.lock().await;
            assert_eq!(entries.len(), 1);
            entries.get("one").unwrap().task.abort_handle()
        };
        manager.delete("one").await;
        assert!(abort.is_finished());
        assert!(manager.entries.lock().await.is_empty());
    }
}
