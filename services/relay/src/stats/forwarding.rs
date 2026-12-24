//! HTTP contract for the relay forwarding rules.
use crate::peer::{PeerManager, PeerSpec, PutOutcome, RuleError, RuleStatus};
use axum::{
    extract::{DefaultBodyLimit, Path, State},
    http::StatusCode,
    routing::get,
    Json, Router,
};
use serde::Serialize;
use std::sync::Arc;

#[derive(Debug, Serialize)]
struct ErrorBody {
    error: &'static str,
}

type ApiError = (StatusCode, Json<ErrorBody>);

fn api_error(code: StatusCode, error: &'static str) -> ApiError {
    (code, Json(ErrorBody { error }))
}

fn rule_error(error: RuleError) -> ApiError {
    match error {
        RuleError::Invalid(message) => api_error(StatusCode::BAD_REQUEST, message),
        RuleError::IdConflict => api_error(
            StatusCode::CONFLICT,
            "rule ID already exists with different configuration; delete it first",
        ),
        RuleError::DestinationConflict => api_error(
            StatusCode::CONFLICT,
            "a rule already forwards this track to that destination",
        ),
        RuleError::LimitReached => api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "forwarding rule limit reached",
        ),
    }
}

pub(crate) fn forwarding_router(manager: Arc<PeerManager>) -> Router {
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
    Json(manager.list().await)
}

async fn get_rule(
    State(manager): State<Arc<PeerManager>>,
    Path(id): Path<String>,
) -> Result<Json<RuleStatus>, ApiError> {
    manager
        .get(&id)
        .await
        .map(Json)
        .ok_or_else(|| api_error(StatusCode::NOT_FOUND, "forwarding rule not found"))
}

async fn put_rule(
    State(manager): State<Arc<PeerManager>>,
    Path(id): Path<String>,
    Json(spec): Json<PeerSpec>,
) -> Result<(StatusCode, Json<RuleStatus>), ApiError> {
    match manager.put(id, spec).await.map_err(rule_error)? {
        PutOutcome::Created(rule) => Ok((StatusCode::CREATED, Json(rule))),
        PutOutcome::Existing(rule) => Ok((StatusCode::OK, Json(rule))),
    }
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
    use serde_json::Value;
    use tower::ServiceExt;

    fn spec() -> Value {
        serde_json::json!({
            "direction": "pull",
            "endpoint": "https://127.0.0.1:1/moq",
            "namespace": {"tenant_id": "demo", "room_id": "room", "publisher_id": "camera"},
            "track": "video"
        })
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
        let app = forwarding_router(manager.clone());
        let rule = spec();
        let mut invalid_rules = Vec::new();
        for endpoint in [
            "http://relay/moq",
            "https://relay/moq?token=secret",
            "https://user:pass@relay/moq",
        ] {
            let mut invalid = rule.clone();
            invalid["endpoint"] = endpoint.into();
            invalid_rules.push(invalid);
        }
        let mut invalid = rule.clone();
        invalid["track"] = "".into();
        invalid_rules.push(invalid);
        let mut invalid = rule.clone();
        invalid["namespace"]["tenant_id"] = "bad/tenant".into();
        invalid_rules.push(invalid);
        for invalid in invalid_rules {
            let response =
                request(&app, "PUT", "/v1/forwarding/invalid", invalid.to_string()).await;
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        }
        assert_eq!(
            request(&app, "PUT", "/v1/forwarding/invalid", "{".into())
                .await
                .status(),
            StatusCode::BAD_REQUEST
        );
        let mut unknown = rule;
        unknown["tracks"] = serde_json::json!(["video"]);
        assert_eq!(
            request(&app, "PUT", "/v1/forwarding/invalid", unknown.to_string())
                .await
                .status(),
            StatusCode::UNPROCESSABLE_ENTITY
        );
        assert!(manager.list().await.is_empty());
    }

    #[tokio::test]
    async fn http_rules_are_idempotent_and_conflicts_are_rejected() {
        let manager = manager();
        let app = forwarding_router(manager.clone());
        let rule = spec();
        let body = rule.to_string();
        let path = "/v1/forwarding/video-rule";
        assert_eq!(
            request(&app, "PUT", path, body.clone()).await.status(),
            StatusCode::CREATED
        );
        assert_eq!(
            request(&app, "PUT", path, body.clone()).await.status(),
            StatusCode::OK
        );
        assert_eq!(
            request(&app, "PUT", "/v1/forwarding/duplicate", body.clone())
                .await
                .status(),
            StatusCode::CONFLICT
        );
        let mut changed = rule;
        changed["track"] = "audio".into();
        assert_eq!(
            request(&app, "PUT", path, changed.to_string())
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
        manager.delete("video-rule").await;
    }
}
