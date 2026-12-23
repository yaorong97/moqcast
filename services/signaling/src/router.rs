use crate::{
    admin::{admin_overview, healthz, metrics, readyz},
    catalog::room_catalog,
    session::{create_session, delete_session},
    signaling::ws_handler,
    state::AppState,
};
use axum::{
    routing::{delete, get, post},
    Router,
};
use std::{sync::Arc, time::Duration};
use tower_http::trace::TraceLayer;

pub(crate) fn build_router(state: &AppState) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics))
        .route("/v1/session", post(create_session))
        .route("/v1/session/:session_id", delete(delete_session))
        .route("/v1/catalog", get(room_catalog))
        .route("/v1/ws", get(ws_handler).with_state(state.ws_state()))
        .route(
            "/v1/admin/overview",
            get(admin_overview).with_state(state.admin_api()),
        )
        .layer(axum::extract::DefaultBodyLimit::max(64 * 1024))
        .layer(axum::middleware::from_fn(request_deadline))
        .layer(TraceLayer::new_for_http())
        .layer(axum::Extension(Arc::clone(&state.catalog)))
        .layer(axum::Extension(state.session_api()))
        .with_state(state.observability())
}

async fn request_deadline(
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    match tokio::time::timeout(Duration::from_secs(15), next.run(request)).await {
        Ok(response) => response,
        Err(_) => (
            axum::http::StatusCode::REQUEST_TIMEOUT,
            [(axum::http::header::CONNECTION, "close")],
        )
            .into_response(),
    }
}
