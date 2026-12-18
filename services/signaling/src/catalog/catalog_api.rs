use crate::{catalog::catalog_service::CatalogService, room::RoomKey};
use axum::{
    extract::{Extension, Query},
    http::StatusCode,
    Json,
};
use moqcast_core::{is_valid_namespace_component, protocol::RoomSnapshot};
use serde::Deserialize;
use std::sync::Arc;

#[derive(Debug, Deserialize)]
pub(crate) struct CatalogQuery {
    pub(crate) tenant_id: String,
    pub(crate) room_id: String,
}

/// Returns the room catalog before a subscriber session is created.
pub(crate) async fn room_catalog(
    Extension(catalog): Extension<Arc<CatalogService>>,
    Query(query): Query<CatalogQuery>,
) -> Result<Json<RoomSnapshot>, StatusCode> {
    if !is_valid_namespace_component(&query.tenant_id)
        || !is_valid_namespace_component(&query.room_id)
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    let room = RoomKey {
        tenant_id: query.tenant_id,
        room_id: query.room_id,
    };
    let (revision, tracks) = catalog
        .snapshot_with_revision(&room)
        .unwrap_or((0, Vec::new()));
    Ok(Json(RoomSnapshot { revision, tracks }))
}
