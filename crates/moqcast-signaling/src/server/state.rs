use super::{
    admin_api::AdminConfig, auth::SessionCreationAuthConfig, catalog_service::CatalogService,
    event_hub::RoomEventHub, qoe_controller::QoeController, relay_stats_service::RelayStatsService,
    session_registry::SessionRegistry, session_service::SessionService,
};
use std::sync::{Arc, Mutex};
use tokio::sync::watch;

#[derive(Clone)]
pub(super) struct AppState {
    pub(super) session_service: Arc<SessionService>,
    pub(super) sessions: Arc<Mutex<SessionRegistry>>,
    pub(super) events: Arc<RoomEventHub>,
    pub(super) catalog: Arc<CatalogService>,
    pub(super) qoe_controller: Arc<Mutex<QoeController>>,
    pub(super) session_creation_auth: Option<SessionCreationAuthConfig>,
    pub(super) admin: Option<AdminConfig>,
    pub(super) relay_stats: Option<RelayStatsService>,
    pub(super) relay_pressure_enabled: bool,
    pub(super) shutdown: watch::Sender<bool>,
}
