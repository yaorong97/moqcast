use crate::{
    adaptation::qoe_controller::QoeController, admin::admin_api::AdminConfig,
    admin::relay_stats_service::RelayStatsService, catalog::catalog_service::CatalogService,
    session::auth::SessionCreationAuthConfig, session::session_registry::SessionRegistry,
    session::session_service::SessionService, signaling::event_hub::RoomEventHub,
};
use std::sync::{Arc, Mutex};
use tokio::sync::watch;

#[derive(Clone)]
pub(crate) struct AppState {
    pub(crate) session_service: Arc<SessionService>,
    pub(crate) sessions: Arc<Mutex<SessionRegistry>>,
    pub(crate) events: Arc<RoomEventHub>,
    pub(crate) catalog: Arc<CatalogService>,
    pub(crate) qoe_controller: Arc<Mutex<QoeController>>,
    pub(crate) session_creation_auth: Option<SessionCreationAuthConfig>,
    pub(crate) admin: Option<AdminConfig>,
    pub(crate) relay_stats: Option<RelayStatsService>,
    pub(crate) relay_pressure_enabled: bool,
    pub(crate) shutdown: watch::Sender<bool>,
}
