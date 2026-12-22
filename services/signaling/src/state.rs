use crate::{
    adaptation::qoe_controller::QoeController,
    adaptation::relay_pressure_window::RelayPressureWindow,
    admin::admin_api::AdminConfig,
    catalog::catalog_service::CatalogService,
    events::RoomEventHub,
    relay::certificate_hash::RelayCertificateHash,
    relay::stats::RelayStatsService,
    session::{auth::SessionCreationAuthConfig, SessionManager},
};
use std::sync::{Arc, Mutex};
use tokio::sync::watch;

#[derive(Clone)]
pub(crate) struct AppState {
    pub(crate) media_certificate_hash: RelayCertificateHash,
    pub(crate) sessions: Arc<SessionManager>,
    pub(crate) events: Arc<RoomEventHub>,
    pub(crate) catalog: Arc<CatalogService>,
    pub(crate) qoe_controller: Arc<Mutex<QoeController>>,
    pub(crate) session_creation_auth: Option<SessionCreationAuthConfig>,
    pub(crate) admin: Option<AdminConfig>,
    pub(crate) relay_stats: Option<RelayStatsService>,
    pub(crate) relay_pressure_window: Arc<Mutex<RelayPressureWindow>>,
    pub(crate) shutdown: watch::Sender<bool>,
}
