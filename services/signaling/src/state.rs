use crate::{
    adaptation::qoe_controller::QoeController,
    adaptation::relay_pressure_window::RelayPressureWindow, admin::admin_api::AdminConfig,
    catalog::catalog_service::CatalogService, events::RoomEventHub,
    relay::certificate_hash::RelayCertificateHash, relay::stats::RelayStatsService,
    session::auth::SessionCreationAuthConfig, session::session_registry::SessionRegistry,
    session::session_service::SessionService,
};
use std::sync::{Arc, Mutex, RwLock};
use tokio::sync::watch;

#[derive(Clone)]
pub(crate) struct AppState {
    pub(crate) session_service: Arc<SessionService>,
    pub(crate) media_certificate_hash: RelayCertificateHash,
    /// `Arc<RwLock<SessionRegistry>>` so concurrent WS frames on
    /// different sessions don't serialize behind a single
    /// `Mutex`. The hot read path (`connection_is_current`,
    /// `touch_session`) only needs a read lock for the HashMap
    /// structure; per-record mutations take a per-record
    /// interior-mutable lock on the `last_seen_at` field. The
    /// map lock itself is only taken for write when admitting,
    /// inserting, or removing sessions — which are infrequent
    /// relative to per-frame lookups.
    pub(crate) sessions: Arc<RwLock<SessionRegistry>>,
    pub(crate) events: Arc<RoomEventHub>,
    pub(crate) catalog: Arc<CatalogService>,
    pub(crate) qoe_controller: Arc<Mutex<QoeController>>,
    pub(crate) session_creation_auth: Option<SessionCreationAuthConfig>,
    pub(crate) admin: Option<AdminConfig>,
    pub(crate) relay_stats: Option<RelayStatsService>,
    pub(crate) relay_pressure_window: Arc<Mutex<RelayPressureWindow>>,
    pub(crate) shutdown: watch::Sender<bool>,
}
