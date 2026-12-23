use crate::{
    adaptation::AdaptationService,
    admin::{
        admin_api::{AdminApi, AdminConfig},
        observability::Observability,
    },
    catalog::catalog_service::CatalogService,
    events::RoomEventHub,
    relay::certificate_hash::RelayCertificateHash,
    relay::stats::RelayStatsService,
    session::{auth::SessionCreationAuthConfig, session_api::SessionApi, SessionManager},
    signaling::ws_connection::WsState,
};
use std::sync::Arc;
use tokio::sync::watch;

#[derive(Clone)]
pub(crate) struct AppState {
    pub(crate) media_certificate_hash: RelayCertificateHash,
    pub(crate) sessions: Arc<SessionManager>,
    pub(crate) events: Arc<RoomEventHub>,
    pub(crate) catalog: Arc<CatalogService>,
    pub(crate) adaptation: Arc<AdaptationService>,
    pub(crate) session_creation_auth: Option<SessionCreationAuthConfig>,
    pub(crate) admin: Option<AdminConfig>,
    pub(crate) relay_stats: Option<RelayStatsService>,
    pub(crate) shutdown: watch::Sender<bool>,
}

impl AppState {
    pub(crate) fn session_api(&self) -> Arc<SessionApi> {
        Arc::new(SessionApi::new(
            Arc::clone(&self.sessions),
            self.media_certificate_hash.clone(),
            self.session_creation_auth.clone(),
            self.admin.as_ref().map(|admin| admin.secret.clone()),
        ))
    }

    pub(crate) fn admin_api(&self) -> Arc<AdminApi> {
        Arc::new(AdminApi {
            admin: self.admin.clone(),
            catalog: Arc::clone(&self.catalog),
            adaptation: Arc::clone(&self.adaptation),
            relay_stats: self.relay_stats.clone(),
        })
    }

    pub(crate) fn ws_state(&self) -> Arc<WsState> {
        Arc::new(WsState {
            sessions: Arc::clone(&self.sessions),
            catalog: Arc::clone(&self.catalog),
            adaptation: Arc::clone(&self.adaptation),
            events: Arc::clone(&self.events),
            shutdown: self.shutdown.clone(),
        })
    }

    pub(crate) fn observability(&self) -> Arc<Observability> {
        Arc::new(Observability {
            sessions: Arc::clone(&self.sessions),
            catalog: Arc::clone(&self.catalog),
            adaptation: Arc::clone(&self.adaptation),
            media_certificate_hash: self.media_certificate_hash.clone(),
            shutdown: self.shutdown.subscribe(),
        })
    }
}
