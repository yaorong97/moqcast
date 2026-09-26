use super::{
    admin_api::AdminConfig, auth::SessionCreationAuth, event_hub::RoomEventHub,
    qoe_controller::QoeController, registry_persistence::RegistryPersistence,
    relay_stats_client::RelayStatsService, room_registry::RoomRegistry,
    session_registry::SessionRegistry, session_service::SessionService,
};
use std::sync::{Arc, Mutex};
use tokio::sync::watch;

#[derive(Clone)]
pub(super) struct AppState {
    pub(super) session_service: Arc<SessionService>,
    pub(super) sessions: Arc<Mutex<SessionRegistry>>,
    pub(super) events: Arc<RoomEventHub>,
    pub(super) rooms: Arc<Mutex<RoomRegistry>>,
    pub(super) registry_persistence: Option<RegistryPersistence>,
    pub(super) qoe_controller: Arc<Mutex<QoeController>>,
    pub(super) session_creation_auth: Option<SessionCreationAuth>,
    pub(super) admin: Option<AdminConfig>,
    pub(super) relay_stats: Option<RelayStatsService>,
    pub(super) relay_pressure_enabled: bool,
    pub(super) shutdown: watch::Sender<bool>,
}

impl AppState {
    pub(super) fn persist_room_registry(&self) {
        let Some(persistence) = self.registry_persistence.as_ref() else {
            return;
        };
        let snapshot = match self.rooms.lock() {
            Ok(registry) => registry.clone(),
            Err(_) => {
                tracing::warn!("room registry lock poisoned; skipping snapshot write");
                return;
            }
        };
        persistence.enqueue(snapshot);
    }
}
