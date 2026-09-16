use super::{
    AdminConfig, QoeController, RegistryStore, RelayPressureConfig, RoomRegistry,
    SessionCreationAuth, SessionRegistry, SignalingEnvelope,
};
use moqcast_signaling::SessionService;
use std::sync::{Arc, Mutex};
use tokio::sync::broadcast;

#[derive(Clone)]
pub(super) struct AppState {
    pub(super) session_service: Arc<SessionService>,
    pub(super) sessions: Arc<Mutex<SessionRegistry>>,
    pub(super) events: broadcast::Sender<SignalingEnvelope>,
    pub(super) rooms: Arc<Mutex<RoomRegistry>>,
    pub(super) registry_store: Option<Arc<RegistryStore>>,
    pub(super) qoe_controller: Arc<Mutex<QoeController>>,
    pub(super) session_creation_auth: Option<SessionCreationAuth>,
    pub(super) admin: Option<AdminConfig>,
    pub(super) relay_pressure: Option<RelayPressureConfig>,
}
