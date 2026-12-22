use crate::room::RoomKey;
use moqcast_core::SessionRole;
use uuid::Uuid;

#[derive(Clone, Debug)]
pub(crate) struct AuthenticatedConnection {
    pub(crate) connection_id: Uuid,
    pub(crate) room: RoomKey,
    pub(crate) role: SessionRole,
    pub(crate) publisher_id: String,
    pub(crate) session_id: Uuid,
}
