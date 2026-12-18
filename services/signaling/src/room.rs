use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub(crate) struct RoomKey {
    pub(crate) tenant_id: String,
    pub(crate) room_id: String,
}
