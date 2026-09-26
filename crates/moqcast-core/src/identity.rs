use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
pub struct RoomId(pub String);

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
pub struct UserId(pub String);

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
pub struct TrackName(pub String);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Namespace {
    pub tenant_id: String,
    pub room_id: RoomId,
    pub publisher_id: UserId,
}

impl Namespace {
    /// MoqCast's fixed structured namespace shape.
    pub fn as_moq_path(&self) -> String {
        format!(
            "tenant/{}/room/{}/publisher/{}",
            self.tenant_id, self.room_id.0, self.publisher_id.0
        )
    }
}
