use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

pub const MOQ_DRAFT_VERSION: &str = "draft-18";
/// Capability value used by clients carrying encoded media objects.
pub const ENCODED_FRAME_OBJECT_FORMAT: &str = "encoded-frame-v3";
/// The only application media mapping this workspace currently supports.
pub const CURRENT_MEDIA_PROTOCOL_CAPABILITY: &str = "moqt";

/// Application media mapping selected during session negotiation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MediaProtocolVersion {
    Moqt,
}

impl MediaProtocolVersion {
    pub const fn capability(self) -> &'static str {
        match self {
            Self::Moqt => CURRENT_MEDIA_PROTOCOL_CAPABILITY,
        }
    }
}

pub const CURRENT_MEDIA_PROTOCOL: MediaProtocolVersion = MediaProtocolVersion::Moqt;
pub const PROTOCOL_SCHEMA_VERSION: u16 = 1;
pub const MAX_NAMESPACE_COMPONENT_LENGTH: usize = 256;

pub fn is_valid_namespace_component(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_NAMESPACE_COMPONENT_LENGTH
        && value.chars().all(|character| {
            character.is_ascii_alphanumeric() || matches!(character, '.' | '_' | '-' | ':' | '@')
        })
}
