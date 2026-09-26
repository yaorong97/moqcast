//! Versioned JSON contracts shared by servers and generated web bindings.

mod catalog;
mod relay_stats;
mod signaling;
mod telemetry;

pub use crate::PROTOCOL_SCHEMA_VERSION;
pub use catalog::*;
pub use relay_stats::*;
pub use signaling::*;
pub use telemetry::*;

pub type SessionRequest = crate::CreateSessionRequest;
pub type SessionResponse = crate::CreateSessionResponse;
