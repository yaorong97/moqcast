//! Shared Relay implementation used by the server and its load tools.
mod standard;
mod state;

pub use standard::{handle_standard_connection, StandardRelayState};
pub use state::RelayLimits;

#[cfg(feature = "bench")]
pub use standard::bench;
