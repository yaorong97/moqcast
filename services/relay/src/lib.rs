//! Shared Relay implementation used by the server and its load tools.
mod moqt;
mod state;

pub use moqt::{handle_moqt_connection, MoqtRelayState};
pub use state::RelayLimits;

#[cfg(feature = "bench")]
pub use moqt::bench;
