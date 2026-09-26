//! Platform-neutral native MoqCast client primitives.
//!
//! Platform shells own capture, encoding, decoding, rendering, and lifecycle.
//! This crate owns signaling session creation and the MOQT media protocol over
//! WebTransport, so Android and Linux do not duplicate it.

mod media;
mod session;
mod signaling;
mod transport;

pub use media::*;
pub use session::*;
pub use signaling::*;
pub use transport::{Publisher, Subscriber};

#[cfg(test)]
mod tests;
