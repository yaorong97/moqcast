//! Platform-neutral native MoqCast client primitives.
//!
//! Platform shells own capture, encoding, decoding, rendering, and lifecycle.
//! This crate owns signaling session creation and the MOQT media protocol over
//! WebTransport, so Android and Linux do not duplicate it.

mod audio_payload;
mod jitter;
mod media;
mod publisher_metrics;
mod reconnect;
mod sender;
mod session;
mod signaling;
mod transport;

pub use audio_payload::*;
pub use jitter::*;
pub use media::*;
pub use publisher_metrics::*;
pub use reconnect::*;
pub use sender::*;
pub use session::*;
pub use signaling::*;
pub use transport::{Publisher, Subscriber, SubscriberEvent};
