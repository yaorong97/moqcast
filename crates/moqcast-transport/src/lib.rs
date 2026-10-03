//! MOQT wire codecs and the MoqCast media mapping for WebTransport/QUIC.
//!
//! [`moqt`] owns control messages and opaque object framing; [`media`] owns
//! application payloads and conversions. Network I/O lives in the endpoints.

pub mod media;
pub mod moqt;
mod transport;

// Preserve the existing root paths for media object consumers.
pub use media::{EncodedFrame, MediaObject};
pub use transport::*;
