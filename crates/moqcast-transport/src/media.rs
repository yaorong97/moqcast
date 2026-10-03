//! MoqCast media payloads and their mapping onto MOQT delivery objects.
//!
//! `payload` owns encoded-frame-v3 bytes. `object` combines those application
//! fields with MOQT delivery metadata and maps semantic media priorities.
//! The MOQT wire codec does not interpret these media fields.

mod object;
mod payload;

pub use object::{priority_from_moq, priority_to_moq, EncodedFrame, MediaObject};
pub use payload::{decode_application_payload, encode_application_payload, ApplicationPayload};

#[cfg(test)]
mod tests;
