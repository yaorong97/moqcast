//! Local application media records. No application payload wire encoding.
mod object;

/// MoqCast media cache durations in milliseconds.
pub mod cache_duration_ms {
    pub const AUDIO: u64 = 200;
    pub const VIDEO_DELTA: u64 = 350;
    /// Used for video keyframes and metadata.
    pub const DEFAULT: u64 = 1_000;
}

/// Keep only a small flight of unsent live datagrams. Quinn's 1 MiB default
/// can retain minutes of Opus during an outage; newer audio must evict it.
/// This byte bound is not a delivery deadline and still permits an MTU packet.
pub const LIVE_DATAGRAM_SEND_BUFFER_BYTES: usize = 2_048;

pub use object::{
    priority_from_moq, priority_to_moq, MediaObject, LOC_TIMESTAMP_PROPERTY,
    MOQCAST_DURATION_PROPERTY, MOQCAST_ENCODE_TIMESTAMP_PROPERTY, MOQCAST_SEND_TIMESTAMP_PROPERTY,
};
