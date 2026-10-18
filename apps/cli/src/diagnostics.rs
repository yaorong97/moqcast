//! Diagnostics shared by the publish/watch applications.

use std::time::{SystemTime, UNIX_EPOCH};

const DEBUG_PREFIX_LEN: usize = 12;

pub fn hex_prefix(bytes: &[u8]) -> String {
    bytes
        .iter()
        .take(DEBUG_PREFIX_LEN)
        .map(|byte| format!("{byte:02x}"))
        .collect::<Vec<_>>()
        .join(" ")
}

pub fn capture_latency_ms(capture_timestamp_us: u64) -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|now| now.as_micros() as u64)
        .unwrap_or(capture_timestamp_us)
        .saturating_sub(capture_timestamp_us)
        / 1_000
}
