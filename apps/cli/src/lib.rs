//! Shared configuration and media helpers for the native publish/watch CLIs.

pub mod config;
pub mod diagnostics;
#[cfg(any(target_os = "linux", all(target_os = "macos", target_arch = "aarch64")))]
pub mod gst_elements;
pub mod platform;
