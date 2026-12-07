//! Shared Rust infrastructure for MoqCast clients and servers.
//!
//! This crate contains general-purpose components without MOQT or media-domain
//! behavior. It must not depend on MoqCast protocol crates or applications.

pub mod logging;

#[cfg(feature = "http-server")]
pub mod http_server;
pub mod rate_limit;

#[cfg(feature = "shutdown")]
pub mod shutdown;

#[cfg(feature = "server-config")]
pub mod server_config;
