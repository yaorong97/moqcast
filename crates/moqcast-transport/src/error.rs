//! Errors from the application media adapters.

use thiserror::Error;

#[derive(Debug, Error)]
pub enum TransportError {
    #[error("protocol error: {0}")]
    Protocol(String),
}
