//! Shared transport errors, endpoints, and request descriptions.

use moqcast_core::{Namespace, TrackName};
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum TransportError {
    #[error("unsupported transport: {0}")]
    UnsupportedTransport(String),
    #[error("session closed")]
    SessionClosed,
    #[error("protocol error: {0}")]
    Protocol(String),
    #[error("object payload too large: {0} bytes")]
    PayloadTooLarge(usize),
    #[error("track name too large: {0} bytes")]
    TrackNameTooLarge(usize),
    #[error("stream frame too large: {0} bytes")]
    FrameTooLarge(usize),
    #[error("incomplete stream frame")]
    IncompleteFrame,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransportKind {
    WebTransport,
    Quic,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransportEndpoint {
    pub kind: TransportKind,
    pub url: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublishRequest {
    pub namespace: Namespace,
    pub tracks: Vec<TrackDescriptor>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubscribeRequest {
    pub namespace: Namespace,
    pub track: TrackName,
    pub start_group: SubscribeStart,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubscribeStart {
    LatestGroup,
    NextGroup,
    Absolute { group_id: u64 },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrackDescriptor {
    pub name: TrackName,
}
