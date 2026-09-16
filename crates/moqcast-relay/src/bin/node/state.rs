use super::{RelayStats, SubscriberQueue};
use moqcast_core::{Namespace, TrackName};
use moqcast_relay::RelayCatalog;
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Instant,
};
use tokio::sync::Mutex;

#[derive(Default)]
pub(super) struct RelayState {
    pub(super) catalog: Mutex<RelayCatalog>,
    pub(super) subscribers: Mutex<HashMap<u64, SubscriberHandle>>,
    pub(super) next_subscriber_id: Mutex<u64>,
    /// A namespace may have one active publisher. Different rooms and
    /// publishers are independent and can ingest concurrently.
    pub(super) active_publisher_namespaces: Mutex<HashSet<String>>,
    pub(super) stats: Mutex<RelayStats>,
}

#[derive(Clone)]
pub(super) struct SubscriberHandle {
    pub(super) queue: Arc<SubscriberQueue>,
    pub(super) namespace: Namespace,
    pub(super) track: TrackName,
    pub(super) track_alias: u64,
    pub(super) connected_at: Instant,
}
