#[derive(Debug, Clone)]
pub(super) struct RelayLimits {
    pub(super) max_subscribers: usize,
    pub(super) max_tracks_per_namespace: usize,
    pub(super) max_fetch_requests_per_subscriber: usize,
}

impl Default for RelayLimits {
    fn default() -> Self {
        Self {
            max_subscribers: 4_096,
            max_tracks_per_namespace: 32,
            max_fetch_requests_per_subscriber: 64,
        }
    }
}
