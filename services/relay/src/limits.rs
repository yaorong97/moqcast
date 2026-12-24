/// Default process-wide cap on distinct tracks the relay will hold
/// in the registry at one time. Tracked separately from
/// `max_tracks_per_namespace` so a large flat roster of rooms can
/// still be served (within `max_tracks`) without each namespace
/// hitting its own per-namespace cap.
pub const DEFAULT_MAX_TRACKS: usize = 256;

#[derive(Debug, Clone)]
pub struct RelayLimits {
    pub max_subscribers: usize,
    pub max_tracks_per_namespace: usize,
    pub max_fetch_requests_per_subscriber: usize,
    /// Process-wide cap on distinct tracks held by the relay.
    /// When exceeded, the registry evicts an idle (no owner, no
    /// subscribers) track to make room. Defaults to
    /// [`DEFAULT_MAX_TRACKS`].
    pub max_tracks: usize,
}

impl Default for RelayLimits {
    fn default() -> Self {
        Self {
            max_subscribers: 4_096,
            max_tracks_per_namespace: 32,
            max_fetch_requests_per_subscriber: 64,
            max_tracks: DEFAULT_MAX_TRACKS,
        }
    }
}
