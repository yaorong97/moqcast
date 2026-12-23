//! Synchronous track operations. Only this module can acquire the registry
//! guard through the session, and handlers receive owned results before I/O.
use super::{
    lock_state,
    storage::{Event, FetchSnapshot, Key, Registry, Stored, TrackCounters, TrackMetadata},
    MoqtRelayState, Session, StateUnavailable,
};
use moqcast_core::protocol::RelayStatsResponse;
use moqcast_transport::moqt as wire;
use std::sync::{Arc, MutexGuard};
use tokio::sync::{futures::OwnedNotified, mpsc, Notify};
use uuid::Uuid;

#[derive(Debug)]
pub(super) enum TrackError {
    Rejected(u64),
    State(StateUnavailable),
}

impl From<StateUnavailable> for TrackError {
    fn from(error: StateUnavailable) -> Self {
        Self::State(error)
    }
}

impl MoqtRelayState {
    fn lock_registry(&self) -> Result<MutexGuard<'_, Registry>, StateUnavailable> {
        lock_state(&self.inner, "track registry")
    }

    pub fn snapshot(&self) -> anyhow::Result<RelayStatsResponse> {
        let registry = self.lock_registry()?;
        let mut result = self.counters().clone();
        result.schema_version = moqcast_core::PROTOCOL_SCHEMA_VERSION;
        result.active_publishers = registry.active_publishers();
        result.active_subscribers = registry.active_subscribers();
        result.track_stats = registry.track_stats();
        result.subscriber_stats = registry.subscriber_stats();
        result.replay_groups = registry.replay_groups();

        // Relay totals survive the eviction of individual tracks.
        let sums = registry.aggregate_sums();
        result.total_enqueued_fanout_objects = sums.total_enqueued_fanout_objects;
        result.subscriber_queue_dropped_delta = sums.subscriber_queue_dropped_delta;
        result.subscriber_queue_dropped_non_delta = sums.subscriber_queue_dropped_non_delta;
        result.slow_subscribers = sums.slow_subscribers;
        result.slow_subscriber_disconnects = sums.slow_subscriber_disconnects;
        result.dropped_subscribers = sums.dropped_subscribers;
        Ok(result)
    }
}

impl Session {
    fn lock_tracks(&self) -> Result<MutexGuard<'_, Registry>, StateUnavailable> {
        self.state
            .lock_registry()
            .inspect_err(|error| self.close_unavailable(error))
    }

    pub(super) fn register_publication(
        &self,
        key: &Key,
        generation: Uuid,
        properties: &[wire::Property],
        largest: Option<wire::Location>,
    ) -> Result<(), TrackError> {
        self.lock_tracks()?
            .register_publication(key, generation, properties, largest, &self.state.limits)
            .map_err(TrackError::Rejected)
    }

    pub(super) fn finish_publication(
        &self,
        key: &Key,
        stream_count: u64,
    ) -> Result<(), StateUnavailable> {
        self.lock_tracks()?.finish_publication(key, stream_count);
        Ok(())
    }

    pub(super) fn publication_waiter(
        &self,
        key: &Key,
        generation: Uuid,
    ) -> Result<Option<OwnedNotified>, StateUnavailable> {
        Ok(self.lock_tracks()?.publication_waiter(key, generation))
    }

    pub(super) fn unregister_publication(&self, key: &Key, generation: Uuid) {
        if let Ok(mut registry) = self.lock_tracks() {
            registry.unregister_publication(key, generation);
        }
    }

    pub(super) fn notify_track(&self, key: &Key) -> Result<(), StateUnavailable> {
        self.lock_tracks()?.notify_track(key);
        Ok(())
    }

    pub(super) fn open_stream(
        &self,
        key: &Key,
        generation: Uuid,
        group: u64,
        subgroup: u64,
    ) -> anyhow::Result<()> {
        self.lock_tracks()?
            .open_stream(key, generation, group, subgroup)
    }

    pub(super) fn finish_stream(
        &self,
        key: &Key,
        generation: Uuid,
        group: u64,
        subgroup: u64,
    ) -> Result<(), StateUnavailable> {
        self.lock_tracks()?
            .finish_stream(key, generation, group, subgroup);
        Ok(())
    }

    pub(super) fn reset_stream(&self, key: &Key, generation: Uuid, group: u64, subgroup: u64) {
        if let Ok(mut registry) = self.lock_tracks() {
            registry.reset_stream(key, generation, group, subgroup);
        }
    }

    pub(super) fn ingest_object(
        &self,
        key: &Key,
        generation: Uuid,
        mut stored: Stored,
        inherit_priority: bool,
    ) -> anyhow::Result<()> {
        let datagram = stored.datagram.is_some();
        let payload_bytes = stored.object.payload.len() as u64;
        {
            let mut registry = self.lock_tracks()?;
            // The alias may retire between decoding a datagram and acquiring the lock.
            if datagram && !registry.owns_publication(key, generation) {
                return Ok(());
            }
            if inherit_priority {
                stored.object.priority = registry.publisher_priority(key)?;
            }
            if !registry.ingest(key, generation, Arc::new(stored))? {
                return Ok(());
            }
        }
        let mut stats = self.state.counters();
        stats.ingested_objects += 1;
        stats.ingested_bytes += payload_bytes;
        if datagram {
            stats.ingested_datagram_objects += 1;
            stats.ingested_datagram_bytes += payload_bytes;
        }
        Ok(())
    }

    pub(super) fn track_notify(&self, key: &Key) -> Result<Option<Arc<Notify>>, StateUnavailable> {
        Ok(self.lock_tracks()?.track_notify(key))
    }

    pub(super) fn subscribe_track(
        &self,
        key: &Key,
        request: u64,
    ) -> Result<(mpsc::Receiver<Event>, TrackMetadata, Arc<TrackCounters>), TrackError> {
        self.lock_tracks()?
            .subscribe(key, self.id, request, self.state.limits.max_subscribers)
            .map_err(TrackError::Rejected)
    }

    pub(super) fn unsubscribe_track(&self, key: &Key, request: u64) {
        if let Ok(mut registry) = self.lock_tracks() {
            registry.unsubscribe(key, self.id, request);
        }
    }

    pub(super) fn largest_location(
        &self,
        key: &Key,
    ) -> Result<Option<wire::Location>, StateUnavailable> {
        Ok(self.lock_tracks()?.largest_location(key))
    }

    pub(super) fn fetch_snapshot(
        &self,
        key: &Key,
        start: wire::Location,
        end: wire::Location,
    ) -> Result<FetchSnapshot, TrackError> {
        self.lock_tracks()?
            .fetch_snapshot(key, start, end)
            .map_err(TrackError::Rejected)
    }
}
