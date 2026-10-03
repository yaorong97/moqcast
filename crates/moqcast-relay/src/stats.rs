//! Relay counters and snapshots, independent of the HTTP presentation layer.

mod http;
pub(super) use http::start_stats_server;

use crate::{replay_cache::ReplayGroupStats, state::RelayState};
pub(super) use moqcast_core::protocol::RelayTrackStats;
use moqcast_core::{
    protocol::{RelayReplayGroupStats, RelayStatsResponse, RelaySubscriberStats},
    Namespace, TrackName,
};
use std::collections::HashMap;

#[derive(Default, Clone, serde::Serialize)]
pub(super) struct RelayStats {
    pub(super) publisher_connections: u64,
    pub(super) subscriber_connections: u64,
    pub(super) active_publishers: u64,
    pub(super) active_subscribers: u64,
    pub(super) ingested_objects: u64,
    pub(super) ingested_bytes: u64,
    pub(super) fanout_objects: u64,
    pub(super) fanout_bytes: u64,
    pub(super) replay_objects: u64,
    pub(super) replay_bytes: u64,
    pub(super) dropped_subscribers: u64,
    pub(super) queued_fanout_objects: u64,
    pub(super) subscriber_queue_dropped_delta: u64,
    pub(super) subscriber_queue_dropped_non_delta: u64,
    pub(super) slow_subscribers: u64,
    pub(super) slow_subscriber_disconnects: u64,
    pub(super) ingested_datagram_objects: u64,
    pub(super) ingested_datagram_bytes: u64,
    pub(super) fanout_datagram_objects: u64,
    pub(super) fanout_datagram_send_failures: u64,
    pub(super) fanout_stream_objects: u64,
    pub(super) tracks: HashMap<String, RelayTrackStats>,
}

impl RelayStats {
    pub(super) fn record_ingest(&mut self, namespace: &Namespace, track: &TrackName, bytes: u64) {
        self.ingested_objects = self.ingested_objects.saturating_add(1);
        self.ingested_bytes = self.ingested_bytes.saturating_add(bytes);
        let track = self.track_mut(namespace, track);
        track.ingested_objects = track.ingested_objects.saturating_add(1);
        track.ingested_bytes = track.ingested_bytes.saturating_add(bytes);
    }

    pub(super) fn record_datagram_ingest(
        &mut self,
        namespace: &Namespace,
        track: &TrackName,
        bytes: u64,
    ) {
        self.ingested_datagram_objects = self.ingested_datagram_objects.saturating_add(1);
        self.ingested_datagram_bytes = self.ingested_datagram_bytes.saturating_add(bytes);
        let track = self.track_mut(namespace, track);
        track.ingested_datagram_objects = track.ingested_datagram_objects.saturating_add(1);
        track.ingested_datagram_bytes = track.ingested_datagram_bytes.saturating_add(bytes);
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn record_fanout(
        &mut self,
        namespace: &Namespace,
        track: &TrackName,
        delivered: u64,
        object_bytes: u64,
        dropped_delta: u64,
        dropped_non_delta: u64,
        slow: u64,
        disconnects: u64,
        datagram: bool,
    ) {
        let fanout_bytes = delivered.saturating_mul(object_bytes);
        let datagram_objects = if datagram { delivered } else { 0 };
        let stream_objects = if datagram { 0 } else { delivered };
        self.fanout_objects = self.fanout_objects.saturating_add(delivered);
        self.fanout_bytes = self.fanout_bytes.saturating_add(fanout_bytes);
        self.queued_fanout_objects = self.queued_fanout_objects.saturating_add(delivered);
        self.subscriber_queue_dropped_delta = self
            .subscriber_queue_dropped_delta
            .saturating_add(dropped_delta);
        self.subscriber_queue_dropped_non_delta = self
            .subscriber_queue_dropped_non_delta
            .saturating_add(dropped_non_delta);
        self.slow_subscribers = self.slow_subscribers.saturating_add(slow);
        self.dropped_subscribers = self.dropped_subscribers.saturating_add(disconnects);
        self.slow_subscriber_disconnects =
            self.slow_subscriber_disconnects.saturating_add(disconnects);
        self.fanout_datagram_objects = self
            .fanout_datagram_objects
            .saturating_add(datagram_objects);
        self.fanout_stream_objects = self.fanout_stream_objects.saturating_add(stream_objects);
        let track = self.track_mut(namespace, track);
        track.fanout_objects = track.fanout_objects.saturating_add(delivered);
        track.fanout_bytes = track.fanout_bytes.saturating_add(fanout_bytes);
        track.queued_fanout_objects = track.queued_fanout_objects.saturating_add(delivered);
        track.subscriber_queue_dropped_delta = track
            .subscriber_queue_dropped_delta
            .saturating_add(dropped_delta);
        track.subscriber_queue_dropped_non_delta = track
            .subscriber_queue_dropped_non_delta
            .saturating_add(dropped_non_delta);
        track.slow_subscribers = track.slow_subscribers.saturating_add(slow);
        track.fanout_datagram_objects = track
            .fanout_datagram_objects
            .saturating_add(datagram_objects);
        track.fanout_stream_objects = track.fanout_stream_objects.saturating_add(stream_objects);
    }

    pub(super) fn record_stream_recovery(
        &mut self,
        namespace: &Namespace,
        track: &TrackName,
        dropped_delta: u64,
        dropped_non_delta: u64,
        slow_event: bool,
    ) {
        self.subscriber_queue_dropped_delta = self
            .subscriber_queue_dropped_delta
            .saturating_add(dropped_delta);
        self.subscriber_queue_dropped_non_delta = self
            .subscriber_queue_dropped_non_delta
            .saturating_add(dropped_non_delta);
        let slow_events = if slow_event { 1 } else { 0 };
        self.slow_subscribers = self.slow_subscribers.saturating_add(slow_events);
        let track = self.track_mut(namespace, track);
        track.subscriber_queue_dropped_delta = track
            .subscriber_queue_dropped_delta
            .saturating_add(dropped_delta);
        track.subscriber_queue_dropped_non_delta = track
            .subscriber_queue_dropped_non_delta
            .saturating_add(dropped_non_delta);
        track.slow_subscribers = track.slow_subscribers.saturating_add(slow_events);
    }

    pub(super) fn record_datagram_fanout_failure(
        &mut self,
        namespace: &Namespace,
        track: &TrackName,
    ) {
        self.fanout_datagram_send_failures = self.fanout_datagram_send_failures.saturating_add(1);
        let track = self.track_mut(namespace, track);
        track.fanout_datagram_send_failures = track.fanout_datagram_send_failures.saturating_add(1);
    }

    pub(super) fn clear_namespace_tracks(&mut self, namespace: &str) {
        self.tracks.retain(|_, track| track.namespace != namespace);
    }

    fn track_mut(&mut self, namespace: &Namespace, track: &TrackName) -> &mut RelayTrackStats {
        let namespace = namespace.as_moq_path();
        self.tracks
            .entry(format!("{namespace}/track/{}", track.0))
            .or_insert_with(|| RelayTrackStats {
                namespace,
                track: track.0.clone(),
                ..RelayTrackStats::default()
            })
    }

    fn into_response(
        self,
        replay_groups: Vec<ReplayGroupStats>,
        subscriber_stats: Vec<RelaySubscriberStats>,
    ) -> RelayStatsResponse {
        let mut track_stats = self.tracks.values().cloned().collect::<Vec<_>>();
        track_stats.sort_by(|left, right| {
            (&left.namespace, &left.track).cmp(&(&right.namespace, &right.track))
        });
        RelayStatsResponse {
            schema_version: moqcast_core::PROTOCOL_SCHEMA_VERSION,
            publisher_connections: self.publisher_connections,
            subscriber_connections: self.subscriber_connections,
            active_publishers: self.active_publishers,
            active_subscribers: self.active_subscribers,
            ingested_objects: self.ingested_objects,
            ingested_bytes: self.ingested_bytes,
            fanout_objects: self.fanout_objects,
            fanout_bytes: self.fanout_bytes,
            replay_objects: self.replay_objects,
            replay_bytes: self.replay_bytes,
            dropped_subscribers: self.dropped_subscribers,
            queued_fanout_objects: self.queued_fanout_objects,
            subscriber_queue_dropped_delta: self.subscriber_queue_dropped_delta,
            subscriber_queue_dropped_non_delta: self.subscriber_queue_dropped_non_delta,
            slow_subscribers: self.slow_subscribers,
            slow_subscriber_disconnects: self.slow_subscriber_disconnects,
            ingested_datagram_objects: self.ingested_datagram_objects,
            ingested_datagram_bytes: self.ingested_datagram_bytes,
            fanout_datagram_objects: self.fanout_datagram_objects,
            fanout_datagram_send_failures: self.fanout_datagram_send_failures,
            fanout_stream_objects: self.fanout_stream_objects,
            replay_groups: replay_groups
                .into_iter()
                .map(|group| RelayReplayGroupStats {
                    namespace: group.namespace,
                    track: group.track,
                    group_id: group.group_id,
                    objects: group.objects as u64,
                    payload_bytes: group.payload_bytes as u64,
                })
                .collect(),
            track_stats,
            subscriber_stats,
        }
    }
}

async fn snapshot(state: &RelayState) -> RelayStatsResponse {
    let stats = state.stats.lock().await.clone();
    let replay_groups = state.replay_cache.lock().await.replay_group_stats();
    let subscribers = state.subscribers.lock().await.all();
    let mut subscriber_stats = Vec::with_capacity(subscribers.len());
    for (subscriber_id, subscriber) in subscribers {
        let snapshot = subscriber.queue.snapshot(&subscriber.cursor).await;
        subscriber_stats.push(RelaySubscriberStats {
            subscriber_id,
            namespace: subscriber.namespace.as_moq_path(),
            track: subscriber.track.0.clone(),
            connected_seconds: subscriber.connected_at.elapsed().as_secs(),
            queued_objects: snapshot.queued_objects as u64,
            queued_bytes: snapshot.queued_bytes as u64,
            slow_strikes: snapshot.slow_strikes,
            total_queued_objects: snapshot.total_queued_objects,
            dropped_delta: snapshot.dropped_delta,
            dropped_non_delta: snapshot.dropped_non_delta,
            slow_events: snapshot.slow_events,
            closed: snapshot.closed,
        });
    }
    subscriber_stats.sort_by_key(|subscriber| subscriber.subscriber_id);
    stats.into_response(replay_groups, subscriber_stats)
}
