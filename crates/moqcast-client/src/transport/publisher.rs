//! MOQT publication, live media delivery and subgroup lifecycle.

use anyhow::{Context, Result};
use futures_util::FutureExt;
use moqcast_core::{
    MediaCongestionState, MediaCongestionUpdate, Namespace, ObjectPriority, TrackName,
};
use moqcast_transport::{media::MediaObject, moqt};
use moqt::{self as standard, protocol};
use std::time::{Duration, Instant};
use wtransport::{endpoint::endpoint_side::Client as EndpointClient, Connection, Endpoint};

use crate::{
    object_age_ms, NativeDropReason, NativeObjectTransport, NativePendingMedia,
    NativePublishOutcome, NativeSenderController, MAX_PENDING_MEDIA_BYTES,
};

mod feedback;
mod media_tasks;

use super::{read_control_message, MoqtControlStreams, NativeConnection};
use feedback::{Adaptation, TransportSampler};

const MAX_PENDING_MEDIA_TASKS: usize = 128;

impl NativeConnection {
    pub(crate) async fn into_publisher(
        self,
        namespace: Namespace,
        controller: NativeSenderController,
    ) -> Result<Publisher> {
        let congestion_policy = controller.policy();
        Ok(Publisher {
            connection: self.connection,
            endpoint: self.endpoint,
            namespace,
            controller,
            aliases: std::collections::HashMap::new(),
            opaque_streams: std::collections::HashMap::new(),
            closed_subgroups: std::collections::HashMap::new(),
            pending_fin_tasks: Vec::new(),
            media_tasks: Vec::new(),
            media_groups: std::collections::HashMap::new(),
            transport: TransportSampler::new(),
            first_fin_error: None,
            request_ids: moqt::RequestIdAllocator::client(),
            requests: std::collections::HashMap::new(),
            responses: Vec::new(),
            subgroup_stream_counts: std::collections::HashMap::new(),
            adaptation: Adaptation::new(congestion_policy),
            pending_media: NativePendingMedia::default(),
            awaiting_keyframe: AwaitingKeyframe::default(),
            _control_streams: self.control_streams,
        })
    }
}

pub struct Publisher {
    connection: Connection,
    endpoint: Endpoint<EndpointClient>,
    namespace: Namespace,
    controller: NativeSenderController,
    aliases: std::collections::HashMap<TrackName, u64>,
    opaque_streams: std::collections::HashMap<
        (TrackName, u64, u64),
        (standard::SubgroupWriter, wtransport::stream::SendStream),
    >,
    closed_subgroups: std::collections::HashMap<TrackName, ClosedSubgroups>,
    /// Background `stream.finish()` tasks issued by `finish_subgroup`. They
    /// are reaped in `reap_fin_tasks` (called from `finish_subgroup`) and
    /// awaited in place in `Publisher::finish()`. The in-place await is
    /// important: a `mem::take` would drop the handles if the await is
    /// cancelled (timeout, select), and a retry would then miss the
    /// remaining FINs and let the control flow close truncate the
    /// trailing objects.
    pending_fin_tasks: Vec<FinTask>,
    media_tasks: Vec<media_tasks::MediaTask>,
    media_groups: std::collections::HashMap<TrackName, u64>,
    /// First FIN-ack error observed since the publisher was constructed.
    /// Set by `reap_fin_tasks` (during streaming) or by the in-place
    /// await loop in `finish()` (during shutdown), and only taken at the
    /// end of `finish()`. A single `Option` (rather than a `Vec`)
    /// bounds the storage: a connection that keeps rejecting FINs no
    /// longer grows the publisher's memory. The first error is also
    /// preserved across a `finish()` cancellation: the retry will see it
    /// in this field and return it, instead of silently returning Ok.
    first_fin_error: Option<anyhow::Error>,
    request_ids: moqt::RequestIdAllocator,
    requests: std::collections::HashMap<TrackName, wtransport::stream::SendStream>,
    responses: Vec<wtransport::stream::RecvStream>,
    subgroup_stream_counts: std::collections::HashMap<TrackName, u64>,
    transport: TransportSampler,
    adaptation: Adaptation,
    pending_media: NativePendingMedia,
    /// Tracks waiting for a fresh keyframe after a severe or dependency
    /// drop. Mirrors the Web sender's `state.adaptation.video
    /// .dropDeltasUntilKeyframe`: any video delta whose track is in this
    /// set is dropped with `DroppedVideoDelta { reason: Dependency, .. }`
    /// until a keyframe is sent on that track.
    awaiting_keyframe: AwaitingKeyframe,
    _control_streams: MoqtControlStreams,
}

struct OpaqueWriteGuard<'a> {
    stream: &'a mut wtransport::stream::SendStream,
    connection: &'a Connection,
    armed: bool,
}
impl Drop for OpaqueWriteGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            let _ = self.stream.reset(wtransport::VarInt::from_u32(
                standard::stream_error::MOQCAST_ABANDONED_STREAM,
            ));
            // A cancelled partial record cannot be resumed. Fail the session,
            // rather than allow an ambiguous subgroup identity to be reopened.
            self.connection.close(
                wtransport::VarInt::from_u32(standard::session_error::MOQCAST_SESSION_ABORT),
                b"cancelled standard object write",
            );
        }
    }
}

impl Publisher {
    pub fn set_pending_media(&mut self, pending: NativePendingMedia) {
        self.pending_media = pending;
    }

    pub fn pending_media(&self) -> NativePendingMedia {
        self.media_pending()
    }

    pub async fn send_with_outcome(
        &mut self,
        object: &MediaObject,
    ) -> Result<NativePublishOutcome> {
        self.reap_media();
        let pending_media = self.media_pending();
        let age_ms = object_age_ms(object.header.timing.capture_timestamp_us);
        let transport = self.transport_metrics();
        let update = self
            .adaptation
            .observe(&self.controller, transport, pending_media, age_ms);
        if object.header.priority == ObjectPriority::Audio && age_ms >= 200 {
            return Ok(NativePublishOutcome::DroppedMedia {
                priority: ObjectPriority::Audio,
                age_ms,
                reason: NativeDropReason::ObjectAge,
                congestion: update.decision,
            });
        }
        if object.header.priority == ObjectPriority::VideoDelta {
            if let Some(reason) =
                self.maybe_drop_video_delta(object, &update, age_ms, pending_media)
            {
                return Ok(NativePublishOutcome::DroppedVideoDelta {
                    age_ms,
                    reason,
                    congestion: update.decision,
                });
            }
        }

        let alias = self.ensure_published(&object.header.track).await?;
        let max_datagram_size = self.connection.max_datagram_size().unwrap_or(0);
        let prefer_datagram = self
            .controller
            .prefers_datagram(object.header.priority, object.header.payload_kind);
        if prefer_datagram {
            let encoded = object.encode_object_datagram(alias)?;
            if encoded.len() <= max_datagram_size {
                let started = Instant::now();
                self.connection.send_datagram(&encoded)?;
                self.record_write_sample(started.elapsed());
                return Ok(NativePublishOutcome::Sent {
                    transport: NativeObjectTransport::Datagram,
                    wire_bytes: encoded.len(),
                    congestion: update.decision,
                });
            }
        }
        // Hard bounds include unacknowledged bytes, but healthy ACK flight
        // time does not count as a stalled application write.
        if self.media_tasks.len() >= MAX_PENDING_MEDIA_TASKS
            || pending_media.bytes.saturating_add(object.payload.len()) > MAX_PENDING_MEDIA_BYTES
        {
            if object.header.priority == ObjectPriority::VideoKeyframe {
                self.shed_pending_video_after_drop(&object.header.track);
            }
            return Ok(NativePublishOutcome::DroppedMedia {
                priority: object.header.priority,
                age_ms,
                reason: NativeDropReason::PendingLimit,
                congestion: update.decision,
            });
        }
        let bytes = object.encode_subgroup(alias)?;
        let wire_bytes = bytes.len();
        self.queue_media(object, bytes)?;
        if object.header.priority == ObjectPriority::VideoKeyframe {
            self.awaiting_keyframe.clear(&object.header.track);
        }
        Ok(NativePublishOutcome::Sent {
            transport: NativeObjectTransport::Stream {
                datagram_fallback: prefer_datagram,
            },
            wire_bytes,
            congestion: update.decision,
        })
    }

    fn maybe_drop_video_delta(
        &mut self,
        object: &MediaObject,
        update: &MediaCongestionUpdate,
        age_ms: u64,
        pending: NativePendingMedia,
    ) -> Option<NativeDropReason> {
        let track = &object.header.track;
        // A previous drop already retired this track's pending writes.
        if self.awaiting_keyframe.is_awaiting(track) {
            return Some(NativeDropReason::Dependency);
        }
        let reason = self
            .controller
            .video_delta_drop_reason(&update.decision, age_ms, pending, object.payload.len())
            .or_else(|| {
                (update.decision.state == MediaCongestionState::Severe
                    && update.desired_state == MediaCongestionState::Severe)
                    .then_some(NativeDropReason::Dependency)
            })?;
        self.shed_pending_video_after_drop(track);
        Some(reason)
    }

    /// Publishes an application-independent object using the draft-23 wire format.
    /// Payload bytes are transmitted unchanged. A missing subgroup
    /// ID selects a datagram when it fits; otherwise its object ID selects a
    /// one-object subgroup. Explicit subgroup IDs retain one stream until
    /// `finish_subgroup` or `finish`. The publisher rejects writes to a
    /// `(group_id, subgroup_id)` it has already finished using its
    /// per-track `ClosedSubgroups` set, which mirrors the relay's
    /// closed stream history so a duplicate is caught client-side before
    /// the relay closes the connection.
    pub async fn send(&mut self, track: &TrackName, object: &standard::Object) -> Result<()> {
        let alias = self.ensure_published(track).await?;
        let limits = standard::Limits::default();
        if object.subgroup_id.is_none() {
            let bytes = standard::Datagram {
                track_alias: alias,
                object: object.clone(),
                priority: Some(object.priority),
                zero_object_id: false,
                end_of_group: false,
                status_present: object.status != standard::ObjectStatus::Normal,
            }
            .encode(limits)?;
            if bytes.len() <= self.connection.max_datagram_size().unwrap_or(0) {
                self.connection.send_datagram(&bytes)?;
                return Ok(());
            }
        }
        let implicit = object.subgroup_id.is_none();
        let mut object = object.clone();
        let subgroup = object.subgroup_id.unwrap_or(object.object_id);
        object.subgroup_id = Some(subgroup);
        let stream_key = (track.clone(), object.group_id, subgroup);
        let closed = self
            .closed_subgroups
            .entry(track.clone())
            .or_insert_with(|| ClosedSubgroups::new(CLOSED_SUBGROUPS_CAP));
        anyhow::ensure!(
            !closed.contains(&(object.group_id, subgroup)),
            "standard subgroup has already been retired"
        );
        let (mut writer, mut stream, new_stream) =
            if let Some((writer, stream)) = self.opaque_streams.remove(&stream_key) {
                (writer, stream, false)
            } else {
                anyhow::ensure!(
                    self.opaque_streams.len() < 32,
                    "too many open standard subgroups; finish a subgroup first"
                );
                let writer = standard::SubgroupWriter::new(
                    standard::SubgroupHeader {
                        track_alias: alias,
                        group_id: object.group_id,
                        subgroup_id: standard::SubgroupIdMode::Explicit(subgroup),
                        priority: Some(object.priority),
                        properties: true,
                        end_of_group: false,
                        first_object: false,
                    },
                    limits,
                )?;
                let stream = self.connection.open_uni().await?.await?;
                stream.set_priority(255 - i32::from(object.priority));
                *self
                    .subgroup_stream_counts
                    .entry(track.clone())
                    .or_default() += 1;
                (writer, stream, true)
            };
        let mut guard = OpaqueWriteGuard {
            stream: &mut stream,
            connection: &self.connection,
            armed: true,
        };
        let mut bytes = if new_stream {
            writer.header_bytes().to_vec()
        } else {
            Vec::new()
        };
        let encoded = writer.write_object(&object, &mut bytes);
        if encoded.is_ok() {
            guard.stream.write_all(&bytes).await?;
        }
        guard.armed = false;
        drop(guard);
        // An encoding error wrote no bytes, so retain the writer and stream.
        self.opaque_streams.insert(stream_key, (writer, stream));
        encoded?;
        if implicit || object.status != standard::ObjectStatus::Normal {
            self.finish_subgroup(track, object.group_id, subgroup)
                .await?;
        }
        Ok(())
    }

    /// Closes the stream for the selected subgroup if it is still open. The
    /// `(group_id, subgroup_id)` tuple is recorded in the per-track
    /// `ClosedSubgroups` set so a subsequent `send` with the same tuple is
    /// rejected client-side rather than letting the relay close the
    /// connection with `duplicate subgroup stream`. The set is bounded, so
    /// the publisher is not bounded by the number of objects it has ever
    /// sent. Calling this for a subgroup that was never opened is a no-op,
    /// matching the relay (which only records a stream it actually opened
    /// and finished); an unopened subgroup must remain openable.
    ///
    /// The FIN frame is sent and awaited in a detached `tokio::spawn` task
    /// so this call returns without waiting for the peer's FIN ACK. That
    /// removes the per-object one-RTT wait that would otherwise cap
    /// throughput to roughly one object per RTT. The task's `JoinHandle`
    /// is recorded in `pending_fin_tasks` and awaited in `finish()` so a
    /// graceful shutdown flushes every subgroup to the peer before
    /// PUBLISH_DONE ends the publication. FIN errors are logged and the
    /// first such error is returned by `finish()`.
    /// Connection-level failures still surface on the next `send` or via
    /// the connection monitor in `super::transport`.
    ///
    /// Before pushing the new task this method calls
    /// [`Publisher::reap_fin_tasks`] so the queue does not grow unbounded
    /// over a long live stream.
    pub async fn finish_subgroup(
        &mut self,
        track: &TrackName,
        group_id: u64,
        subgroup_id: u64,
    ) -> Result<()> {
        self.reap_fin_tasks();
        let stream_key = (track.clone(), group_id, subgroup_id);
        anyhow::ensure!(
            self.pending_fin_tasks.len() < 128,
            "too many unacknowledged subgroups"
        );
        if let Some((_, mut stream)) = self.opaque_streams.remove(&stream_key) {
            stream.quic_stream_mut().finish()?;
            let stopped = stream.quic_stream().stopped();
            let handle = tokio::spawn(async move {
                let code = tokio::time::timeout(Duration::from_secs(15), stopped).await??;
                anyhow::ensure!(code.is_none(), "subgroup stopped by peer");
                Ok(())
            });
            self.pending_fin_tasks.push(FinTask {
                handle,
                stream,
                key: stream_key,
            });
            self.closed_subgroups
                .entry(track.clone())
                .or_insert_with(|| ClosedSubgroups::new(CLOSED_SUBGROUPS_CAP))
                .insert((group_id, subgroup_id));
        }
        Ok(())
    }

    /// Explicitly register a track before sending objects, retaining its opaque
    /// track properties. An existing publication cannot change properties.
    pub async fn publish(
        &mut self,
        track: &TrackName,
        properties: &[standard::Property],
    ) -> Result<()> {
        anyhow::ensure!(!self.aliases.contains_key(track), "track already published");
        self.publish_track(track, properties).await?;
        Ok(())
    }

    async fn ensure_published(&mut self, track: &TrackName) -> Result<u64> {
        if let Some(&alias) = self.aliases.get(track) {
            return Ok(alias);
        }
        self.publish_track(track, &[]).await
    }

    /// Abandon an open subgroup without converting RESET into a successful FIN.
    pub fn reset_subgroup(
        &mut self,
        track: &TrackName,
        group_id: u64,
        subgroup_id: u64,
        error_code: u64,
    ) -> Result<()> {
        let code = wtransport::VarInt::try_from_u64(error_code)?;
        self.reset_media_subgroup(track, group_id, subgroup_id);
        if let Some((_, mut stream)) =
            self.opaque_streams
                .remove(&(track.clone(), group_id, subgroup_id))
        {
            // A stopped peer stream is already retired locally.
            let _ = stream.reset(code);
            self.closed_subgroups
                .entry(track.clone())
                .or_insert_with(|| ClosedSubgroups::new(CLOSED_SUBGROUPS_CAP))
                .insert((group_id, subgroup_id));
        }
        self.pending_fin_tasks
            .retain(|task| task.key != (track.clone(), group_id, subgroup_id));
        self.reap_fin_tasks();
        Ok(())
    }

    pub fn connection(&self) -> &Connection {
        &self.connection
    }

    async fn publish_track(
        &mut self,
        track: &TrackName,
        properties: &[standard::Property],
    ) -> Result<u64> {
        let alias = self.aliases.len() as u64;
        let (mut request, mut response) = self.connection.open_bi().await?.await?;
        request
            .write_all(&protocol::encode_publish(&protocol::Request {
                request_id: self.request_ids.next()?,
                namespace: protocol::business_namespace(&self.namespace),
                track: track.0.as_bytes().to_vec(),
                track_alias: Some(alias),
                parameters: Vec::new(),
                track_properties: properties.to_vec(),
            })?)
            .await?;
        protocol::decode_request_ok(&read_control_message(&mut response).await?)?;
        self.responses.push(response);
        self.requests.insert(track.clone(), request);
        self.aliases.insert(track.clone(), alias);
        Ok(alias)
    }

    pub async fn finish(&mut self) -> Result<()> {
        self.finish_media().await;
        let subgroups: Vec<_> = self.opaque_streams.keys().cloned().collect();
        for (track, group, subgroup) in subgroups {
            self.finish_subgroup(&track, group, subgroup).await?;
        }
        // Wait for every in-flight subgroup FIN to reach the peer before
        // the publication control flow ends. Otherwise PUBLISH_DONE would
        // race the FINs and the relay would see a closed publisher with
        // truncated objects.
        //
        // The handles stay in `pending_fin_tasks` during the await: if this
        // call is cancelled (timeout, select), the handles remain valid and
        // a subsequent `finish()` re-awaits the same tasks. A `mem::take`
        // would drop them and the retry would skip the remaining FINs.
        //
        // The first FIN-ack error is read from `self.first_fin_error` at
        // the end of this call, not before. The field is updated in place
        // (during reaping and during the await loop) so a cancellation
        // never loses the first error: a retry will see it in the field
        // and return it, instead of silently reporting Ok.
        while let Some(task) = self.pending_fin_tasks.first_mut() {
            let result = (&mut task.handle).await;
            self.pending_fin_tasks.swap_remove(0);
            self.record_fin_result(result);
        }
        for (track, request) in &mut self.requests {
            let stream_count = self.subgroup_stream_counts.get(track).copied().unwrap_or(0);
            let done = protocol::encode_publish_done(&protocol::PublishDone {
                status_code: standard::publish_done::TRACK_ENDED,
                stream_count,
                reason: "publisher finished".into(),
            })?;
            request.write_all(&done).await?;
            request.finish().await?;
        }
        self.requests.clear();
        self.responses.clear();
        self.subgroup_stream_counts.clear();
        if let Some(error) = self.first_fin_error.take() {
            return Err(error);
        }
        Ok(())
    }

    /// Drop completed FIN tasks and stash their errors. Called from
    /// `finish_subgroup` so the queue stays bounded by the in-flight FIN
    /// latency rather than by the total number of objects sent.
    fn reap_fin_tasks(&mut self) {
        let mut i = 0;
        while i < self.pending_fin_tasks.len() {
            if let Some(result) = poll_finished_task(&mut self.pending_fin_tasks[i].handle) {
                self.pending_fin_tasks.swap_remove(i);
                self.record_fin_result(result);
            } else {
                i += 1;
            }
        }
    }

    fn record_fin_result(&mut self, result: Result<Result<()>, tokio::task::JoinError>) {
        let result = result.context("subgroup FIN task failed").and_then(|r| r);
        if let Err(error) = result {
            tracing::warn!(%error, "subgroup stream finish failed");
            if self.first_fin_error.is_none() {
                self.first_fin_error = Some(error);
            }
        }
    }

    pub fn endpoint(&self) -> &Endpoint<EndpointClient> {
        &self.endpoint
    }

    /// Drops every in-flight subgroup stream for the given track and arms
    /// the dependency gate so subsequent video deltas for the same track
    /// are dropped until a keyframe is published. Mirrors the Web sender's
    /// `resetReliableTrackWriter` plus the
    /// `state.adaptation.video.dropDeltasUntilKeyframe` flag: the wire
    /// stream is reset *and* the queue is paused until the shell re-keys.
    fn shed_pending_video_after_drop(&mut self, track: &TrackName) {
        self.cancel_media(track, None);
        self.pending_fin_tasks.retain(|task| &task.key.0 != track);
        let keys: Vec<_> = self
            .opaque_streams
            .keys()
            .filter(|(track_name, _, _)| track_name == track)
            .cloned()
            .collect();
        for key in keys {
            if let Some((_, mut stream)) = self.opaque_streams.remove(&key) {
                let _ = stream.reset(wtransport::VarInt::from_u32(
                    standard::stream_error::MOQCAST_ABANDONED_STREAM,
                ));
            }
        }
        self.awaiting_keyframe.arm(track.clone());
    }

    /// Local equivalent of the Web sender's `requireFreshVideoKeyframe`:
    /// shed the in-flight subgroup for the track so the next delta waits
    /// for a keyframe, but do **not** touch the congestion state machine.
    /// Returns `true` so the shell knows to send a force-key-unit event to
    /// its encoder. Use this when the application explicitly wants a re-key
    /// without raising the congestion state.
    pub fn request_local_keyframe(&mut self, track: &TrackName) -> bool {
        if !self.aliases.contains_key(track) {
            return false;
        }
        self.shed_pending_video_after_drop(track);
        tracing::info!(track = %track.0, "native publisher shed pending video for local keyframe request");
        true
    }

    /// Severe-congestion self-recovery path. Promotes the state to Severe
    /// without waiting for `promote_hold_ms`, sheds every published track's
    /// in-flight subgroup, and arms the dependency gate on each. Returns
    /// `true` when the shell must ask the encoder for a keyframe. Distinct
    /// from `request_local_keyframe` so the two write-stall vs. explicit
    /// events remain observable in logs and metrics.
    pub fn promote_severe_after_writer_stall(&mut self) -> bool {
        let update = self.adaptation.promote_severe(&self.controller.policy());
        if !update.changed {
            return false;
        }
        let tracks: Vec<TrackName> = self.aliases.keys().cloned().collect();
        for track in tracks {
            self.shed_pending_video_after_drop(&track);
        }
        tracing::info!(
            before = update.previous_state.as_str(),
            "native publisher promoted congestion to severe after writer stall"
        );
        true
    }

    /// Test-only helper: pre-inserts a track alias so the severe-promote
    /// path can arm the dependency gate without going through the MOQT
    /// `PUBLISH` wire step. Real shells always publish before sending
    /// objects, so this shortcut is reserved for unit tests.
    #[cfg(test)]
    fn add_test_alias(&mut self, track: TrackName, alias: u64) {
        self.aliases.insert(track, alias);
    }

    /// Test-only helper: peeks at the dependency gate state for assertions.
    #[cfg(test)]
    fn is_awaiting_keyframe_for_test(&self, track: &TrackName) -> bool {
        self.awaiting_keyframe.is_awaiting(track)
    }
}

fn poll_finished_task<T>(
    handle: &mut tokio::task::JoinHandle<T>,
) -> Option<Result<T, tokio::task::JoinError>> {
    if !handle.is_finished() {
        return None;
    }
    // Reaping controls queue admission. Read an already completed result even
    // when the caller has exhausted its Tokio task budget.
    tokio::task::unconstrained(handle).now_or_never()
}

/// Retain the stream while the background task waits for its FIN acknowledgement.
struct FinTask {
    stream: wtransport::stream::SendStream,
    key: (TrackName, u64, u64),
    handle: tokio::task::JoinHandle<Result<()>>,
}

impl Drop for FinTask {
    fn drop(&mut self) {
        let _ = self.stream.reset(wtransport::VarInt::from_u32(
            standard::stream_error::MOQCAST_ABANDONED_STREAM,
        ));
        self.handle.abort();
    }
}

/// Per-track upper bound on closed-subgroup records. Matches the relay's
/// `track.closed_streams` cap in `services/relay/src/moqt/storage.rs`.
const CLOSED_SUBGROUPS_CAP: usize = 4096;

/// Per-track bounded set of closed subgroup `(group_id, subgroup_id)` tuples.
/// Mirrors the relay's `track.closed_streams` semantics: a tuple that has been
/// inserted here is rejected by the publisher's defensive `send` check,
/// preventing the relay from returning `duplicate subgroup stream` and
/// closing the connection. When the set exceeds `cap`, the
/// lexicographically largest tuple is kept and the rest are dropped. The
/// publisher's subgroup IDs are monotonic within and across groups
/// (`subgroup_id = object_id`, and groups advance sequentially), so any
/// duplicate that would survive eviction would also be missed by the relay.
struct ClosedSubgroups {
    cap: usize,
    closed: std::collections::HashSet<(u64, u64)>,
}

impl ClosedSubgroups {
    fn new(cap: usize) -> Self {
        Self {
            cap,
            closed: std::collections::HashSet::new(),
        }
    }

    fn contains(&self, key: &(u64, u64)) -> bool {
        self.closed.contains(key)
    }

    fn insert(&mut self, key: (u64, u64)) {
        if self.closed.insert(key) && self.closed.len() > self.cap {
            let keep = self.closed.iter().copied().fold(key, Ord::max);
            self.closed.clear();
            self.closed.insert(keep);
        }
    }
}

/// Per-track set of "needs a keyframe before more deltas" flags. Mirrors
/// the Web sender's `state.adaptation.video.dropDeltasUntilKeyframe`: the
/// publisher's pre-send gate blocks video deltas for tracks in this set
/// until a keyframe is sent, and the shed path arms it.
#[derive(Default)]
struct AwaitingKeyframe {
    tracks: std::collections::HashSet<TrackName>,
}

impl AwaitingKeyframe {
    fn is_awaiting(&self, track: &TrackName) -> bool {
        self.tracks.contains(track)
    }

    fn arm(&mut self, track: TrackName) {
        self.tracks.insert(track);
    }

    fn clear(&mut self, track: &TrackName) {
        self.tracks.remove(track);
    }

    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.tracks.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::super::test_support::{connected_pair, namespace, Peer};
    use super::ClosedSubgroups;
    use super::*;

    #[test]
    fn closed_subgroups_evict_to_latest_and_remain_bounded() {
        for capacity in [2, 3, 8] {
            let mut closed = ClosedSubgroups::new(capacity);
            for id in 1..=capacity as u64 {
                closed.insert((1, id));
                assert!(closed.contains(&(1, id)));
            }
            assert_eq!(closed.closed.len(), capacity);
            for id in 1..=capacity as u64 {
                assert!(closed.contains(&(1, id)));
            }
            assert!(!closed.contains(&(1, capacity as u64 + 1)));
            let latest = (1, capacity as u64 + 1);
            closed.insert(latest);
            assert_eq!(closed.closed.len(), 1);
            assert!(closed.contains(&latest));
            for id in 1..=capacity as u64 {
                assert!(!closed.contains(&(1, id)));
            }
            for group in 2..10_000 {
                closed.insert((group, 0));
                assert!(closed.closed.len() <= capacity);
            }
        }
    }

    #[test]
    fn awaiting_keyframe_gate_is_per_track_and_clear_is_idempotent() {
        let mut gate = AwaitingKeyframe::default();
        let video = TrackName("camera/main/video".into());
        let second = TrackName("screen/main/video".into());
        assert!(gate.is_empty());
        assert!(!gate.is_awaiting(&video));
        assert!(!gate.is_awaiting(&second));
        gate.clear(&video);
        assert!(gate.is_empty());

        gate.arm(video.clone());
        assert!(gate.is_awaiting(&video));
        assert!(!gate.is_awaiting(&second));
        assert!(!gate.is_empty());
        gate.arm(second.clone());
        gate.clear(&video);
        gate.clear(&video);
        assert!(!gate.is_awaiting(&video));
        assert!(gate.is_awaiting(&second));
        gate.clear(&second);
        assert!(gate.is_empty());
    }

    async fn publisher_with_idle_peer() -> Result<(Publisher, Peer)> {
        use crate::{NativeSenderController, NativeSenderControllerConfig};
        let (connection, peer) = connected_pair().await?;
        let controller = NativeSenderController::new(NativeSenderControllerConfig::default());
        let publisher = connection.into_publisher(namespace(), controller).await?;
        Ok((publisher, peer))
    }

    #[tokio::test]
    async fn completed_task_is_reaped_with_exhausted_budget() -> Result<()> {
        tokio::spawn(async {
            let mut handle = tokio::spawn(async { 42 });
            while !handle.is_finished() {
                tokio::task::yield_now().await;
            }
            while tokio::task::coop::has_budget_remaining() {
                tokio::task::consume_budget().await;
            }
            assert_eq!(poll_finished_task(&mut handle).transpose()?, Some(42));
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn cancelled_finish_preserves_fin_tasks_and_first_error() -> Result<()> {
        tokio::time::timeout(Duration::from_secs(5), async {
            let (mut publisher, _peer) = publisher_with_idle_peer().await?;
            let track = TrackName("video".into());
            let failed = tokio::spawn(async { anyhow::bail!("FIN failed") });
            let (complete, ready) = tokio::sync::oneshot::channel();
            let pending = tokio::spawn(async move {
                ready.await?;
                Ok(())
            });
            for (id, handle) in [failed, pending].into_iter().enumerate() {
                publisher.pending_fin_tasks.push(FinTask {
                    stream: publisher.connection.open_uni().await?.await?,
                    key: (track.clone(), 0, id as u64),
                    handle,
                });
            }

            // Cancel after the first error has been collected, while the
            // second FIN is still waiting. The retry must keep both.
            while !publisher.pending_fin_tasks[0].handle.is_finished() {
                tokio::task::yield_now().await;
            }
            {
                let finish = publisher.finish();
                tokio::pin!(finish);
                assert!(futures_util::poll!(finish.as_mut()).is_pending());
            }
            assert_eq!(publisher.pending_fin_tasks.len(), 1);
            complete
                .send(())
                .map_err(|_| anyhow::anyhow!("pending FIN task was lost"))?;
            let error = publisher
                .finish()
                .await
                .expect_err("first FIN error was lost");
            assert_eq!(error.to_string(), "FIN failed");
            Ok::<_, anyhow::Error>(())
        })
        .await?
    }

    #[tokio::test]
    async fn stalled_media_is_cancellable_without_blocking_audio_or_closing_connection(
    ) -> anyhow::Result<()> {
        use crate::media_object;
        use moqcast_core::PayloadKind;
        tokio::time::timeout(Duration::from_secs(5), async {
            let (mut publisher, _peer) = publisher_with_idle_peer().await?;
            let track = TrackName("video".into());
            publisher.add_test_alias(track.clone(), 0);
            publisher.add_test_alias(TrackName("audio".into()), 1);
            // A queue drop retires this group even after the backlog clears.
            let delta = media_object(
                "video",
                0,
                1,
                0,
                Some(33_333),
                ObjectPriority::VideoDelta,
                PayloadKind::EncodedVideoChunk,
                vec![0; 100],
            );
            publisher.set_pending_media(NativePendingMedia {
                bytes: MAX_PENDING_MEDIA_BYTES,
                ..Default::default()
            });
            assert!(matches!(
                publisher.send_with_outcome(&delta).await?,
                NativePublishOutcome::DroppedVideoDelta {
                    reason: NativeDropReason::PendingLimit,
                    ..
                }
            ));
            publisher.set_pending_media(NativePendingMedia::default());
            assert!(matches!(
                publisher.send_with_outcome(&delta).await?,
                NativePublishOutcome::DroppedVideoDelta {
                    reason: NativeDropReason::Dependency,
                    ..
                }
            ));
            let timestamp = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_micros() as u64;
            let keyframe = media_object(
                "video",
                1,
                0,
                timestamp,
                Some(33_333),
                ObjectPriority::VideoKeyframe,
                PayloadKind::EncodedVideoChunk,
                vec![0; 1_500_000],
            );
            tokio::time::timeout(
                Duration::from_millis(100),
                publisher.send_with_outcome(&keyframe),
            )
            .await??;
            assert_eq!(publisher.media_tasks.len(), 1);
            assert!(!publisher.is_awaiting_keyframe_for_test(&track));
            let audio = media_object(
                "audio",
                0,
                0,
                timestamp,
                Some(20_000),
                ObjectPriority::Audio,
                PayloadKind::EncodedAudioBatch,
                vec![0; 100],
            );
            let outcome = tokio::time::timeout(
                Duration::from_millis(100),
                publisher.send_with_outcome(&audio),
            )
            .await??;
            assert!(matches!(
                outcome,
                NativePublishOutcome::Sent {
                    transport: NativeObjectTransport::Datagram,
                    ..
                }
            ));
            assert!(publisher.request_local_keyframe(&track));
            publisher.finish_media().await;
            assert!(publisher.media_tasks.is_empty());
            assert!(publisher
                .connection
                .quic_connection()
                .close_reason()
                .is_none());
            assert!(publisher
                .queue_media(&keyframe, keyframe.encode_subgroup(0)?)
                .is_err());
            let mut newer = keyframe.clone();
            newer.header.group_id = 2;
            newer.payload = vec![0; 100];
            assert!(matches!(
                publisher.send_with_outcome(&newer).await?,
                NativePublishOutcome::Sent { .. }
            ));
            assert!(!publisher.awaiting_keyframe.is_awaiting(&track));
            publisher.cancel_media(&track, None);
            publisher.finish_media().await;
            Ok::<_, anyhow::Error>(())
        })
        .await?
    }

    /// End-to-end severe-p95 promotion: a stalled write that crosses
    /// `severe_write_p95_ms` must (1) raise the congestion state to Severe
    /// and (2) arm the dependency gate for every published track. The next
    /// video delta for an armed track is then dropped with reason =
    /// Dependency, mirroring the Web sender's
    /// `PublisherAdaptationController::promoteCongestionImmediately` +
    /// `requireFreshVideoKeyframe` pair.
    #[tokio::test]
    async fn severe_write_p95_promotes_state_and_arms_dependency_gate() -> anyhow::Result<()> {
        use crate::media_object;
        use moqcast_core::PayloadKind;
        use std::time::{SystemTime, UNIX_EPOCH};

        tokio::time::timeout(Duration::from_secs(10), async {
            let (mut publisher, _peer) = publisher_with_idle_peer().await?;

            // Pre-insert the video alias so the shed path arms the
            // gate. The wire PUBLISH step is the only thing skipped.
            let video_track_str = "camera/main/video";
            let video_track_name = TrackName(video_track_str.into());
            publisher.add_test_alias(video_track_name.clone(), 0);

            assert_eq!(publisher.congestion_state(), MediaCongestionState::Normal);
            assert!(!publisher.is_awaiting_keyframe_for_test(&video_track_name));

            // Stalled write that crosses the default severe p95
            // (250ms). The +100ms margin keeps the test stable across
            // runners where `Instant::now()` quantisation matters.
            let severe_p95 = publisher.congestion_policy().thresholds.severe_write_p95_ms;
            publisher.record_write_sample(Duration::from_millis(severe_p95 + 100));

            // Verify the promote+arm chain.
            assert_eq!(publisher.congestion_state(), MediaCongestionState::Severe);
            assert!(publisher.is_awaiting_keyframe_for_test(&video_track_name));

            // Send a video delta. The dependency guard at the top of
            // `send_with_outcome` must return early with reason =
            // Dependency before touching the wire.
            let capture_ts = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_micros() as u64;
            let object = media_object(
                video_track_str,
                0,
                0,
                capture_ts,
                Some(33_000),
                ObjectPriority::VideoDelta,
                PayloadKind::EncodedVideoChunk,
                vec![0u8; 100],
            );
            let outcome = publisher.send_with_outcome(&object).await?;

            match outcome {
                NativePublishOutcome::DroppedVideoDelta {
                    reason: NativeDropReason::Dependency,
                    congestion,
                    ..
                } => {
                    assert_eq!(congestion.state, MediaCongestionState::Severe);
                }
                other => panic!("expected Dependency drop, got {other:?}"),
            }

            // The gate stays armed until a keyframe is queued. The
            // full wire path is exercised in the linux shell
            // integration test; here we confirm the gate is sticky
            // after the drop.
            assert!(publisher.is_awaiting_keyframe_for_test(&video_track_name));

            Ok::<_, anyhow::Error>(())
        })
        .await?
    }
}
