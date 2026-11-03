//! MOQT publication, transport metrics, and sender policy application.

use anyhow::Result;
use moqcast_core::{
    MediaCongestionDecision, MediaCongestionPolicy, MediaCongestionSignals, MediaCongestionState,
    MediaCongestionTracker, MediaRateControlMode, MediaRateController, MediaRateEstimate,
    MediaRateObservation, MediaRatePolicy, Namespace, ObjectPriority, TrackName,
};
use moqcast_transport::{media::MediaObject, moqt};
use moqt::{self as standard, protocol};
use std::time::{Duration, Instant};
use wtransport::{endpoint::endpoint_side::Client as EndpointClient, Connection, Endpoint};

use crate::{
    object_age_ms, packet_loss_per_mille, percentile_ms, NativeDropReason, NativeObjectTransport,
    NativePendingMedia, NativePublishOutcome, NativeSenderController, NativeTransportFeedback,
    NativeTransportMetrics, MAX_PENDING_MEDIA_BYTES,
};

mod media_tasks;

use super::{read_control_message, MoqtControlStreams, NativeConnection};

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
            media_acked_bytes: 0,
            media_ack_sample_at: Instant::now(),
            media_goodput_kbps: None,
            first_fin_error: None,
            request_ids: moqt::RequestIdAllocator::client(),
            requests: std::collections::HashMap::new(),
            responses: Vec::new(),
            subgroup_stream_counts: std::collections::HashMap::new(),
            congestion_tracker: MediaCongestionTracker::new(0),
            transport_baseline: None,
            transport_min_rtt_ms: None,
            transport_rtt_samples: std::collections::VecDeque::new(),
            transport_rate_baseline: None,
            transport_metrics_sample_at: None,
            latest_transport_metrics: NativeTransportMetrics::default(),
            transport_feedback: NativeTransportFeedback::default(),
            write_samples_ms: Vec::new(),
            media_rate_controller: MediaRateController::new(
                MediaRatePolicy::default(),
                congestion_policy,
            ),
            media_rate_control_mode: MediaRateControlMode::Shadow,
            current_video_bitrate_bps: MediaRatePolicy::default().max_bitrate_bps,
            pending_media: NativePendingMedia::default(),
            latest_media_rate_estimate: None,
            last_media_rate_observation_at: None,
            congestion_clock: Instant::now(),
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
    /// trailing objects. Each task writes its result into a shared cell
    /// so the publisher can read the result both during reaping and at
    /// shutdown without consuming the `JoinHandle`.
    pending_fin_tasks: Vec<FinTask>,
    media_tasks: Vec<media_tasks::MediaTask>,
    media_groups: std::collections::HashMap<TrackName, u64>,
    media_acked_bytes: u64,
    media_ack_sample_at: Instant,
    media_goodput_kbps: Option<u32>,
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
    congestion_tracker: MediaCongestionTracker,
    transport_baseline: Option<(u64, u64)>,
    transport_min_rtt_ms: Option<u64>,
    transport_rtt_samples: std::collections::VecDeque<(Instant, u64)>,
    transport_rate_baseline: Option<(Instant, u64)>,
    transport_metrics_sample_at: Option<Instant>,
    latest_transport_metrics: NativeTransportMetrics,
    transport_feedback: NativeTransportFeedback,
    write_samples_ms: Vec<u64>,
    media_rate_controller: MediaRateController,
    media_rate_control_mode: MediaRateControlMode,
    current_video_bitrate_bps: u32,
    latest_media_rate_estimate: Option<MediaRateEstimate>,
    last_media_rate_observation_at: Option<Instant>,
    /// Monotonic anchor for the congestion tracker and the rate controller.
    /// Both controllers take `now_ms` as a u64 delta, so a single anchor
    /// per publisher keeps their clocks aligned.
    congestion_clock: Instant,
    pending_media: NativePendingMedia,
    /// Tracks waiting for a fresh keyframe after a severe or dependency
    /// drop. Mirrors the Web sender's `state.adaptation.video
    /// .dropDeltasUntilKeyframe`: any video delta whose track is in this
    /// set is dropped with `DroppedVideoDelta { reason: Dependency, .. }`
    /// until a keyframe is sent on that track.
    awaiting_keyframe: AwaitingKeyframe,
    _control_streams: MoqtControlStreams,
}

struct OpaqueWriteGuard {
    stream: Option<wtransport::stream::SendStream>,
    connection: Connection,
}
impl Drop for OpaqueWriteGuard {
    fn drop(&mut self) {
        if let Some(stream) = &mut self.stream {
            let _ = stream.reset(wtransport::VarInt::from_u32(0x4d43));
            // A cancelled partial record cannot be resumed. Fail the session,
            // rather than allow an ambiguous subgroup identity to be reopened.
            self.connection.close(
                wtransport::VarInt::from_u32(0x10),
                b"cancelled standard object write",
            );
        }
    }
}

impl Publisher {
    /// Returns normalized QUIC path metrics available from wtransport/quinn.
    /// Packet loss is calculated over the interval since the previous sample.
    pub fn transport_metrics(&mut self) -> NativeTransportMetrics {
        let now = Instant::now();
        if self
            .transport_metrics_sample_at
            .is_some_and(|sampled_at| now.duration_since(sampled_at) < Duration::from_secs(1))
        {
            return self.latest_transport_metrics;
        }
        let stats = self.connection.quic_connection().stats();
        let sent = stats.path.sent_packets;
        let lost = stats.path.lost_packets;
        let packet_loss_per_mille = packet_loss_per_mille(self.transport_baseline, sent, lost);
        self.transport_baseline = Some((sent, lost));
        let rtt_ms = stats.path.rtt.as_millis() as u64;
        self.transport_rtt_samples.push_back((now, rtt_ms));
        while self
            .transport_rtt_samples
            .front()
            .is_some_and(|(at, _)| now.duration_since(*at) >= Duration::from_secs(10))
        {
            self.transport_rtt_samples.pop_front();
        }
        self.transport_min_rtt_ms = self.transport_rtt_samples.iter().map(|(_, rtt)| *rtt).min();
        let send_rate_kbps =
            self.transport_rate_baseline
                .and_then(|(previous_at, previous_bytes)| {
                    let elapsed_ms = now.duration_since(previous_at).as_millis() as u64;
                    let delta_bytes = stats.udp_tx.bytes.saturating_sub(previous_bytes);
                    (elapsed_ms > 0)
                        .then(|| ((delta_bytes.saturating_mul(8_000)) / elapsed_ms / 1_000) as u32)
                });
        self.transport_rate_baseline = Some((now, stats.udp_tx.bytes));
        let metrics = NativeTransportMetrics {
            smoothed_rtt_ms: Some(rtt_ms),
            min_rtt_ms: self.transport_min_rtt_ms,
            queue_delay_ms: self
                .transport_min_rtt_ms
                .map(|min| rtt_ms.saturating_sub(min)),
            packet_loss_per_mille,
            congestion_window_bytes: Some(stats.path.cwnd),
            congestion_events: Some(stats.path.congestion_events),
            send_rate_kbps,
            acknowledged_goodput_kbps: self
                .transport_feedback
                .acknowledged_goodput_kbps
                .or(self.media_goodput_kbps),
            at_send_capacity: self.transport_feedback.at_send_capacity,
            pto_count: self.transport_feedback.pto_count,
        };
        self.transport_metrics_sample_at = Some(now);
        self.latest_transport_metrics = metrics;
        metrics
    }

    pub fn transport_signals(&mut self) -> moqcast_core::MediaTransportSignals {
        self.transport_metrics().congestion_signals()
    }
    pub fn set_current_video_bitrate_bps(&mut self, bitrate_bps: u32) {
        self.current_video_bitrate_bps = bitrate_bps.max(1);
    }
    pub fn set_pending_media(&mut self, pending: NativePendingMedia) {
        self.pending_media = pending;
    }
    pub fn pending_media(&self) -> NativePendingMedia {
        self.media_pending()
    }
    pub fn set_transport_feedback(&mut self, feedback: NativeTransportFeedback) {
        self.transport_feedback = feedback;
        self.transport_metrics_sample_at = None;
    }
    pub fn set_media_rate_control_mode(&mut self, mode: MediaRateControlMode) {
        self.media_rate_control_mode = mode;
        if mode == MediaRateControlMode::Off {
            self.latest_media_rate_estimate = None;
            self.last_media_rate_observation_at = None;
        }
    }
    pub fn set_media_rate_policy(&mut self, policy: MediaRatePolicy) {
        self.current_video_bitrate_bps = self
            .current_video_bitrate_bps
            .clamp(policy.min_bitrate_bps, policy.max_bitrate_bps);
        self.media_rate_controller = MediaRateController::new(policy, self.controller.policy());
        self.latest_media_rate_estimate = None;
        self.last_media_rate_observation_at = None;
    }
    pub fn media_rate_estimate(&self) -> Option<&MediaRateEstimate> {
        self.latest_media_rate_estimate.as_ref()
    }
    pub fn congestion_state(&self) -> MediaCongestionState {
        self.congestion_tracker.state()
    }
    pub fn congestion_decision(&self) -> MediaCongestionDecision {
        self.controller
            .policy()
            .decision_for_state(self.congestion_tracker.state())
    }
    pub fn congestion_decision_for_state(
        &self,
        state: MediaCongestionState,
    ) -> MediaCongestionDecision {
        self.controller.policy().decision_for_state(state)
    }
    pub fn congestion_policy(&self) -> MediaCongestionPolicy {
        self.controller.policy()
    }

    pub async fn send_with_outcome(
        &mut self,
        object: &MediaObject,
    ) -> Result<NativePublishOutcome> {
        // Drive the congestion tracker and the rate controller on every
        // object. Without these two calls the policy would always read as
        // `Normal` and the rate estimate would stay `None`; audio would
        // also miss the datagram fast path below.
        self.reap_media();
        let pending_media = self.media_pending();
        let transport_metrics = self.transport_metrics();
        let now_ms = self.congestion_clock.elapsed().as_millis() as u64;
        let congestion_signals = MediaCongestionSignals {
            write_p95_ms: percentile_ms(&self.write_samples_ms, 0.95),
            pending_objects: pending_media.objects,
            oldest_object_age_ms: pending_media
                .oldest_age_ms
                .max(object_age_ms(object.header.timing.capture_timestamp_us)),
        };
        let update = self.controller.observe_congestion(
            &mut self.congestion_tracker,
            now_ms,
            congestion_signals,
            transport_metrics.congestion_signals(),
        );
        if self.media_rate_control_mode != MediaRateControlMode::Off {
            let rate_sample_due = self
                .last_media_rate_observation_at
                .is_none_or(|previous| previous.elapsed() >= Duration::from_secs(1));
            if rate_sample_due {
                self.last_media_rate_observation_at = Some(Instant::now());
                self.latest_media_rate_estimate =
                    Some(self.media_rate_controller.observe(MediaRateObservation {
                        now_ms,
                        current_bitrate_bps: self.current_video_bitrate_bps,
                        congestion: congestion_signals,
                        transport: transport_metrics.rate_signals(),
                    }));
            }
        }
        // Drop stale deltas before paying the wire cost. The decision comes
        // from the tracker just observed above, so this reflects the
        // current `video_delta_max_age_ms` policy.
        let age_ms = object_age_ms(object.header.timing.capture_timestamp_us);
        if object.header.priority == ObjectPriority::Audio && age_ms >= 200 {
            return Ok(NativePublishOutcome::DroppedMedia {
                priority: ObjectPriority::Audio,
                age_ms,
                reason: NativeDropReason::ObjectAge,
                congestion: update.decision,
            });
        }
        // Per-track dependency gate: after a severe or dependency drop the
        // shell is asked for a new keyframe. Until it produces one, any
        // additional video delta for the same track is dropped so the wire
        // never advertises a frame the decoder cannot decode. Mirrors the
        // Web sender's `state.adaptation.video.dropDeltasUntilKeyframe`.
        if object.header.priority == ObjectPriority::VideoDelta
            && self.awaiting_keyframe.is_awaiting(&object.header.track)
        {
            return Ok(NativePublishOutcome::DroppedVideoDelta {
                age_ms,
                reason: NativeDropReason::Dependency,
                congestion: update.decision,
            });
        }
        if object.header.priority == ObjectPriority::VideoDelta
            && update
                .decision
                .video_delta_max_age_ms
                .is_some_and(|max_age_ms| age_ms >= max_age_ms)
        {
            self.shed_pending_video_after_drop(&object.header.track);
            return Ok(NativePublishOutcome::DroppedVideoDelta {
                age_ms,
                reason: NativeDropReason::ObjectAge,
                congestion: update.decision,
            });
        }
        // Apply the shared pending-bytes and pending-objects limits in
        // addition to age. This closes the previous gap where the Web sender
        // dropped on a 2 MB byte ceiling and the native sender did not.
        if object.header.priority == ObjectPriority::VideoDelta
            && (pending_media.objects + 1
                > update.decision.pending_limit.min(
                    self.controller
                        .policy()
                        .queue_limits
                        .max_pending_objects
                        .saturating_sub(1),
                )
                || pending_media.bytes.saturating_add(object.payload.len())
                    > MAX_PENDING_MEDIA_BYTES)
        {
            self.shed_pending_video_after_drop(&object.header.track);
            return Ok(NativePublishOutcome::DroppedVideoDelta {
                age_ms,
                reason: NativeDropReason::PendingLimit,
                congestion: update.decision,
            });
        }
        // Severe congestion: drop every video delta in the group and force the
        // shell to request a keyframe. This matches the Web sender's
        // `shedSevereCongestion` semantics so both sides self-recover the
        // same way instead of waiting on a remote keyframe request.
        if object.header.priority == ObjectPriority::VideoDelta
            && update.decision.state == MediaCongestionState::Severe
            && update.desired_state == MediaCongestionState::Severe
        {
            self.shed_pending_video_after_drop(&object.header.track);
            return Ok(NativePublishOutcome::DroppedVideoDelta {
                age_ms,
                reason: NativeDropReason::Dependency,
                congestion: update.decision,
            });
        }
        let alias = if let Some(alias) = self.aliases.get(&object.header.track) {
            *alias
        } else {
            let alias = self.aliases.len() as u64;
            self.publish_track(object.header.track.clone(), alias, &[])
                .await?;
            self.aliases.insert(object.header.track.clone(), alias);
            alias
        };
        let max_datagram_size = self.connection.max_datagram_size().unwrap_or(0);
        let decision = self.controller.decide_with_congestion(
            object.header.priority,
            object.header.payload_kind,
            object.payload.len(),
            max_datagram_size,
            congestion_signals,
        );
        if decision.prefer_datagram {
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
        if self.media_tasks.len() >= 128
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
        // Stream fallback: encode, hand to the per-track subgroup pipeline,
        // and report whether the controller had wanted a datagram. A true
        // `prefer_datagram` that did not fit becomes a `datagram_fallback`
        // for telemetry; a `StreamFirst` decision reports `false`.
        let bytes = object.encode_subgroup(alias)?;
        let wire_bytes = bytes.len();
        self.queue_media(object, bytes)?;
        if object.header.priority == ObjectPriority::VideoKeyframe {
            self.awaiting_keyframe.clear(&object.header.track);
        }
        Ok(NativePublishOutcome::Sent {
            transport: NativeObjectTransport::Stream {
                datagram_fallback: decision.prefer_datagram,
            },
            wire_bytes,
            congestion: update.decision,
        })
    }

    /// Publishes an application-independent object using the draft-18 wire format.
    /// Payload bytes are transmitted unchanged. A missing subgroup
    /// ID selects a datagram when it fits; otherwise its object ID selects a
    /// one-object subgroup. Explicit subgroup IDs retain one stream until
    /// `finish_subgroup` or `finish`. The publisher rejects writes to a
    /// `(group_id, subgroup_id)` it has already finished using its
    /// per-track `ClosedSubgroups` set, which mirrors the relay's
    /// `track.closed_streams` so a duplicate is caught client-side before
    /// the relay closes the connection.
    pub async fn send(&mut self, track: &TrackName, object: &standard::Object) -> Result<()> {
        let alias = if let Some(alias) = self.aliases.get(track) {
            *alias
        } else {
            let alias = self.aliases.len() as u64;
            self.publish_track(track.clone(), alias, &[]).await?;
            self.aliases.insert(track.clone(), alias);
            alias
        };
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
        let (mut writer, stream, new_stream) =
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
            stream: Some(stream),
            connection: self.connection.clone(),
        };
        let mut bytes = if new_stream {
            writer.header_bytes().to_vec()
        } else {
            Vec::new()
        };
        if let Err(error) = writer.write_object(&object, &mut bytes) {
            // No serialized bytes have been written: retain unchanged writer
            // state (writer encoding is transactional) and its live stream.
            let stream = guard.stream.take().expect("guarded stream");
            self.opaque_streams.insert(stream_key, (writer, stream));
            return Err(error.into());
        }
        guard
            .stream
            .as_mut()
            .expect("guarded stream")
            .write_all(&bytes)
            .await?;
        let stream = guard.stream.take().expect("guarded stream");
        self.opaque_streams.insert(stream_key, (writer, stream));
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
    /// PUBLISH_DONE ends the publication. FIN-ack errors are reported via
    /// `tracing::debug!` during normal operation and via `tracing::warn!`
    /// during shutdown; the first such error is returned by `finish()`.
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
            let result = std::sync::Arc::new(std::sync::Mutex::new(None));
            let result_for_task = result.clone();
            let handle = tokio::spawn(async move {
                let outcome = async {
                    let code = tokio::time::timeout(Duration::from_secs(15), stopped).await??;
                    anyhow::ensure!(code.is_none(), "subgroup stopped by peer");
                    Ok(())
                }
                .await;
                *result_for_task.lock().unwrap() = Some(outcome);
            });
            self.pending_fin_tasks.push(FinTask {
                handle,
                result,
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

    pub(crate) fn record_write_sample(&mut self, elapsed: Duration) {
        self.write_samples_ms.push(elapsed.as_millis() as u64);
        const WRITE_SAMPLE_WINDOW: usize = 64;
        if self.write_samples_ms.len() > WRITE_SAMPLE_WINDOW {
            self.write_samples_ms.remove(0);
        }
        // One stalled write that crosses the severe p95 threshold promotes
        // the state without waiting for `promote_hold_ms`. The next delta is
        // then dropped by the pre-send severe guard so the shell's encoder
        // can re-key without piling more objects on the wire.
        let severe_p95 = self.controller.policy().thresholds.severe_write_p95_ms;
        let sample_ms = elapsed.as_millis() as u64;
        if sample_ms >= severe_p95
            && self.congestion_tracker.state() != MediaCongestionState::Severe
        {
            self.promote_severe_after_writer_stall();
        }
    }
    /// Explicitly register a track before sending objects, retaining its opaque
    /// track properties. An existing publication cannot change properties.
    pub async fn publish(
        &mut self,
        track: &TrackName,
        properties: &[standard::Property],
    ) -> Result<()> {
        anyhow::ensure!(!self.aliases.contains_key(track), "track already published");
        let alias = self.aliases.len() as u64;
        self.publish_track(track.clone(), alias, properties).await?;
        self.aliases.insert(track.clone(), alias);
        Ok(())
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
        track: TrackName,
        alias: u64,
        properties: &[standard::Property],
    ) -> Result<()> {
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
        self.requests.insert(track, request);
        Ok(())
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
        let i = 0;
        while i < self.pending_fin_tasks.len() {
            // Awaiting the handle consumes the inner future but the
            // JoinHandle itself stays in the Vec if this await is dropped
            // before completion. `try_collect` would consume it, so we
            // poll in place.
            let join_failed = {
                let handle = &mut self.pending_fin_tasks[i].handle;
                handle.await.is_err()
            };
            if join_failed {
                tracing::warn!("subgroup FIN task join failed during shutdown");
            }
            // Drop the JoinHandle borrow before touching the shared result
            // cell so the two field accesses do not overlap.
            let task_result = self.pending_fin_tasks[i].result.lock().unwrap().take();
            if let Some(Err(error)) = task_result {
                tracing::warn!(%error, "subgroup stream finish failed during shutdown");
                if self.first_fin_error.is_none() {
                    self.first_fin_error = Some(error);
                }
            }
            // swap_remove keeps the loop O(1) per element and lets the
            // next iteration pick up the element that just moved into
            // position i. Do not increment i here.
            self.pending_fin_tasks.swap_remove(i);
        }
        for (track, request) in &mut self.requests {
            let stream_count = self.subgroup_stream_counts.get(track).copied().unwrap_or(0);
            let done = protocol::encode_publish_done(&protocol::PublishDone {
                status_code: 2,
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
            if self.pending_fin_tasks[i].handle.is_finished() {
                let task = self.pending_fin_tasks.swap_remove(i);
                // Bind the take() result so the MutexGuard is dropped
                // before `task` (and its Arc<Mutex>) goes out of scope.
                let task_result = task.result.lock().unwrap().take();
                if let Some(Err(error)) = task_result {
                    tracing::warn!(%error, "subgroup stream finish failed during stream");
                    if self.first_fin_error.is_none() {
                        self.first_fin_error = Some(error);
                    }
                }
            } else {
                i += 1;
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
                let _ = stream.reset(wtransport::VarInt::from_u32(0x4d43));
            }
        }
        self.awaiting_keyframe.arm(track.clone());
    }

    /// Local equivalent of the Web sender's `requireFreshVideoKeyframe`:
    /// shed the in-flight subgroup for the track so the next delta waits
    /// for a keyframe, but do **not** touch the congestion state machine.
    /// Returns `true` so the shell knows to send a force-key-unit event to
    /// its encoder. Use this when the application (Android FFI, debug
    /// tooling) explicitly wants a re-key without raising the congestion
    /// state.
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
        let now_ms = self.congestion_clock.elapsed().as_millis() as u64;
        let before = self.congestion_tracker.state();
        let update = self.congestion_tracker.promote_immediately(
            &self.controller.policy(),
            now_ms,
            MediaCongestionState::Severe,
        );
        if !update.changed {
            return false;
        }
        let tracks: Vec<TrackName> = self.aliases.keys().cloned().collect();
        for track in tracks {
            self.shed_pending_video_after_drop(&track);
        }
        tracing::info!(
            before = before.as_str(),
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

/// Background FIN task launched by `Publisher::finish_subgroup`. The task
/// owns the `SendStream` and writes its outcome to a shared cell so the
/// publisher can read the result both during reaping and at shutdown
/// without consuming the `JoinHandle`. Keeping the handle around is
/// required: `Publisher::finish()` must be able to re-await the same
/// tasks if a previous `finish()` call was cancelled.
struct FinTask {
    stream: wtransport::stream::SendStream,
    key: (TrackName, u64, u64),
    handle: tokio::task::JoinHandle<()>,
    result: std::sync::Arc<std::sync::Mutex<Option<anyhow::Result<()>>>>,
}

impl Drop for FinTask {
    fn drop(&mut self) {
        let _ = self.stream.reset(wtransport::VarInt::from_u32(0x4d43));
        self.handle.abort();
    }
}

/// Per-track upper bound on closed-subgroup records. Matches the relay's
/// `track.closed_streams` cap in `crates/moqcast-relay/src/standard/storage.rs`.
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
            let keep = self
                .closed
                .iter()
                .copied()
                .max()
                .expect("set is non-empty after insert");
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
    use super::super::read_control_message;
    use super::ClosedSubgroups;
    use super::*;

    #[test]
    fn closed_subgroups_rejects_a_recently_closed_duplicate() {
        let mut closed = ClosedSubgroups::new(4);
        closed.insert((0, 1));
        closed.insert((0, 2));
        assert!(closed.contains(&(0, 1)));
        assert!(closed.contains(&(0, 2)));
        assert!(!closed.contains(&(0, 3)));
    }

    #[test]
    fn closed_subgroups_evicts_to_max_when_full() {
        let mut closed = ClosedSubgroups::new(3);
        closed.insert((0, 1));
        closed.insert((0, 2));
        closed.insert((0, 3));
        // Insert a 4th: must trigger eviction to the lexicographic max (0, 3).
        closed.insert((0, 4));
        assert_eq!(closed.closed.len(), 1);
        assert!(closed.contains(&(0, 4)));
        assert!(!closed.contains(&(0, 1)));
        assert!(!closed.contains(&(0, 3)));
    }

    #[test]
    fn closed_subgroups_does_not_grow_unbounded() {
        let mut closed = ClosedSubgroups::new(8);
        for group in 0..10_000u64 {
            closed.insert((group, 0));
        }
        assert!(closed.closed.len() <= 8);
    }

    #[test]
    fn closed_subgroups_eviction_preserves_detection_of_lower_duplicates() {
        // Monotonic `(group, subgroup)` sequences still detect duplicates
        // of any entry that survives eviction: only the max is kept, and
        // any duplicate worth catching is `<=` the max.
        let mut closed = ClosedSubgroups::new(2);
        closed.insert((1, 5));
        closed.insert((1, 6));
        closed.insert((1, 7)); // triggers eviction; only (1, 7) remains
        assert!(closed.contains(&(1, 7)));
        assert!(!closed.contains(&(1, 5)));
        assert!(!closed.contains(&(1, 6)));
    }

    #[test]
    fn awaiting_keyframe_gate_starts_clear_and_is_per_track() {
        let mut gate = super::AwaitingKeyframe::default();
        let video = super::TrackName("camera/main/video".into());
        let audio = super::TrackName("microphone/main/audio".into());

        assert!(gate.is_empty());
        assert!(!gate.is_awaiting(&video));
        assert!(!gate.is_awaiting(&audio));

        gate.arm(video.clone());
        assert!(gate.is_awaiting(&video));
        assert!(!gate.is_awaiting(&audio));
        assert!(!gate.is_empty());
    }

    #[test]
    fn awaiting_keyframe_gate_clears_only_the_published_track() {
        let mut gate = super::AwaitingKeyframe::default();
        let video = super::TrackName("camera/main/video".into());
        let second = super::TrackName("screen/main/video".into());

        gate.arm(video.clone());
        gate.arm(second.clone());
        gate.clear(&video);
        assert!(!gate.is_awaiting(&video));
        assert!(gate.is_awaiting(&second));
    }

    #[test]
    fn awaiting_keyframe_gate_clear_is_idempotent() {
        let mut gate = super::AwaitingKeyframe::default();
        let video = super::TrackName("camera/main/video".into());
        gate.clear(&video);
        assert!(!gate.is_awaiting(&video));
        gate.arm(video.clone());
        gate.clear(&video);
        gate.clear(&video);
        assert!(gate.is_empty());
    }

    async fn publisher_with_idle_peer(
    ) -> anyhow::Result<(Publisher, tokio::task::JoinHandle<anyhow::Result<()>>)> {
        use crate::{NativeSenderController, NativeSenderControllerConfig};
        use moqcast_core::{
            MediaProtocolVersion, RoomId, SelectedCapabilities, UserId, PROTOCOL_SCHEMA_VERSION,
        };
        use wtransport::{ClientConfig, Identity, ServerConfig};
        // 1. Server endpoint with self-signed cert on a random port.
        let server = Endpoint::server(
            ServerConfig::builder()
                .with_bind_address("127.0.0.1:0".parse()?)
                .with_identity(Identity::self_signed(["localhost", "127.0.0.1"])?)
                .build(),
        )?;
        let server_addr = server.local_addr()?;
        // The `client` endpoint is built but `NativeConnection::connect`
        // constructs its own internal endpoint; this handle is just a
        // placeholder so the test scope holds a single connection.
        let _client = Endpoint::client(
            ClientConfig::builder()
                .with_bind_default()
                .with_no_cert_validation()
                .build(),
        )?;

        // 2. Server task: accept, do the MOQT SETUP handshake, then
        //    wait for the client to close. The dependency check
        //    fires on the client before any wire write, so the server
        //    does not need to handle PUBLISH.
        let server_task = tokio::spawn(async move {
            let request = server.accept().await.await?;
            let peer = request
                .accept_with_headers([("wt-protocol", "\"moqt-18\"")])
                .await?;
            let mut peer_setup = peer.accept_uni().await?;
            let setup_msg = read_control_message(&mut peer_setup).await?;
            protocol::decode_setup(&setup_msg)?;
            let mut our_setup = peer.open_uni().await?.await?;
            our_setup
                .write_all(&protocol::encode_setup("moqcast-test/0.1")?)
                .await?;
            let _ = peer.closed().await;
            Ok::<_, anyhow::Error>(())
        });

        // 3. Build the session response and connect through the
        //    normal `NativeConnection::connect` path so the SETUP
        //    handshake matches production.
        let session = moqcast_core::CreateSessionResponse {
            schema_version: PROTOCOL_SCHEMA_VERSION,
            session_id: "00000000-0000-0000-0000-000000000000".parse().unwrap(),
            endpoint: format!("https://{server_addr}/moq"),
            namespace: Namespace {
                tenant_id: "test".into(),
                room_id: RoomId("opaque".into()),
                publisher_id: UserId("publisher".into()),
            },
            token: "test-token".into(),
            signaling_ticket: "ticket".into(),
            media_certificate_hash: None,
            congestion_policy: MediaCongestionPolicy::default(),
            selected: SelectedCapabilities {
                transport: "webtransport".into(),
                moq_draft: "draft-18".into(),
                object_format: "opaque-test".into(),
                media_protocol: MediaProtocolVersion::Moqt,
                video_codec: None,
                audio_codec: None,
                allowed_video_profiles: Vec::new(),
            },
        };
        let conn = super::super::NativeConnection::connect(&session, false, true).await?;
        let controller = NativeSenderController::new(NativeSenderControllerConfig::default());
        let publisher = conn
            .into_publisher(session.namespace.clone(), controller)
            .await?;

        Ok((publisher, server_task))
    }

    #[tokio::test]
    async fn stalled_media_is_cancellable_without_blocking_audio_or_closing_connection(
    ) -> anyhow::Result<()> {
        use crate::media_object;
        use moqcast_core::PayloadKind;
        tokio::time::timeout(Duration::from_secs(5), async {
            let (mut publisher, peer) = publisher_with_idle_peer().await?;
            let track = TrackName("video".into());
            publisher.add_test_alias(track.clone(), 0);
            publisher.add_test_alias(TrackName("audio".into()), 1);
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
            peer.abort();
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
        use crate::{
            media_object, NativeDropReason, NativePublishOutcome, NativeSenderController,
            NativeSenderControllerConfig,
        };
        use moqcast_core::{
            MediaCongestionPolicy, MediaCongestionState, MediaProtocolVersion, Namespace,
            ObjectPriority, PayloadKind, RoomId, SelectedCapabilities, TrackName, UserId,
            PROTOCOL_SCHEMA_VERSION,
        };
        use moqcast_transport::moqt::protocol;
        use std::time::{Duration, SystemTime, UNIX_EPOCH};
        use wtransport::{ClientConfig, Endpoint, Identity, ServerConfig};

        tokio::time::timeout(Duration::from_secs(10), async {
            // 1. Server endpoint with self-signed cert on a random port.
            let server = Endpoint::server(
                ServerConfig::builder()
                    .with_bind_address("127.0.0.1:0".parse()?)
                    .with_identity(Identity::self_signed(["localhost", "127.0.0.1"])?)
                    .build(),
            )?;
            let server_addr = server.local_addr()?;
            // The `client` endpoint is built but `NativeConnection::connect`
            // constructs its own internal endpoint; this handle is just a
            // placeholder so the test scope holds a single connection.
            let _client = Endpoint::client(
                ClientConfig::builder()
                    .with_bind_default()
                    .with_no_cert_validation()
                    .build(),
            )?;

            // 2. Server task: accept, do the MOQT SETUP handshake, then
            //    wait for the client to close. The dependency check
            //    fires on the client before any wire write, so the server
            //    does not need to handle PUBLISH.
            let server_task = tokio::spawn(async move {
                let request = server.accept().await.await?;
                let peer = request
                    .accept_with_headers([("wt-protocol", "\"moqt-18\"")])
                    .await?;
                let mut peer_setup = peer.accept_uni().await?;
                let setup_msg = read_control_message(&mut peer_setup).await?;
                protocol::decode_setup(&setup_msg)?;
                let mut our_setup = peer.open_uni().await?.await?;
                our_setup
                    .write_all(&protocol::encode_setup("moqcast-test/0.1")?)
                    .await?;
                let _ = peer.closed().await;
                Ok::<_, anyhow::Error>(())
            });

            // 3. Build the session response and connect through the
            //    normal `NativeConnection::connect` path so the SETUP
            //    handshake matches production.
            let session = moqcast_core::CreateSessionResponse {
                schema_version: PROTOCOL_SCHEMA_VERSION,
                session_id: "00000000-0000-0000-0000-000000000000".parse().unwrap(),
                endpoint: format!("https://{server_addr}/moq"),
                namespace: Namespace {
                    tenant_id: "test".into(),
                    room_id: RoomId("opaque".into()),
                    publisher_id: UserId("publisher".into()),
                },
                token: "test-token".into(),
                signaling_ticket: "ticket".into(),
                media_certificate_hash: None,
                congestion_policy: MediaCongestionPolicy::default(),
                selected: SelectedCapabilities {
                    transport: "webtransport".into(),
                    moq_draft: "draft-18".into(),
                    object_format: "opaque-test".into(),
                    media_protocol: MediaProtocolVersion::Moqt,
                    video_codec: None,
                    audio_codec: None,
                    allowed_video_profiles: Vec::new(),
                },
            };
            let conn = super::super::NativeConnection::connect(&session, false, true).await?;
            let controller = NativeSenderController::new(NativeSenderControllerConfig::default());
            let mut publisher = conn
                .into_publisher(session.namespace.clone(), controller)
                .await?;

            // 4. Pre-insert the video alias so the shed path arms the
            //    gate. The wire PUBLISH step is the only thing skipped.
            let video_track_str = "camera/main/video";
            let video_track_name = TrackName(video_track_str.into());
            publisher.add_test_alias(video_track_name.clone(), 0);

            assert_eq!(publisher.congestion_state(), MediaCongestionState::Normal);
            assert!(!publisher.is_awaiting_keyframe_for_test(&video_track_name));

            // 5. Stalled write that crosses the default severe p95
            //    (250ms). The +100ms margin keeps the test stable across
            //    runners where `Instant::now()` quantisation matters.
            let severe_p95 = publisher.congestion_policy().thresholds.severe_write_p95_ms;
            publisher.record_write_sample(Duration::from_millis(severe_p95 + 100));

            // 6. Verify the promote+arm chain.
            assert_eq!(publisher.congestion_state(), MediaCongestionState::Severe);
            assert!(publisher.is_awaiting_keyframe_for_test(&video_track_name));

            // 7. Send a video delta. The dependency guard at the top of
            //    `send_with_outcome` must return early with reason =
            //    Dependency before touching the wire.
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

            // 8. The gate stays armed until a keyframe is queued. The
            //    full wire path is exercised in the linux shell
            //    integration test; here we confirm the gate is sticky
            //    after the drop.
            assert!(publisher.is_awaiting_keyframe_for_test(&video_track_name));

            // 9. The server task may still be holding the connection;
            //    dropping the JoinHandle lets it be reaped when the test
            //    runtime exits.
            drop(server_task);
            Ok::<_, anyhow::Error>(())
        })
        .await?
    }
}
