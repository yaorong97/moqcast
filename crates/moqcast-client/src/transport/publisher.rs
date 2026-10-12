//! MOQT publication, transport metrics, and sender policy application.

use anyhow::Result;
use moqcast_core::{
    MediaCongestionDecision, MediaCongestionPolicy, MediaCongestionState, MediaCongestionTracker,
    MediaRateControlMode, MediaRateController, MediaRateEstimate, MediaRatePolicy, Namespace,
    TrackName,
};
use moqcast_transport::{media::MediaObject, moqt};
use moqt::{self as standard, protocol};
use std::time::{Duration, Instant};
use wtransport::{endpoint::endpoint_side::Client as EndpointClient, Connection, Endpoint};

use crate::{
    packet_loss_per_mille, NativeObjectTransport, NativePendingMedia, NativePublishOutcome,
    NativeSenderController, NativeTransportFeedback, NativeTransportMetrics,
};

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
            retired_subgroups: std::collections::HashSet::new(),
            request_ids: moqt::RequestIdAllocator::client(),
            requests: std::collections::HashMap::new(),
            responses: Vec::new(),
            subgroup_stream_counts: std::collections::HashMap::new(),
            congestion_tracker: MediaCongestionTracker::new(0),
            transport_baseline: None,
            transport_min_rtt_ms: None,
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
    retired_subgroups: std::collections::HashSet<(TrackName, u64, u64)>,
    request_ids: moqt::RequestIdAllocator,
    requests: std::collections::HashMap<TrackName, wtransport::stream::SendStream>,
    responses: Vec<wtransport::stream::RecvStream>,
    subgroup_stream_counts: std::collections::HashMap<TrackName, u64>,
    congestion_tracker: MediaCongestionTracker,
    transport_baseline: Option<(u64, u64)>,
    transport_min_rtt_ms: Option<u64>,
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
    pending_media: NativePendingMedia,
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
        self.transport_min_rtt_ms = Some(
            self.transport_min_rtt_ms
                .map_or(rtt_ms, |min| min.min(rtt_ms)),
        );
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
            acknowledged_goodput_kbps: self.transport_feedback.acknowledged_goodput_kbps,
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
        self.pending_media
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
        let opaque = object.to_object();
        let mut writer = standard::SubgroupWriter::new(
            standard::SubgroupHeader {
                track_alias: self
                    .aliases
                    .get(&object.header.track)
                    .copied()
                    .unwrap_or(self.aliases.len() as u64),
                group_id: opaque.group_id,
                subgroup_id: standard::SubgroupIdMode::Explicit(opaque.object_id),
                priority: Some(opaque.priority),
                properties: true,
                end_of_group: false,
                first_object: false,
            },
            standard::Limits::default(),
        )?;
        let mut bytes = writer.header_bytes().to_vec();
        writer.write_object(&opaque, &mut bytes)?;
        let started = Instant::now();
        self.send(&object.header.track, &opaque).await?;
        self.finish_subgroup(&object.header.track, opaque.group_id, opaque.object_id)
            .await?;
        self.record_write_sample(started.elapsed());
        Ok(NativePublishOutcome::Sent {
            transport: NativeObjectTransport::Stream {
                datagram_fallback: false,
            },
            wire_bytes: bytes.len(),
            congestion: self.congestion_decision(),
        })
    }

    /// Publishes an application-independent object using the draft-18 wire format.
    /// Payload bytes are transmitted unchanged. A missing subgroup
    /// ID selects a datagram when it fits; otherwise its object ID selects a
    /// one-object subgroup. Explicit subgroup IDs retain one stream until
    /// finish_subgroup or finish, and cannot be reopened after retirement.
    pub async fn send(&mut self, track: &TrackName, object: &standard::Object) -> Result<()> {
        let alias = if let Some(alias) = self.aliases.get(track) {
            *alias
        } else {
            let alias = self.aliases.len() as u64;
            self.publish_track(track.clone(), alias).await?;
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
        let key = (track.clone(), object.group_id, subgroup);
        anyhow::ensure!(
            !self.retired_subgroups.contains(&key),
            "standard subgroup has already been retired"
        );
        anyhow::ensure!(
            self.retired_subgroups.len() < 65536,
            "standard subgroup identity budget exhausted; reconnect"
        );
        let (mut writer, stream, new_stream) =
            if let Some((writer, stream)) = self.opaque_streams.remove(&key) {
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
            self.opaque_streams.insert(key, (writer, stream));
            return Err(error.into());
        }
        self.retired_subgroups.insert(key.clone());
        guard
            .stream
            .as_mut()
            .expect("guarded stream")
            .write_all(&bytes)
            .await?;
        let stream = guard.stream.take().expect("guarded stream");
        self.retired_subgroups.remove(&key);
        self.opaque_streams.insert(key, (writer, stream));
        if implicit || object.status != standard::ObjectStatus::Normal {
            self.finish_subgroup(track, object.group_id, subgroup)
                .await?;
        }
        Ok(())
    }

    /// Finishes an explicitly selected subgroup; subsequent reopening is rejected.
    pub async fn finish_subgroup(
        &mut self,
        track: &TrackName,
        group_id: u64,
        subgroup_id: u64,
    ) -> Result<()> {
        let key = (track.clone(), group_id, subgroup_id);
        if let Some((_, mut stream)) = self.opaque_streams.remove(&key) {
            self.retired_subgroups.insert(key);
            if let Err(error) = stream.finish().await {
                let _ = stream.reset(wtransport::VarInt::from_u32(0x4d43));
                return Err(error.into());
            }
        }
        Ok(())
    }

    fn record_write_sample(&mut self, elapsed: Duration) {
        self.write_samples_ms.push(elapsed.as_millis() as u64);
        const WRITE_SAMPLE_WINDOW: usize = 64;
        if self.write_samples_ms.len() > WRITE_SAMPLE_WINDOW {
            self.write_samples_ms.remove(0);
        }
    }
    async fn publish_track(&mut self, track: TrackName, alias: u64) -> Result<()> {
        let (mut request, mut response) = self.connection.open_bi().await?.await?;
        request
            .write_all(&protocol::encode_publish(&protocol::Request {
                request_id: self.request_ids.next()?,
                namespace: protocol::business_namespace(&self.namespace),
                track: track.0.as_bytes().to_vec(),
                track_alias: Some(alias),
                parameters: Vec::new(),
                track_properties: Vec::new(),
            })?)
            .await?;
        protocol::decode_request_ok(&read_control_message(&mut response).await?)?;
        self.responses.push(response);
        self.requests.insert(track, request);
        Ok(())
    }
    pub async fn finish(&mut self) -> Result<()> {
        let subgroups: Vec<_> = self.opaque_streams.keys().cloned().collect();
        for (track, group, subgroup) in subgroups {
            self.finish_subgroup(&track, group, subgroup).await?;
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
        Ok(())
    }
    pub fn endpoint(&self) -> &Endpoint<EndpointClient> {
        &self.endpoint
    }
}
