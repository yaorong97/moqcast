//! MOQT publication, transport metrics, and sender policy application.

use anyhow::{Context, Result};
use moqcast_core::{
    MediaCongestionDecision, MediaCongestionPolicy, MediaCongestionSignals, MediaCongestionState,
    MediaCongestionTracker, MediaRateControlMode, MediaRateController, MediaRateEstimate,
    MediaRateObservation, MediaRatePolicy, Namespace, ObjectPriority, TrackName,
};
use moqcast_transport::{media::MediaObject, moqt};
use std::time::{Duration, Instant};
use wtransport::{endpoint::endpoint_side::Client as EndpointClient, Connection, Endpoint};

use crate::{
    object_age_ms, packet_loss_per_mille, percentile_ms, NativeObjectTransport, NativePendingMedia,
    NativePublishOutcome, NativeSenderController, NativeTransportFeedback, NativeTransportMetrics,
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
            request_ids: moqt::RequestIdAllocator::client(),
            requests: std::collections::HashMap::new(),
            subgroup_stream_counts: std::collections::HashMap::new(),
            congestion_tracker: MediaCongestionTracker::new(0),
            congestion_clock: Instant::now(),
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
    request_ids: moqt::RequestIdAllocator,
    requests: std::collections::HashMap<TrackName, wtransport::stream::SendStream>,
    subgroup_stream_counts: std::collections::HashMap<TrackName, u64>,
    congestion_tracker: MediaCongestionTracker,
    congestion_clock: Instant,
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
    pub async fn send(&mut self, object: &MediaObject) -> Result<()> {
        self.send_with_outcome(object).await.map(|_| ())
    }

    pub async fn send_with_outcome(
        &mut self,
        object: &MediaObject,
    ) -> Result<NativePublishOutcome> {
        let track = object.header.track.clone();
        let alias = if let Some(alias) = self.aliases.get(&track) {
            *alias
        } else {
            let alias = self.aliases.len() as u64;
            self.publish_track(track.clone(), alias).await?;
            self.aliases.insert(track.clone(), alias);
            alias
        };
        let transport_metrics = self.transport_metrics();
        let congestion_signals = MediaCongestionSignals {
            write_p95_ms: percentile_ms(&self.write_samples_ms, 0.95),
            pending_objects: self.pending_media.objects,
            oldest_object_age_ms: self
                .pending_media
                .oldest_age_ms
                .max(object_age_ms(object.header.timing.capture_timestamp_us)),
        };
        let update = self.controller.observe_congestion(
            &mut self.congestion_tracker,
            self.congestion_clock.elapsed().as_millis() as u64,
            congestion_signals,
            transport_metrics.congestion_signals(),
        );
        let now = Instant::now();
        let rate_sample_due = self.media_rate_control_mode != MediaRateControlMode::Off
            && self
                .last_media_rate_observation_at
                .is_none_or(|previous| now.duration_since(previous) >= Duration::from_secs(1));
        if rate_sample_due {
            self.last_media_rate_observation_at = Some(now);
            self.latest_media_rate_estimate =
                Some(self.media_rate_controller.observe(MediaRateObservation {
                    now_ms: self.congestion_clock.elapsed().as_millis() as u64,
                    current_bitrate_bps: self.current_video_bitrate_bps,
                    congestion: congestion_signals,
                    transport: transport_metrics.rate_signals(),
                }));
        }
        let age_ms = object_age_ms(object.header.timing.capture_timestamp_us);
        if object.header.priority == ObjectPriority::VideoDelta
            && update
                .decision
                .video_delta_max_age_ms
                .is_some_and(|max_age_ms| age_ms >= max_age_ms)
        {
            return Ok(NativePublishOutcome::DroppedVideoDelta {
                age_ms,
                congestion: update.decision,
            });
        }
        let max_datagram_size = self.connection.max_datagram_size().unwrap_or(0);
        let decision = self.controller.decide_with_media_decision(
            object.header.priority,
            object.header.payload_kind,
            object.payload.len(),
            max_datagram_size,
            update.decision,
        );
        let datagram = if decision.prefer_datagram {
            Some(object.encode_object_datagram(alias)?)
        } else {
            None
        };
        if let Some(datagram) = datagram.filter(|bytes| bytes.len() <= max_datagram_size) {
            let started = Instant::now();
            self.connection
                .send_datagram(&datagram)
                .context("send MOQT object datagram")?;
            self.record_write_sample(started.elapsed());
            return Ok(NativePublishOutcome::Sent {
                transport: NativeObjectTransport::Datagram,
                wire_bytes: datagram.len(),
                congestion: update.decision,
            });
        }
        let started = Instant::now();
        let bytes = object.encode_subgroup(alias)?;
        let mut stream = self.connection.open_uni().await?.await?;
        // Count every opened stream, including ones subsequently reset.
        *self.subgroup_stream_counts.entry(track).or_default() += 1;
        let result = async {
            stream
                .write_all(&bytes)
                .await
                .context("write MOQT subgroup object")?;
            stream
                .finish()
                .await
                .context("finish MOQT subgroup object")?;
            Ok::<_, anyhow::Error>(())
        }
        .await;
        if result.is_err() {
            let _ = stream.reset(wtransport::VarInt::from_u32(0x4d43));
        }
        result?;
        self.record_write_sample(started.elapsed());
        Ok(NativePublishOutcome::Sent {
            transport: NativeObjectTransport::Stream {
                datagram_fallback: decision.prefer_datagram,
            },
            wire_bytes: bytes.len(),
            congestion: update.decision,
        })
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
            .write_all(&moqt::encode_publish(&moqt::Request {
                request_id: self.request_ids.next()?,
                namespace: self.namespace.clone(),
                track: track.clone(),
                track_alias: Some(alias),
                parameters: Vec::new(),
                track_properties: Vec::new(),
            })?)
            .await?;
        moqt::decode_publish_ok(&read_control_message(&mut response).await?)?;
        self.requests.insert(track, request);
        Ok(())
    }
    pub async fn finish(&mut self) -> Result<()> {
        for (track, request) in &mut self.requests {
            let done = moqt::encode_publish_done(&moqt::PublishDone {
                status_code: moqt::PUBLISH_DONE_TRACK_ENDED,
                stream_count: self.subgroup_stream_counts.get(track).copied().unwrap_or(0),
                reason: "publisher finished".into(),
            })?;
            request.write_all(&done).await?;
            request.finish().await?;
        }
        self.requests.clear();
        self.subgroup_stream_counts.clear();
        Ok(())
    }
    pub fn endpoint(&self) -> &Endpoint<EndpointClient> {
        &self.endpoint
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use moqcast_core::{MediaObjectHeader, MediaObjectTiming, PayloadKind, RoomId, UserId};
    use wtransport::{ClientConfig, Identity, ServerConfig};

    #[tokio::test]
    async fn each_object_finishes_its_own_stream_and_publish_done_counts_them() -> Result<()> {
        tokio::time::timeout(Duration::from_secs(10), async {
            let server = Endpoint::server(
                ServerConfig::builder()
                    .with_bind_address("127.0.0.1:0".parse()?)
                    .with_identity(Identity::self_signed(["localhost", "127.0.0.1"])?)
                    .build(),
            )?;
            let endpoint = Endpoint::client(
                ClientConfig::builder()
                    .with_bind_default()
                    .with_no_cert_validation()
                    .build(),
            )?;
            let url = format!("https://{}/moq", server.local_addr()?);
            let (connection, peer) = tokio::try_join!(
                async { Ok::<_, anyhow::Error>(endpoint.connect(url).await?) },
                async { Ok::<_, anyhow::Error>(server.accept().await.await?.accept().await?) },
            )?;
            let (control_streams, peer_control) = tokio::try_join!(
                super::super::establish_moqt_session(&connection),
                super::super::establish_moqt_session(&peer),
            )?;
            let native = NativeConnection {
                connection,
                endpoint,
                control_streams,
            };
            let mut publisher = native
                .into_publisher(
                    Namespace {
                        tenant_id: "test".into(),
                        room_id: RoomId("two-fin".into()),
                        publisher_id: UserId("publisher".into()),
                    },
                    NativeSenderController::new(crate::NativeSenderControllerConfig::default()),
                )
                .await?;
            let receiver = tokio::spawn(async move {
                let _control = peer_control;
                let (mut response, mut request) = peer.accept_bi().await?;
                let _publish = read_control_message(&mut request).await?;
                response.write_all(&moqt::encode_publish_ok()?).await?;
                for sequence in 0..2 {
                    let mut stream = peer.accept_uni().await?;
                    let mut bytes = Vec::new();
                    let mut buffer = [0; 4096];
                    while let Some(read) = stream.read(&mut buffer).await? {
                        bytes.extend_from_slice(&buffer[..read]);
                    }
                    let object = moqt::decode_subgroup(&bytes)?;
                    assert_eq!(object.object_id, sequence);
                }
                let done = moqt::decode_publish_done(&read_control_message(&mut request).await?)?;
                assert_eq!(done.stream_count, 2);
                let mut byte = [0];
                assert!(request.read(&mut byte).await?.is_none());
                Ok::<_, anyhow::Error>(())
            });
            for sequence in 0..2 {
                publisher
                    .send(&MediaObject {
                        header: MediaObjectHeader {
                            track: TrackName("video".into()),
                            group_id: 1,
                            object_id: sequence,
                            sequence,
                            timing: MediaObjectTiming::legacy(0),
                            duration_us: None,
                            priority: ObjectPriority::VideoKeyframe,
                            payload_kind: PayloadKind::EncodedVideoChunk,
                        },
                        payload: vec![42; 40_000],
                    })
                    .await?;
            }
            publisher.finish().await?;
            receiver.await??;
            Ok::<_, anyhow::Error>(())
        })
        .await?
    }
}
