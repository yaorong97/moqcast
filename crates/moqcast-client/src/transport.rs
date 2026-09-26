//! MOQT/WebTransport publishing and subscription primitives.
//!
//! This module intentionally owns the QUIC endpoint and control streams. The
//! higher-level session module only coordinates signaling and exposes these
//! primitives to platform shells.

use anyhow::{Context, Result};
use moqcast_core::{
    MediaCongestionDecision, MediaCongestionPolicy, MediaCongestionSignals, MediaCongestionState,
    MediaCongestionTracker, MediaRateControlMode, MediaRateController, MediaRateEstimate,
    MediaRateObservation, MediaRatePolicy, Namespace, ObjectPriority, TrackName,
};
use moqcast_transport::{moqt, MediaObject};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use wtransport::{endpoint::endpoint_side::Client as EndpointClient, Connection, Endpoint};

use crate::{
    object_age_ms, packet_loss_per_mille, percentile_ms, NativeObjectTransport, NativePendingMedia,
    NativePublishOutcome, NativeSenderController, NativeTransportFeedback, NativeTransportMetrics,
};

pub(crate) const RECEIVE_CHANNEL_CAPACITY: usize = 128;

pub(crate) struct NativeConnection {
    pub(crate) connection: Connection,
    // Keep the endpoint alive for the entire QUIC session.
    pub(crate) endpoint: Endpoint<EndpointClient>,
    // The control stream must remain open for the lifetime of the session.
    pub(crate) control_streams: MoqtControlStreams,
}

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
            subgroup_streams: std::collections::HashMap::new(),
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

    pub(crate) async fn into_subscriber(
        self,
        namespace: Namespace,
        track: &str,
    ) -> Result<Subscriber> {
        let (mut request, mut response) = self.connection.open_bi().await?.await?;
        let mut request_ids = moqt::RequestIdAllocator::client();
        let subscribe_request_id = request_ids.next()?;
        let subscribe = moqt::Request {
            request_id: subscribe_request_id,
            namespace,
            track: TrackName(track.to_string()),
            track_alias: None,
            parameters: Vec::new(),
            track_properties: Vec::new(),
        };
        request
            .write_all(&moqt::encode_subscribe(&subscribe)?)
            .await?;
        request.finish().await?;
        let alias = moqt::decode_subscribe_ok(&read_control_message(&mut response).await?)?;
        let (tx, rx) = mpsc::channel(RECEIVE_CHANNEL_CAPACITY);
        let connection = self.connection.clone();
        let track = TrackName(track.to_string());
        let datagram_connection = self.connection.clone();
        let datagram_track = track.clone();
        let datagram_sender = tx.clone();
        let stream_track = track.clone();
        let stream_sender = tx.clone();
        tokio::spawn(
            async move { receive_media(connection, stream_track, alias, stream_sender).await },
        );
        tokio::spawn(async move {
            receive_datagrams(datagram_connection, datagram_track, alias, datagram_sender).await
        });
        let fetch_connection = self.connection.clone();
        let fetch_request_id = request_ids.next()?;
        tokio::spawn(async move {
            request_joining_fetch(fetch_connection, fetch_request_id, subscribe_request_id).await
        });
        Ok(Subscriber {
            receiver: rx,
            connection: self.connection,
            endpoint: self.endpoint,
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
    subgroup_streams: std::collections::HashMap<TrackName, wtransport::stream::SendStream>,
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
                .map_or(true, |previous| {
                    now.duration_since(previous) >= Duration::from_secs(1)
                });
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
            Some(moqt::encode_object_datagram(
                &object.to_object_datagram(alias)?,
            )?)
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
        let bytes = moqt::encode_subgroup(&object.to_subgroup(alias)?)?;
        if !self.subgroup_streams.contains_key(&track) {
            self.subgroup_streams
                .insert(track.clone(), self.connection.open_uni().await?.await?);
        }
        self.subgroup_streams
            .get_mut(&track)
            .expect("subgroup stream is inserted above")
            .write_all(&bytes)
            .await
            .context("write MOQT subgroup object")?;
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
        for stream in self.subgroup_streams.values_mut() {
            stream
                .finish()
                .await
                .context("finish MOQT subgroup stream")?;
        }
        for (track, request) in &mut self.requests {
            let done = moqt::encode_publish_done(&moqt::PublishDone {
                status_code: moqt::PUBLISH_DONE_TRACK_ENDED,
                stream_count: u64::from(self.subgroup_streams.contains_key(track)),
                reason: "publisher finished".into(),
            })?;
            request.write_all(&done).await?;
            request.finish().await?;
        }
        self.requests.clear();
        self.subgroup_streams.clear();
        Ok(())
    }
    pub fn endpoint(&self) -> &Endpoint<EndpointClient> {
        &self.endpoint
    }
}

pub struct Subscriber {
    receiver: mpsc::Receiver<MediaObject>,
    connection: Connection,
    endpoint: Endpoint<EndpointClient>,
    _control_streams: MoqtControlStreams,
}
pub(crate) struct MoqtControlStreams {
    _send: wtransport::stream::SendStream,
    _receive: wtransport::stream::RecvStream,
}

pub(crate) async fn establish_moqt_session(connection: &Connection) -> Result<MoqtControlStreams> {
    let mut control = connection.open_uni().await?.await?;
    control
        .write_all(&moqt::encode_setup(&moqt::Setup {
            implementation: "moqcast-native/0.1".into(),
        })?)
        .await?;
    let mut peer_control = connection.accept_uni().await?;
    let _setup = moqt::decode_setup(&read_control_message(&mut peer_control).await?)?;
    Ok(MoqtControlStreams {
        _send: control,
        _receive: peer_control,
    })
}
async fn read_control_message(stream: &mut wtransport::stream::RecvStream) -> Result<Vec<u8>> {
    let mut first = [0_u8; 1];
    stream.read_exact(&mut first).await?;
    let varint_len = 1_usize << (first[0] >> 6);
    let mut message = first.to_vec();
    if varint_len > 1 {
        let mut rest = vec![0_u8; varint_len - 1];
        stream.read_exact(&mut rest).await?;
        message.extend_from_slice(&rest);
    }
    let mut length = [0_u8; 2];
    stream.read_exact(&mut length).await?;
    let body_len = u16::from_be_bytes(length) as usize;
    message.extend_from_slice(&length);
    let mut body = vec![0_u8; body_len];
    stream.read_exact(&mut body).await?;
    message.extend_from_slice(&body);
    Ok(message)
}
impl Subscriber {
    pub async fn next(&mut self) -> Option<MediaObject> {
        self.receiver.recv().await
    }
    pub fn connection(&self) -> &Connection {
        &self.connection
    }
    pub fn endpoint(&self) -> &Endpoint<EndpointClient> {
        &self.endpoint
    }
}
async fn receive_media(
    connection: Connection,
    track: TrackName,
    alias: u64,
    sender: mpsc::Sender<MediaObject>,
) {
    loop {
        let Ok(mut stream) = connection.accept_uni().await else {
            break;
        };
        let Ok(bytes) = read_all_stream(&mut stream).await else {
            continue;
        };
        if let Ok((_, objects)) = moqt::decode_fetch_stream(&bytes) {
            for subgroup in objects {
                let Ok(object) = MediaObject::from_subgroup(track.clone(), subgroup) else {
                    continue;
                };
                if sender.send(object).await.is_err() {
                    return;
                }
            }
        } else {
            let Ok(subgroup) = moqt::decode_subgroup(&bytes) else {
                continue;
            };
            if subgroup.track_alias != alias {
                continue;
            }
            let Ok(object) = MediaObject::from_subgroup(track.clone(), subgroup) else {
                continue;
            };
            if sender.send(object).await.is_err() {
                return;
            }
        }
    }
}
async fn receive_datagrams(
    connection: Connection,
    track: TrackName,
    alias: u64,
    sender: mpsc::Sender<MediaObject>,
) {
    loop {
        let Ok(datagram) = connection.receive_datagram().await else {
            break;
        };
        let Ok(object_datagram) = moqt::decode_object_datagram(&datagram.payload()) else {
            continue;
        };
        if object_datagram.track_alias != alias {
            continue;
        }
        let Ok(object) = MediaObject::from_object_datagram(track.clone(), object_datagram) else {
            continue;
        };
        if sender.send(object).await.is_err() {
            return;
        }
    }
}
async fn request_joining_fetch(connection: Connection, request_id: u64, joining_request_id: u64) {
    let Ok(opening) = connection.open_bi().await else {
        return;
    };
    let Ok((mut request, mut response)) = opening.await else {
        return;
    };
    let fetch = moqt::JoiningFetch {
        request_id,
        joining_request_id,
        joining_start_groups: 0,
    };
    if request
        .write_all(&moqt::encode_joining_fetch(&fetch).unwrap_or_default())
        .await
        .is_err()
    {
        return;
    }
    if request.finish().await.is_err() {
        return;
    }
    if moqt::decode_fetch_ok(&read_all_stream(&mut response).await.unwrap_or_default()).is_err() {
        return;
    }
}
async fn read_all_stream(stream: &mut wtransport::stream::RecvStream) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    let mut buffer = vec![0_u8; 16 * 1024];
    while let Some(read) = stream.read(&mut buffer).await? {
        output.extend_from_slice(&buffer[..read]);
        if output.len() > 16 * 1024 * 1024 {
            anyhow::bail!("MOQT stream is too large");
        }
    }
    Ok(output)
}
