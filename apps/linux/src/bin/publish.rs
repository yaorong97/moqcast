//! Linux native camera publisher for the current MoqCast Web MVP.
//!
//! GStreamer owns capture and encoding. A TOML config file describes session,
//! track names, source nodes, encoder selection, and media parameters so the
//! Linux shell can swap x64/arm64-friendly source and encoder nodes without
//! rewriting the publishing loop.

#[cfg(target_os = "linux")]
mod linux {
    use anyhow::{anyhow, bail, Context, Result};
    use clap::Parser;
    use gstreamer as gst;
    use gstreamer::prelude::*;
    use gstreamer_app as gst_app;
    use moqcast_client::{
        encode_mca1_audio_payload,
        ensure_supported_audio_codec as sdk_ensure_supported_audio_codec,
        ensure_supported_video_codec as sdk_ensure_supported_video_codec, media_object,
        normalize_codec_name, AudioPayloadConfig, NativeAudioProfile, NativeClient,
        NativeClientConfig, NativeObjectTransport, NativePendingMedia, NativePublishOutcome,
        NativePublisherControlEvent, NativePublisherSession, NativePublisherSessionConfig,
        NativePublisherTelemetryReport, NativeReconnectPolicy, NativeSenderControllerConfig,
        NativeVideoProfile, VideoDeltaTransportMode,
    };
    use moqcast_core::{
        MediaCongestionDecision, MediaCongestionState, MediaRateControlMode, MediaRateEstimate,
        ObjectPriority, PayloadKind,
    };
    use serde::Deserialize;
    use std::collections::BTreeMap;
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    };
    use std::thread;
    use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
    use tokio::sync::mpsc;

    const DEFAULT_CONFIG_PATH: &str = "apps/linux/config/publish.toml";
    const VIDEO_CAPTURE_QUEUE_CAPACITY: usize = 4;
    const AUDIO_CAPTURE_QUEUE_CAPACITY: usize = 128;
    const VIDEO_DEBUG_LOG_INTERVAL: u64 = 30;
    const AUDIO_DEBUG_LOG_INTERVAL: u64 = 50;
    const DEBUG_PREFIX_LEN: usize = 12;
    const TELEMETRY_REPORT_INTERVAL: Duration = Duration::from_secs(10);

    #[derive(Debug, Parser)]
    #[command(name = "moqcast-linux-publish")]
    struct Args {
        #[arg(long, default_value = DEFAULT_CONFIG_PATH)]
        config: PathBuf,
    }

    #[derive(Debug, Deserialize)]
    struct PublishConfig {
        session: SessionConfig,
        #[serde(default)]
        transport: TransportConfig,
        #[serde(default)]
        rate_control: RateControlConfig,
        video: VideoPublishConfig,
        #[serde(default)]
        audio: Option<AudioPublishConfig>,
    }

    #[derive(Debug, Default, Deserialize)]
    struct TransportConfig {
        #[serde(default)]
        video_delta_mode: VideoDeltaTransportModeConfig,
    }

    #[derive(Debug, Deserialize)]
    struct RateControlConfig {
        #[serde(default)]
        mode: MediaRateControlMode,
    }

    impl Default for RateControlConfig {
        fn default() -> Self {
            Self {
                mode: MediaRateControlMode::Shadow,
            }
        }
    }

    #[derive(Clone, Copy, Debug, Default, Deserialize)]
    #[serde(rename_all = "snake_case")]
    enum VideoDeltaTransportModeConfig {
        #[default]
        StreamFirst,
        DatagramFirst,
    }

    impl From<VideoDeltaTransportModeConfig> for VideoDeltaTransportMode {
        fn from(value: VideoDeltaTransportModeConfig) -> Self {
            match value {
                VideoDeltaTransportModeConfig::StreamFirst => VideoDeltaTransportMode::StreamFirst,
                VideoDeltaTransportModeConfig::DatagramFirst => {
                    VideoDeltaTransportMode::DatagramFirst
                }
            }
        }
    }

    #[derive(Debug, Deserialize)]
    struct SessionConfig {
        signaling_url: String,
        tenant_id: String,
        room_id: String,
        user_id: String,
        #[serde(default)]
        insecure: bool,
    }

    #[derive(Debug, Deserialize)]
    struct VideoPublishConfig {
        #[serde(default = "default_video_track")]
        track: String,
        source: ElementNodeConfig,
        encoding: VideoEncodingConfig,
    }

    #[derive(Debug, Deserialize)]
    struct AudioPublishConfig {
        #[serde(default = "default_audio_enabled")]
        enabled: bool,
        #[serde(default = "default_audio_track")]
        track: String,
        source: Option<ElementNodeConfig>,
        encoding: Option<AudioEncodingConfig>,
    }

    #[derive(Debug, Deserialize)]
    struct ElementNodeConfig {
        factory: String,
        #[serde(default)]
        properties: BTreeMap<String, toml::Value>,
    }

    #[derive(Debug, Deserialize)]
    struct VideoEncodingConfig {
        codec: String,
        width: u32,
        height: u32,
        fps: u32,
        bitrate_bps: u32,
        #[serde(default)]
        encoder_factory: Option<String>,
        #[serde(default)]
        encoder_properties: BTreeMap<String, toml::Value>,
    }

    #[derive(Debug, Deserialize)]
    struct AudioEncodingConfig {
        codec: String,
        sample_rate: u32,
        channels: u8,
        bitrate_bps: u32,
        frame_duration_ms: u32,
        #[serde(default)]
        encoder_factory: Option<String>,
        #[serde(default)]
        encoder_properties: BTreeMap<String, toml::Value>,
    }

    fn default_video_track() -> String {
        "camera/main/video".to_string()
    }

    fn default_audio_track() -> String {
        "microphone/main/audio".to_string()
    }

    fn default_audio_enabled() -> bool {
        true
    }

    #[tokio::main]
    pub async fn run() -> Result<()> {
        let args = Args::parse();
        let config = load_config(&args.config)?;

        let signaling_url = reqwest::Url::parse(&config.session.signaling_url)
            .context("invalid session.signaling_url")?;
        let mut client_config = NativeClientConfig::new(signaling_url);
        client_config.allow_insecure_certificate = config.session.insecure;
        let client = NativeClient::new(client_config);

        let (video_sender, video_receiver) = mpsc::channel(VIDEO_CAPTURE_QUEUE_CAPACITY);
        let (audio_sender, audio_receiver) = mpsc::channel(AUDIO_CAPTURE_QUEUE_CAPACITY);
        let queued_capture_bytes = Arc::new(AtomicUsize::new(0));
        let mut video_capture =
            VideoCapture::start(&config, video_sender, Arc::clone(&queued_capture_bytes))?;
        let mut audio_capture = if audio_enabled(&config) {
            Some(AudioCapture::start(
                &config,
                audio_sender,
                Arc::clone(&queued_capture_bytes),
            )?)
        } else {
            None
        };

        println!(
            "publishing video source={} codec={} {}x{}@{}fps bitrate={}bps rate_control={}{}",
            config.video.source.factory,
            normalized_video_codec(&config.video.encoding),
            config.video.encoding.width,
            config.video.encoding.height,
            config.video.encoding.fps,
            config.video.encoding.bitrate_bps,
            config.rate_control.mode.as_str(),
            if audio_enabled(&config) {
                format!(
                    " + audio {} {}Hz/{}ch",
                    normalized_audio_codec(audio_encoding(&config)?),
                    audio_encoding(&config)?.sample_rate,
                    audio_encoding(&config)?.channels
                )
            } else {
                String::new()
            }
        );
        let mut video_receiver = video_receiver;
        let mut audio_receiver = audio_receiver;
        let reconnect = NativeReconnectPolicy::default();
        let mut attempt = 0;
        let result = loop {
            match client
                .start_publisher_session(publisher_session_config(&config)?)
                .await
            {
                Ok(mut publisher_session) => {
                    attempt = 0;
                    publisher_session.set_media_rate_control_mode(config.rate_control.mode);
                    println!(
                        "publisher session connected publisher_id={}; endpoint={}; viewers can subscribe to {}",
                        publisher_session.publisher_id(),
                        publisher_session.endpoint(),
                        config.video.track,
                    );
                    let session_result = send_capture(
                        &mut video_receiver,
                        &mut audio_receiver,
                        &mut publisher_session,
                        &mut video_capture,
                        &config,
                        Arc::clone(&queued_capture_bytes),
                    )
                    .await;
                    let finish_result = publisher_session.finish().await;
                    match session_result {
                        Ok(()) => break finish_result,
                        Err(error) => eprintln!("publisher connection ended: {error:#}"),
                    }
                }
                Err(error) => eprintln!("publisher connection failed: {error:#}"),
            }
            let delay = reconnect.delay_for_attempt(attempt);
            attempt = attempt.saturating_add(1);
            eprintln!("retrying publisher session in {} ms", delay.as_millis());
            tokio::select! {
                _ = tokio::signal::ctrl_c() => break Ok(()),
                _ = tokio::time::sleep(delay) => {}
            }
        };

        video_capture.shutdown();
        if let Some(capture) = audio_capture.as_mut() {
            capture.shutdown();
        }
        result
    }

    fn load_config(path: &Path) -> Result<PublishConfig> {
        let raw = fs::read_to_string(path)
            .with_context(|| format!("read publish config {}", path.display()))?;
        let config: PublishConfig =
            toml::from_str(&raw).with_context(|| format!("parse TOML {}", path.display()))?;
        validate_config(&config)?;
        Ok(config)
    }

    fn validate_config(config: &PublishConfig) -> Result<()> {
        if config.video.track.trim().is_empty() {
            bail!("video.track must not be empty");
        }
        if config.video.encoding.width == 0 || config.video.encoding.height == 0 {
            bail!("video.encoding width and height must be greater than zero");
        }
        if config.video.encoding.fps == 0 {
            bail!("video.encoding.fps must be greater than zero");
        }
        if config.video.encoding.bitrate_bps == 0 {
            bail!("video.encoding.bitrate_bps must be greater than zero");
        }
        ensure_supported_video_codec(&config.video.encoding)?;

        if let Some(audio) = enabled_audio(config)? {
            if audio.track.trim().is_empty() {
                bail!("audio.track must not be empty");
            }
            let encoding = audio
                .encoding
                .as_ref()
                .ok_or_else(|| anyhow!("audio.encoding is required when audio is enabled"))?;
            if encoding.sample_rate == 0 {
                bail!("audio.encoding.sample_rate must be greater than zero");
            }
            if encoding.channels == 0 {
                bail!("audio.encoding.channels must be greater than zero");
            }
            if encoding.frame_duration_ms == 0 {
                bail!("audio.encoding.frame_duration_ms must be greater than zero");
            }
            if encoding.sample_rate > u16::MAX as u32 {
                bail!("audio.encoding.sample_rate must fit into 16 bits for MCA1");
            }
            ensure_supported_audio_codec(encoding)?;
        }

        Ok(())
    }

    async fn send_capture(
        video_samples: &mut mpsc::Receiver<CapturedFrame>,
        audio_samples: &mut mpsc::Receiver<CapturedFrame>,
        publisher_session: &mut NativePublisherSession,
        video_capture: &mut VideoCapture,
        config: &PublishConfig,
        queued_capture_bytes: Arc<AtomicUsize>,
    ) -> Result<()> {
        let mut group_id = 0_u64;
        let mut video_object_id = 0_u64;
        let mut video_sequence = 0_u64;
        let mut audio_object_id = 0_u64;
        let mut audio_sequence = 0_u64;
        let video_track = config.video.track.as_str();
        let default_video_duration_us = 1_000_000 / config.video.encoding.fps as u64;
        let audio_track = enabled_audio(config)?
            .map(|audio| audio.track.as_str())
            .unwrap_or("microphone/main/audio");
        let default_audio_duration_us = enabled_audio(config)?
            .map(|audio| audio_default_duration_us(audio.encoding.as_ref().expect("validated")))
            .unwrap_or(20_000);
        let started_at = Instant::now();
        let mut metrics = PublisherMetrics::default();
        let mut telemetry_tick = tokio::time::interval(TELEMETRY_REPORT_INTERVAL);
        telemetry_tick.tick().await;

        loop {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {
                    return Ok(())
                }
                event = publisher_session.next_control_event() => {
                    let Some(event) = event? else {
                        return Err(anyhow!("signaling websocket closed"));
                    };
                    if matches!(event, NativePublisherControlEvent::AdaptationRequest(_)) {
                        metrics.adaptation_requests_received = metrics.adaptation_requests_received.saturating_add(1);
                    }
                    handle_publisher_control_event(
                        event,
                        publisher_session,
                        video_capture,
                        &config.video.track,
                        config.video.encoding.bitrate_bps,
                    );
                }
                frame = video_samples.recv() => {
                    publisher_session.set_pending_media(NativePendingMedia {
                        objects: video_samples.len().saturating_add(audio_samples.len()),
                        bytes: queued_capture_bytes.load(Ordering::Relaxed),
                        oldest_age_ms: 0,
                    });
                    match frame.ok_or_else(|| anyhow!("GStreamer video capture pipeline stopped"))? {
                        CapturedFrame::Video { payload, is_keyframe, duration_us } => {
                            let _ = queued_capture_bytes.fetch_update(
                                Ordering::Relaxed,
                                Ordering::Relaxed,
                                |current| Some(current.saturating_sub(payload.len())),
                            );
                            if is_keyframe {
                                group_id = group_id.saturating_add(1);
                                video_object_id = 0;
                            }
                            let object = media_object(
                                video_track,
                                group_id,
                                video_object_id,
                                video_sequence,
                                wall_clock_timestamp_us(),
                                duration_us.or(Some(default_video_duration_us)),
                                if is_keyframe {
                                    ObjectPriority::VideoKeyframe
                                } else {
                                    ObjectPriority::VideoDelta
                                },
                                PayloadKind::EncodedVideoChunk,
                                payload,
                            );
                            if should_debug_media(video_sequence, VIDEO_DEBUG_LOG_INTERVAL) {
                                println!(
                                    "video object seq={} group={} object={} key={} bytes={} duration_us={:?} prefix={}",
                                    object.header.sequence,
                                    object.header.group_id,
                                    object.header.object_id,
                                    is_keyframe,
                                    object.payload.len(),
                                    object.header.duration_us,
                                    hex_prefix(&object.payload)
                                );
                            }
                            let write_started_at = Instant::now();
                            let outcome = publisher_session.send_with_outcome(&object).await?;
                            report_publish_outcome("video", video_sequence, outcome);
                            metrics.record(
                                outcome,
                                object_age_ms(object.header.timing.capture_timestamp_us),
                                write_started_at.elapsed().as_millis() as u64,
                            );
                            let applied_bitrate_bps = video_capture.apply_rate_control(
                                outcome_congestion_decision(outcome),
                                publisher_session.media_rate_estimate(),
                                config.rate_control.mode,
                                config.video.encoding.bitrate_bps,
                            );
                            publisher_session.set_current_video_bitrate_bps(applied_bitrate_bps);
                            video_object_id = video_object_id.saturating_add(1);
                            video_sequence = video_sequence.saturating_add(1);
                        }
                        CapturedFrame::Audio { .. } => {}
                    }
                }
                frame = audio_samples.recv() => {
                    publisher_session.set_pending_media(NativePendingMedia {
                        objects: video_samples.len().saturating_add(audio_samples.len()),
                        bytes: queued_capture_bytes.load(Ordering::Relaxed),
                        oldest_age_ms: 0,
                    });
                    match frame.ok_or_else(|| anyhow!("GStreamer audio capture pipeline stopped"))? {
                        CapturedFrame::Audio { packet, duration_us } => {
                            let _ = queued_capture_bytes.fetch_update(
                                Ordering::Relaxed,
                                Ordering::Relaxed,
                                |current| Some(current.saturating_sub(packet.len())),
                            );
                            let audio = enabled_audio(config)?
                                .ok_or_else(|| anyhow!("audio frame received while audio is disabled"))?;
                            let encoding = audio.encoding.as_ref().expect("validated");
                            let payload = encode_mca1_audio_payload(
                                packet.as_slice(),
                                audio_payload_config(encoding),
                            )?;
                            if should_debug_media(audio_sequence, AUDIO_DEBUG_LOG_INTERVAL) {
                                println!(
                                    "audio object seq={} object={} packet_bytes={} payload_bytes={} duration_us={:?} packet_prefix={} payload_prefix={}",
                                    audio_sequence,
                                    audio_object_id,
                                    packet.len(),
                                    payload.len(),
                                    duration_us,
                                    hex_prefix(&packet),
                                    hex_prefix(&payload)
                                );
                            }
                            let object = media_object(
                                audio_track,
                                0,
                                audio_object_id,
                                audio_sequence,
                                wall_clock_timestamp_us(),
                                duration_us.or(Some(default_audio_duration_us)),
                                ObjectPriority::Audio,
                                PayloadKind::EncodedAudioBatch,
                                payload,
                            );
                            let write_started_at = Instant::now();
                            let outcome = publisher_session.send_with_outcome(&object).await?;
                            report_publish_outcome("audio", audio_sequence, outcome);
                            metrics.record(
                                outcome,
                                object_age_ms(object.header.timing.capture_timestamp_us),
                                write_started_at.elapsed().as_millis() as u64,
                            );
                            audio_object_id = audio_object_id.saturating_add(1);
                            audio_sequence = audio_sequence.saturating_add(1);
                        }
                        CapturedFrame::Video { .. } => {}
                    }
                }
                _ = telemetry_tick.tick() => {
                    let pending = publisher_session.pending_media();
                    metrics.observe_pending(pending.objects);
                    if let Some(rate) = publisher_session.media_rate_estimate() {
                        println!(
                            "native rate_control mode={} state={} target={}bps capacity={} confidence={} source={} reasons={}",
                            config.rate_control.mode.as_str(),
                            rate.state.as_str(),
                            rate.target_bitrate_bps,
                            rate.capacity_bps.map_or_else(|| "unavailable".to_string(), |value| value.to_string()),
                            rate.confidence.as_str(),
                            rate.source.as_str(),
                            rate.reasons.join(","),
                        );
                    }
                    let report = metrics.telemetry_report(
                        config.video.track.clone(),
                        match config.transport.video_delta_mode {
                            VideoDeltaTransportModeConfig::StreamFirst => "stream_first",
                            VideoDeltaTransportModeConfig::DatagramFirst => "datagram_first",
                        }
                        .to_string(),
                        publisher_session
                            .congestion_decision()
                            .state
                            .as_str()
                            .to_string(),
                        format!(
                            "{} {}x{}@{} {}bps",
                            normalized_video_codec(&config.video.encoding),
                            config.video.encoding.width,
                            config.video.encoding.height,
                            config.video.encoding.fps,
                            config.video.encoding.bitrate_bps,
                        ),
                        started_at,
                        pending,
                    );
                    publisher_session.send_telemetry(&report).await?;
                    metrics.last_report_at = Some(Instant::now());
                }
            }
        }
    }

    #[derive(Default)]
    struct PublisherMetrics {
        sent_bytes: u64,
        sent_objects: u64,
        dropped_objects: u64,
        dropped_video_delta_objects: u64,
        datagram_preferred_objects: u64,
        datagram_fallback_objects: u64,
        stream_sent_objects: u64,
        write_samples_ms: Vec<u64>,
        max_object_age_ms: u64,
        max_pending_objects: usize,
        last_object_age_ms: Option<u64>,
        adaptation_requests_received: u64,
        last_report_at: Option<Instant>,
    }

    impl PublisherMetrics {
        fn record(&mut self, outcome: NativePublishOutcome, object_age_ms: u64, write_ms: u64) {
            self.last_object_age_ms = Some(object_age_ms);
            self.max_object_age_ms = self.max_object_age_ms.max(object_age_ms);
            match outcome {
                NativePublishOutcome::Sent {
                    transport,
                    wire_bytes,
                    ..
                } => {
                    self.sent_objects = self.sent_objects.saturating_add(1);
                    self.sent_bytes = self.sent_bytes.saturating_add(wire_bytes as u64);
                    self.write_samples_ms.push(write_ms);
                    if self.write_samples_ms.len() > 64 {
                        self.write_samples_ms.remove(0);
                    }
                    match transport {
                        NativeObjectTransport::Datagram => {
                            self.datagram_preferred_objects =
                                self.datagram_preferred_objects.saturating_add(1);
                        }
                        NativeObjectTransport::Stream { datagram_fallback } => {
                            self.stream_sent_objects = self.stream_sent_objects.saturating_add(1);
                            if datagram_fallback {
                                self.datagram_preferred_objects =
                                    self.datagram_preferred_objects.saturating_add(1);
                                self.datagram_fallback_objects =
                                    self.datagram_fallback_objects.saturating_add(1);
                            }
                        }
                    }
                }
                NativePublishOutcome::DroppedVideoDelta { .. } => {
                    self.dropped_objects = self.dropped_objects.saturating_add(1);
                    self.dropped_video_delta_objects =
                        self.dropped_video_delta_objects.saturating_add(1);
                }
            }
        }

        fn observe_pending(&mut self, objects: usize) {
            self.max_pending_objects = self.max_pending_objects.max(objects);
        }

        fn telemetry_report(
            &self,
            track: String,
            video_delta_transport_mode: String,
            congestion_state: String,
            video_profile: String,
            started_at: Instant,
            pending: NativePendingMedia,
        ) -> NativePublisherTelemetryReport {
            let elapsed_seconds = started_at.elapsed().as_secs_f64().max(0.001);
            let mut samples = self.write_samples_ms.clone();
            samples.sort_unstable();
            let percentile = |quantile: f64| -> f64 {
                if samples.is_empty() {
                    return 0.0;
                }
                let index = ((samples.len() as f64 * quantile).ceil() as usize)
                    .saturating_sub(1)
                    .min(samples.len() - 1);
                samples[index] as f64
            };
            NativePublisherTelemetryReport {
                track,
                video_delta_transport_mode,
                congestion_state,
                video_profile,
                send_kbps: (self.sent_bytes as f64 * 8.0 / 1_000.0) / elapsed_seconds,
                pending_objects: pending.objects,
                pending_bytes: pending.bytes,
                max_pending_objects: self.max_pending_objects,
                last_write_ms: self.write_samples_ms.last().map(|value| *value as f64),
                write_p50_ms: percentile(0.50),
                write_p95_ms: percentile(0.95),
                max_write_ms: samples.last().copied().unwrap_or_default() as f64,
                last_object_age_ms: self.last_object_age_ms.map(|value| value as f64),
                max_object_age_ms: self.max_object_age_ms as f64,
                dropped_objects: self.dropped_objects,
                dropped_video_delta_objects: self.dropped_video_delta_objects,
                drop_reason_writer_missing: 0,
                drop_reason_pending_limit: 0,
                drop_reason_object_age: self.dropped_video_delta_objects,
                drop_reason_writer_slow: 0,
                datagram_preferred_objects: self.datagram_preferred_objects,
                datagram_fallback_objects: self.datagram_fallback_objects,
                stream_sent_objects: self.stream_sent_objects,
                qoe_reports_sent: 0,
                qoe_reports_received: 0,
                qoe_adaptation_requests_received: self.adaptation_requests_received,
            }
        }
    }

    fn handle_publisher_control_event(
        event: NativePublisherControlEvent,
        publisher_session: &NativePublisherSession,
        video_capture: &mut VideoCapture,
        video_track: &str,
        nominal_bitrate_bps: u32,
    ) {
        match event {
            NativePublisherControlEvent::KeyframeRequest(request) => {
                println!(
                    "publisher control keyframe_request publisher_id={} track={} reason={} requested_by={}",
                    request.publisher_id.as_deref().unwrap_or(""),
                    request.track,
                    request.reason.as_deref().unwrap_or(""),
                    request.requested_by.as_deref().unwrap_or("")
                );
                if request.track == video_track {
                    video_capture.request_keyframe();
                } else {
                    println!(
                        "ignoring keyframe request for non-video track {}; configured video track is {video_track}",
                        request.track,
                    );
                }
            }
            NativePublisherControlEvent::AdaptationRequest(request) => {
                println!(
                    "publisher control adaptation_request publisher_id={} track={} target_state={} source={} reason={} samples={}/{} severe={} score={}/{}",
                    request.publisher_id,
                    request.track,
                    request.target_state.as_str(),
                    request.source.as_deref().unwrap_or(""),
                    request.reason,
                    request.bad_sample_count,
                    request.sample_count,
                    request.severe_sample_count,
                    request.max_score.unwrap_or_default(),
                    request.avg_score.unwrap_or_default()
                );
                apply_remote_congestion_suggestion(
                    request.target_state,
                    publisher_session,
                    video_capture,
                    nominal_bitrate_bps,
                );
            }
        }
    }

    fn outcome_congestion_decision(outcome: NativePublishOutcome) -> MediaCongestionDecision {
        match outcome {
            NativePublishOutcome::Sent { congestion, .. }
            | NativePublishOutcome::DroppedVideoDelta { congestion, .. } => congestion,
        }
    }

    fn report_publish_outcome(kind: &str, sequence: u64, outcome: NativePublishOutcome) {
        match outcome {
            NativePublishOutcome::Sent {
                transport,
                wire_bytes,
                congestion,
            } => {
                let transport = match transport {
                    NativeObjectTransport::Datagram => "datagram",
                    NativeObjectTransport::Stream {
                        datagram_fallback: true,
                    } => "stream(fallback)",
                    NativeObjectTransport::Stream {
                        datagram_fallback: false,
                    } => "stream",
                };
                if should_debug_media(
                    sequence,
                    if kind == "video" {
                        VIDEO_DEBUG_LOG_INTERVAL
                    } else {
                        AUDIO_DEBUG_LOG_INTERVAL
                    },
                ) {
                    println!(
                        "{kind} send seq={sequence} transport={transport} wire_bytes={wire_bytes} congestion={}",
                        congestion.state.as_str(),
                    );
                }
            }
            NativePublishOutcome::DroppedVideoDelta { age_ms, congestion } => {
                println!(
                    "video delta dropped by shared policy seq={sequence} age_ms={age_ms} congestion={}",
                    congestion.state.as_str(),
                );
            }
        }
    }

    fn apply_remote_congestion_suggestion(
        target_state: MediaCongestionState,
        publisher_session: &NativePublisherSession,
        video_capture: &mut VideoCapture,
        nominal_bitrate_bps: u32,
    ) {
        if target_state.rank() == 0 {
            return;
        }
        let policy = publisher_session.congestion_policy();
        video_capture.set_remote_congestion_decision(
            publisher_session.congestion_decision_for_state(target_state),
            policy.timing.recovery_hold_ms,
        );
        video_capture.apply_congestion_decision(
            publisher_session.congestion_decision(),
            nominal_bitrate_bps,
        );
    }

    fn publisher_session_config(config: &PublishConfig) -> Result<NativePublisherSessionConfig> {
        Ok(NativePublisherSessionConfig {
            tenant_id: config.session.tenant_id.clone(),
            room_id: config.session.room_id.clone(),
            user_id: config.session.user_id.clone(),
            video_profiles: vec![video_profile(config)],
            audio_profiles: audio_profiles(config)?,
            sender_controller: NativeSenderControllerConfig {
                video_delta_transport_mode: config.transport.video_delta_mode.into(),
            },
        })
    }

    fn video_profile(config: &PublishConfig) -> NativeVideoProfile {
        NativeVideoProfile {
            track: config.video.track.clone(),
            codec: normalized_video_codec(&config.video.encoding),
            width: config.video.encoding.width,
            height: config.video.encoding.height,
            fps: config.video.encoding.fps,
            bitrate_bps: config.video.encoding.bitrate_bps,
        }
    }

    fn audio_profiles(config: &PublishConfig) -> Result<Vec<NativeAudioProfile>> {
        Ok(enabled_audio(config)?
            .map(|audio| {
                let encoding = audio.encoding.as_ref().expect("validated");
                NativeAudioProfile {
                    track: audio.track.clone(),
                    codec: normalized_audio_codec(encoding),
                    sample_rate: encoding.sample_rate,
                    channels: encoding.channels,
                    bitrate_bps: Some(encoding.bitrate_bps),
                }
            })
            .into_iter()
            .collect())
    }

    enum CapturedFrame {
        Video {
            payload: Vec<u8>,
            is_keyframe: bool,
            duration_us: Option<u64>,
        },
        Audio {
            packet: Vec<u8>,
            duration_us: Option<u64>,
        },
    }

    struct VideoCapture {
        pipeline: gst::Pipeline,
        video_rate: gst::Element,
        encoder: gst::Element,
        codec: String,
        encoder_factory: String,
        capabilities: VideoEncoderCapabilities,
        applied_bitrate_bps: u32,
        nominal_fps: u32,
        applied_fps: u32,
        remote_decision: Option<(MediaCongestionDecision, Instant)>,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    struct VideoEncoderCapabilities {
        bitrate: bool,
        fps: bool,
        profile: bool,
    }

    impl VideoCapture {
        fn start(
            config: &PublishConfig,
            sender: mpsc::Sender<CapturedFrame>,
            queued_capture_bytes: Arc<AtomicUsize>,
        ) -> Result<Self> {
            gst::init().context("initialize GStreamer")?;

            let pipeline = gst::Pipeline::new();
            let source = build_node_element(&config.video.source, "moqcast_video_source")?;
            let caps = element("capsfilter", "moqcast_video_caps")?;
            caps.set_property("caps", video_source_caps(config));
            let decoder = element("decodebin", "moqcast_video_decoder")?;
            let convert = element("videoconvert", "moqcast_video_convert")?;
            let video_rate = element("videorate", "moqcast_video_rate")?;
            video_rate.set_property("max-rate", config.video.encoding.fps as i32);
            let encoder = build_video_encoder(&config.video.encoding)?;
            let parser = build_video_parser(&config.video.encoding)?;
            let sink = element("appsink", "moqcast_video_sink")?
                .downcast::<gst_app::AppSink>()
                .map_err(|_| anyhow!("GStreamer appsink element has an unexpected type"))?;
            sink.set_property("sync", false);
            sink.set_property("max-buffers", VIDEO_CAPTURE_QUEUE_CAPACITY as u32);
            sink.set_property("drop", true);

            if let Some(parser) = parser.as_ref() {
                pipeline.add_many([
                    &source,
                    &caps,
                    &decoder,
                    &convert,
                    &video_rate,
                    &encoder,
                    parser,
                    sink.upcast_ref(),
                ])?;
                gst::Element::link_many([&source, &caps, &decoder])?;
                gst::Element::link_many([
                    &convert,
                    &video_rate,
                    &encoder,
                    parser,
                    sink.upcast_ref(),
                ])?;
            } else {
                pipeline.add_many([
                    &source,
                    &caps,
                    &decoder,
                    &convert,
                    &video_rate,
                    &encoder,
                    sink.upcast_ref(),
                ])?;
                gst::Element::link_many([&source, &caps, &decoder])?;
                gst::Element::link_many([&convert, &video_rate, &encoder, sink.upcast_ref()])?;
            }
            link_decodebin_to(&decoder, &convert, "video");
            let _bus_logger = spawn_bus_logger(&pipeline, "video")?;
            let saw_first_sample = Arc::new(AtomicBool::new(false));
            let saw_first_sample_for_callback = Arc::clone(&saw_first_sample);

            sink.set_callbacks(
                gst_app::AppSinkCallbacks::builder()
                    .new_sample(move |sink| {
                        let sample = sink.pull_sample().map_err(|_| gst::FlowError::Eos)?;
                        if !saw_first_sample_for_callback.swap(true, Ordering::Relaxed) {
                            println!("video appsink produced first sample");
                        }
                        let buffer = sample.buffer().ok_or(gst::FlowError::Error)?;
                        let map = buffer.map_readable().map_err(|_| gst::FlowError::Error)?;
                        let frame_bytes = map.as_slice().len();
                        let frame = CapturedFrame::Video {
                            payload: map.as_slice().to_vec(),
                            is_keyframe: !buffer.flags().contains(gst::BufferFlags::DELTA_UNIT),
                            duration_us: buffer
                                .duration()
                                .map(|duration| duration.useconds())
                                .filter(|duration| *duration > 0),
                        };
                        if sender.try_send(frame).is_ok() {
                            queued_capture_bytes.fetch_add(frame_bytes, Ordering::Relaxed);
                        }
                        Ok(gst::FlowSuccess::Ok)
                    })
                    .build(),
            );
            pipeline
                .set_state(gst::State::Playing)
                .context("start video capture pipeline")?;
            let encoder_factory = encoder
                .factory()
                .map(|factory| factory.name().to_string())
                .unwrap_or_default();
            let capabilities = video_encoder_capabilities(
                &encoder_factory,
                &normalized_video_codec(&config.video.encoding),
            );
            println!(
                "video encoder capabilities factory={} bitrate={} fps={} profile={}",
                encoder_factory, capabilities.bitrate, capabilities.fps, capabilities.profile,
            );
            Ok(Self {
                pipeline,
                video_rate,
                encoder,
                codec: normalized_video_codec(&config.video.encoding),
                encoder_factory,
                capabilities,
                applied_bitrate_bps: config.video.encoding.bitrate_bps,
                nominal_fps: config.video.encoding.fps,
                applied_fps: config.video.encoding.fps,
                remote_decision: None,
            })
        }

        fn set_remote_congestion_decision(
            &mut self,
            decision: MediaCongestionDecision,
            recovery_hold_ms: u64,
        ) {
            self.remote_decision = Some((
                decision,
                Instant::now() + Duration::from_millis(recovery_hold_ms),
            ));
        }

        fn apply_congestion_decision(
            &mut self,
            decision: MediaCongestionDecision,
            nominal_bitrate_bps: u32,
        ) -> u32 {
            let decision = self.effective_congestion_decision(decision);
            self.apply_fps_limit(decision, self.nominal_fps);
            self.apply_bitrate_limit(decision, None, nominal_bitrate_bps)
        }

        fn apply_rate_control(
            &mut self,
            decision: MediaCongestionDecision,
            rate: Option<&MediaRateEstimate>,
            mode: MediaRateControlMode,
            nominal_bitrate_bps: u32,
        ) -> u32 {
            let rate_limit_bps = (mode == MediaRateControlMode::Enforced)
                .then(|| rate.map(|estimate| estimate.target_bitrate_bps))
                .flatten();
            let decision = self.effective_congestion_decision(decision);
            self.apply_fps_limit(decision, self.nominal_fps);
            self.apply_bitrate_limit(decision, rate_limit_bps, nominal_bitrate_bps)
        }

        fn effective_congestion_decision(
            &mut self,
            mut decision: MediaCongestionDecision,
        ) -> MediaCongestionDecision {
            if let Some((remote_decision, expires_at)) = self.remote_decision {
                if Instant::now() >= expires_at {
                    self.remote_decision = None;
                } else if remote_decision.state.rank() > decision.state.rank() {
                    decision = remote_decision;
                }
            }
            decision
        }

        fn apply_fps_limit(&mut self, decision: MediaCongestionDecision, nominal_fps: u32) {
            if !self.capabilities.fps {
                return;
            }
            let target_fps = nominal_fps
                .saturating_mul(decision.video_fps_scale_per_mille as u32)
                .saturating_div(1_000)
                .max(1);
            if target_fps == self.applied_fps {
                return;
            }
            self.video_rate.set_property("max-rate", target_fps as i32);
            self.applied_fps = target_fps;
            println!(
                "native congestion state={} fps={} scale={}permille",
                decision.state.as_str(),
                target_fps,
                decision.video_fps_scale_per_mille,
            );
        }

        fn apply_bitrate_limit(
            &mut self,
            decision: MediaCongestionDecision,
            rate_limit_bps: Option<u32>,
            nominal_bitrate_bps: u32,
        ) -> u32 {
            let target_bitrate_bps = nominal_bitrate_bps
                .saturating_mul(decision.video_bitrate_scale_per_mille as u32)
                / 1_000;
            let target_bitrate_bps = rate_limit_bps
                .map(|limit| target_bitrate_bps.min(limit))
                .unwrap_or(target_bitrate_bps);
            if target_bitrate_bps == self.applied_bitrate_bps {
                return self.applied_bitrate_bps;
            }
            let updated = match (self.codec.as_str(), self.encoder_factory.as_str()) {
                ("vp8", "vp8enc") => {
                    self.encoder
                        .set_property("target-bitrate", target_bitrate_bps as i32);
                    true
                }
                ("h264", "x264enc") => {
                    self.encoder
                        .set_property("bitrate", target_bitrate_bps / 1_000);
                    true
                }
                _ => false,
            };
            if updated {
                self.applied_bitrate_bps = target_bitrate_bps;
                println!(
                    "native congestion state={} bitrate={}bps scale={}permille rate_limit_bps={}",
                    decision.state.as_str(),
                    target_bitrate_bps,
                    decision.video_bitrate_scale_per_mille,
                    rate_limit_bps.map_or_else(|| "none".to_string(), |value| value.to_string()),
                );
            }
            self.applied_bitrate_bps
        }

        fn request_keyframe(&self) {
            let structure = gst::Structure::builder("GstForceKeyUnit")
                .field("all-headers", true)
                .field("count", 0_u32)
                .build();
            let event = gst::event::CustomUpstream::new(structure);
            if self.encoder.send_event(event) {
                println!(
                    "requested GStreamer force-key-unit on {}",
                    self.encoder_factory
                );
            } else {
                eprintln!(
                    "GStreamer encoder {} rejected force-key-unit request",
                    self.encoder_factory
                );
            }
        }

        fn shutdown(&mut self) {
            let _ = self.pipeline.set_state(gst::State::Null);
        }
    }

    fn video_encoder_capabilities(factory: &str, codec: &str) -> VideoEncoderCapabilities {
        match (codec, factory) {
            ("vp8", "vp8enc") | ("h264", "x264enc") => VideoEncoderCapabilities {
                bitrate: true,
                // `videorate` sits in front of the encoder, so this is a live
                // output-rate limit rather than an encoder-specific property.
                fps: true,
                // Profile changes require caps renegotiation. The live pipeline
                // intentionally advertises this as unsupported.
                profile: false,
            },
            _ => VideoEncoderCapabilities {
                bitrate: false,
                fps: false,
                profile: false,
            },
        }
    }

    impl Drop for VideoCapture {
        fn drop(&mut self) {
            self.shutdown();
        }
    }

    struct AudioCapture {
        pipeline: gst::Pipeline,
    }

    impl AudioCapture {
        fn start(
            config: &PublishConfig,
            sender: mpsc::Sender<CapturedFrame>,
            queued_capture_bytes: Arc<AtomicUsize>,
        ) -> Result<Self> {
            let audio = enabled_audio(config)?
                .ok_or_else(|| anyhow!("audio pipeline requested while audio is disabled"))?;
            let source_cfg = audio
                .source
                .as_ref()
                .ok_or_else(|| anyhow!("audio.source is required when audio is enabled"))?;
            let encoding = audio.encoding.as_ref().expect("validated");
            let pipeline = gst::Pipeline::new();
            let source = build_node_element(source_cfg, "moqcast_audio_source")?;
            let convert = element("audioconvert", "moqcast_audio_convert")?;
            let resample = element("audioresample", "moqcast_audio_resample")?;
            let caps = element("capsfilter", "moqcast_audio_caps")?;
            caps.set_property(
                "caps",
                gst::Caps::builder("audio/x-raw")
                    .field("rate", encoding.sample_rate as i32)
                    .field("channels", encoding.channels as i32)
                    .build(),
            );
            let encoder = build_audio_encoder(encoding)?;
            let sink = element("appsink", "moqcast_audio_sink")?
                .downcast::<gst_app::AppSink>()
                .map_err(|_| anyhow!("GStreamer appsink element has an unexpected type"))?;
            sink.set_property("sync", false);
            sink.set_property("max-buffers", AUDIO_CAPTURE_QUEUE_CAPACITY as u32);
            sink.set_property("drop", true);

            pipeline.add_many([
                &source,
                &convert,
                &resample,
                &caps,
                &encoder,
                sink.upcast_ref(),
            ])?;
            gst::Element::link_many([
                &source,
                &convert,
                &resample,
                &caps,
                &encoder,
                sink.upcast_ref(),
            ])?;
            let _bus_logger = spawn_bus_logger(&pipeline, "audio")?;
            sink.set_callbacks(
                gst_app::AppSinkCallbacks::builder()
                    .new_sample(move |sink| {
                        let sample = sink.pull_sample().map_err(|_| gst::FlowError::Eos)?;
                        let buffer = sample.buffer().ok_or(gst::FlowError::Error)?;
                        let map = buffer.map_readable().map_err(|_| gst::FlowError::Error)?;
                        let frame_bytes = map.as_slice().len();
                        let frame = CapturedFrame::Audio {
                            packet: map.as_slice().to_vec(),
                            duration_us: buffer
                                .duration()
                                .map(|duration| duration.useconds())
                                .filter(|duration| *duration > 0),
                        };
                        if sender.try_send(frame).is_ok() {
                            queued_capture_bytes.fetch_add(frame_bytes, Ordering::Relaxed);
                        }
                        Ok(gst::FlowSuccess::Ok)
                    })
                    .build(),
            );
            pipeline
                .set_state(gst::State::Playing)
                .context("start audio capture pipeline")?;
            Ok(Self { pipeline })
        }

        fn shutdown(&mut self) {
            let _ = self.pipeline.set_state(gst::State::Null);
        }
    }

    impl Drop for AudioCapture {
        fn drop(&mut self) {
            self.shutdown();
        }
    }

    fn enabled_audio(config: &PublishConfig) -> Result<Option<&AudioPublishConfig>> {
        match config.audio.as_ref() {
            Some(audio) if audio.enabled => {
                if audio.source.is_none() {
                    bail!("audio.source is required when audio.enabled=true");
                }
                if audio.encoding.is_none() {
                    bail!("audio.encoding is required when audio.enabled=true");
                }
                Ok(Some(audio))
            }
            _ => Ok(None),
        }
    }

    fn audio_enabled(config: &PublishConfig) -> bool {
        matches!(config.audio.as_ref(), Some(audio) if audio.enabled)
    }

    fn audio_encoding(config: &PublishConfig) -> Result<&AudioEncodingConfig> {
        enabled_audio(config)?
            .and_then(|audio| audio.encoding.as_ref())
            .ok_or_else(|| anyhow!("audio encoding is not configured"))
    }

    fn normalized_video_codec(encoding: &VideoEncodingConfig) -> String {
        normalize_codec_name(&encoding.codec)
    }

    fn normalized_audio_codec(encoding: &AudioEncodingConfig) -> String {
        normalize_codec_name(&encoding.codec)
    }

    fn ensure_supported_video_codec(encoding: &VideoEncodingConfig) -> Result<()> {
        sdk_ensure_supported_video_codec(&encoding.codec).map(|_| ())
    }

    fn ensure_supported_audio_codec(encoding: &AudioEncodingConfig) -> Result<()> {
        sdk_ensure_supported_audio_codec(&encoding.codec).map(|_| ())
    }

    fn default_video_encoder_candidates(codec: &str) -> Result<&'static [&'static str]> {
        match codec {
            "vp8" => Ok(&["v4l2vp8enc", "vp8enc"]),
            // Keep this list in hardware-preference order. Presence only means
            // that a GStreamer plugin is installed; devices with a broken BSP
            // can still force a known-good factory in publish.toml.
            "h264" => Ok(&[
                "v4l2h264enc",
                "vaapih264enc",
                "nvh264enc",
                "vtenc_h264",
                "x264enc",
            ]),
            other => bail!("no default video encoder candidates for codec '{other}'"),
        }
    }

    fn select_default_video_encoder_factory(codec: &str) -> Result<String> {
        let candidates = default_video_encoder_candidates(codec)?;
        candidates
            .iter()
            .find(|factory| gst::ElementFactory::find(*factory).is_some())
            .map(|factory| (*factory).to_string())
            .ok_or_else(|| {
                anyhow!(
                    "no installed encoder for {codec}; checked {}",
                    candidates.join(", ")
                )
            })
    }

    fn default_audio_encoder_factory(codec: &str) -> Result<&'static str> {
        match codec {
            "opus" => Ok("opusenc"),
            other => bail!("no default audio encoder factory for codec '{other}'"),
        }
    }

    fn build_video_encoder(encoding: &VideoEncodingConfig) -> Result<gst::Element> {
        let codec = normalized_video_codec(encoding);
        let factory = encoding
            .encoder_factory
            .as_deref()
            .map(str::to_string)
            .unwrap_or(select_default_video_encoder_factory(&codec)?);
        let encoder = element(&factory, "moqcast_video_encoder")?;
        let selection = if encoding.encoder_factory.is_some() {
            "configured"
        } else if factory == "x264enc" || factory == "vp8enc" {
            "software fallback"
        } else {
            "hardware preferred"
        };
        println!("video encoder selected: {factory} ({selection})");

        match codec.as_str() {
            "vp8" if factory == "vp8enc" => {
                encoder.set_property("target-bitrate", encoding.bitrate_bps as i32);
                encoder.set_property("keyframe-max-dist", encoding.fps as i32);
                encoder.set_property("deadline", 1_i64);
            }
            "h264" if factory == "x264enc" => {
                encoder.set_property("bitrate", (encoding.bitrate_bps / 1_000) as u32);
                encoder.set_property("key-int-max", encoding.fps as i32);
                encoder.set_property_from_str("tune", "zerolatency");
                encoder.set_property_from_str("speed-preset", "ultrafast");
            }
            _ => {}
        }

        apply_element_properties(&encoder, &encoding.encoder_properties)
            .with_context(|| format!("apply properties to video encoder {}", factory))?;
        Ok(encoder)
    }

    fn build_video_parser(encoding: &VideoEncodingConfig) -> Result<Option<gst::Element>> {
        match normalized_video_codec(encoding).as_str() {
            "vp8" => Ok(None),
            "h264" => {
                let parser = element("h264parse", "moqcast_video_parser")?;
                parser.set_property("config-interval", -1_i32);
                Ok(Some(parser))
            }
            other => bail!("unsupported video codec '{other}'"),
        }
    }

    fn build_audio_encoder(encoding: &AudioEncodingConfig) -> Result<gst::Element> {
        let codec = normalized_audio_codec(encoding);
        let factory = encoding
            .encoder_factory
            .as_deref()
            .map(str::to_string)
            .unwrap_or(default_audio_encoder_factory(&codec)?.to_string());
        let encoder = element(&factory, "moqcast_audio_encoder")?;

        match codec.as_str() {
            "opus" if factory == "opusenc" => {
                encoder.set_property("bitrate", encoding.bitrate_bps as i32);
                encoder.set_property("perfect-timestamp", true);
                encoder.set_property_from_str("audio-type", "voice");
                encoder
                    .set_property_from_str("frame-size", &encoding.frame_duration_ms.to_string());
            }
            _ => {}
        }

        apply_element_properties(&encoder, &encoding.encoder_properties)
            .with_context(|| format!("apply properties to audio encoder {}", factory))?;
        Ok(encoder)
    }

    fn build_node_element(config: &ElementNodeConfig, name: &str) -> Result<gst::Element> {
        let element = element(&config.factory, name)?;
        apply_element_properties(&element, &config.properties)
            .with_context(|| format!("apply properties to {}", config.factory))?;
        Ok(element)
    }

    fn apply_element_properties(
        element: &gst::Element,
        properties: &BTreeMap<String, toml::Value>,
    ) -> Result<()> {
        for (key, value) in properties {
            let rendered = property_value_as_string(value)
                .with_context(|| format!("render property {key}"))?;
            element.set_property_from_str(key, &rendered);
        }
        Ok(())
    }

    fn property_value_as_string(value: &toml::Value) -> Result<String> {
        match value {
            toml::Value::String(value) => Ok(value.clone()),
            toml::Value::Integer(value) => Ok(value.to_string()),
            toml::Value::Float(value) => Ok(value.to_string()),
            toml::Value::Boolean(value) => Ok(value.to_string()),
            toml::Value::Datetime(value) => Ok(value.to_string()),
            toml::Value::Array(_) | toml::Value::Table(_) => {
                bail!("nested arrays/tables are not supported in GStreamer property maps")
            }
        }
    }

    fn audio_default_duration_us(encoding: &AudioEncodingConfig) -> u64 {
        u64::from(encoding.frame_duration_ms) * 1_000
    }

    fn audio_payload_config(encoding: &AudioEncodingConfig) -> AudioPayloadConfig {
        AudioPayloadConfig {
            sample_rate: encoding.sample_rate,
            channels: encoding.channels,
        }
    }

    fn video_source_caps(config: &PublishConfig) -> gst::Caps {
        let raw = gst::Structure::builder("video/x-raw")
            .field("width", config.video.encoding.width as i32)
            .field("height", config.video.encoding.height as i32)
            .field(
                "framerate",
                gst::Fraction::new(config.video.encoding.fps as i32, 1),
            )
            .build();
        let jpeg = gst::Structure::builder("image/jpeg")
            .field("width", config.video.encoding.width as i32)
            .field("height", config.video.encoding.height as i32)
            .field(
                "framerate",
                gst::Fraction::new(config.video.encoding.fps as i32, 1),
            )
            .build();
        let mut caps = gst::Caps::new_empty();
        caps.get_mut()
            .expect("new caps is mutable")
            .append_structure(raw);
        caps.get_mut()
            .expect("new caps is mutable")
            .append_structure(jpeg);
        caps
    }

    fn link_decodebin_to(decoder: &gst::Element, downstream: &gst::Element, label: &'static str) {
        let downstream = downstream.downgrade();
        decoder.connect_pad_added(move |_decoder, src_pad| {
            let Some(downstream) = downstream.upgrade() else {
                return;
            };
            let Some(sink_pad) = downstream.static_pad("sink") else {
                eprintln!("GStreamer {label} decodebin target has no sink pad");
                return;
            };
            if sink_pad.is_linked() {
                return;
            }
            match src_pad.link(&sink_pad) {
                Ok(_) => println!(
                    "GStreamer {label} decodebin linked {} -> {}",
                    src_pad.name(),
                    sink_pad.name()
                ),
                Err(error) => eprintln!("GStreamer {label} decodebin link failed: {error:?}"),
            }
        });
    }

    fn spawn_bus_logger(
        pipeline: &gst::Pipeline,
        label: &'static str,
    ) -> Result<thread::JoinHandle<()>> {
        let bus = pipeline
            .bus()
            .ok_or_else(|| anyhow!("GStreamer pipeline has no bus"))?;
        Ok(thread::spawn(move || {
            for message in bus.iter_timed(gst::ClockTime::NONE) {
                use gst::MessageView;
                match message.view() {
                    MessageView::Error(error) => {
                        eprintln!(
                            "GStreamer {label} ERROR from {:?}: {} ({:?})",
                            error.src().map(|source| source.path_string()),
                            error.error(),
                            error.debug()
                        );
                    }
                    MessageView::Warning(warning) => {
                        eprintln!(
                            "GStreamer {label} WARNING from {:?}: {} ({:?})",
                            warning.src().map(|source| source.path_string()),
                            warning.error(),
                            warning.debug()
                        );
                    }
                    MessageView::Eos(_) => {
                        eprintln!("GStreamer {label} EOS");
                        break;
                    }
                    MessageView::StateChanged(state) => {
                        if state
                            .src()
                            .map(|source| source.type_().name() == "GstPipeline")
                            .unwrap_or(false)
                        {
                            println!(
                                "GStreamer {label} state {:?} -> {:?}",
                                state.old(),
                                state.current()
                            );
                        }
                    }
                    _ => {}
                }
            }
        }))
    }

    fn element(factory: &str, name: &str) -> Result<gst::Element> {
        gst::ElementFactory::make(factory)
            .name(name)
            .build()
            .with_context(|| format!("create GStreamer {factory} element"))
    }

    fn should_debug_media(sequence: u64, interval: u64) -> bool {
        sequence < 5 || sequence % interval == 0
    }

    fn hex_prefix(bytes: &[u8]) -> String {
        bytes
            .iter()
            .take(DEBUG_PREFIX_LEN)
            .map(|byte| format!("{byte:02x}"))
            .collect::<Vec<_>>()
            .join(" ")
    }

    fn wall_clock_timestamp_us() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_micros() as u64
    }

    fn object_age_ms(capture_timestamp_us: u64) -> u64 {
        wall_clock_timestamp_us().saturating_sub(capture_timestamp_us) / 1_000
    }
}

#[cfg(target_os = "linux")]
fn main() -> anyhow::Result<()> {
    linux::run()
}

#[cfg(not(target_os = "linux"))]
fn main() -> anyhow::Result<()> {
    anyhow::bail!("moqcast-linux-publish can only be built and run on Linux")
}
