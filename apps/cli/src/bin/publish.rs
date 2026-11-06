//! Native camera publisher for the current MoqCast Web MVP.
//!
//! GStreamer owns capture and encoding. A TOML config file describes session,
//! track names, source nodes, encoder selection, and media parameters so the
//! Native shell can swap platform-specific source and encoder nodes without
//! rewriting the publishing loop.

#[cfg(any(
    target_os = "linux",
    all(target_os = "macos", target_arch = "aarch64"),
    test
))]
#[derive(Debug, clap::Parser)]
#[command(name = "moqcast-publish")]
struct Args {
    #[arg(long, default_value = moqcast_cli::platform::DEFAULT_PUBLISH_CONFIG)]
    config: std::path::PathBuf,
}

#[cfg(any(target_os = "linux", all(target_os = "macos", target_arch = "aarch64")))]
#[path = "publish/capture.rs"]
mod publish_capture;

#[cfg(any(target_os = "linux", all(target_os = "macos", target_arch = "aarch64")))]
pub(crate) mod app {

    use anyhow::{anyhow, bail, Context, Result};
    use gstreamer as gst;
    use gstreamer::prelude::*;
    use moqcast_base::shutdown::CtrlCSignal;
    use moqcast_client::{
        encode_mca1_audio_payload, media_object, normalize_codec_name, AudioPayloadConfig,
        NativeAudioProfile, NativePendingMedia, NativePublishOutcome, NativePublisherControlEvent,
        NativePublisherMetrics, NativePublisherSession, NativePublisherSessionConfig,
        NativeReconnectPolicy, NativeSenderControllerConfig, NativeVideoProfile,
    };
    use moqcast_core::{
        MediaCongestionDecision, MediaCongestionState, MediaRatePolicy, ObjectPriority, PayloadKind,
    };
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    use std::thread;
    use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
    use tokio::sync::mpsc;
    use tracing::debug;

    use super::publish_capture::{AudioCapture, CapturedFrame, VideoCapture};
    use super::Args;
    use moqcast_cli::config::{
        enabled_audio, load_publish_config, AudioEncodingConfig, PublishConfig,
        VideoDeltaTransportModeConfig, VideoEncodingConfig,
    };
    use moqcast_cli::diagnostics::hex_prefix;
    use moqcast_cli::gst_elements::{apply_element_properties, element};

    pub(crate) const VIDEO_CAPTURE_QUEUE_CAPACITY: usize = 4;
    // Keep the capture backlog bounded near the audio freshness budget. A
    // multi-second queue turns a brief video stall into seconds of late audio
    // even though the transport itself is using the datagram fast path.
    pub(crate) const AUDIO_CAPTURE_QUEUE_CAPACITY: usize = 16;
    const TELEMETRY_REPORT_INTERVAL: Duration = Duration::from_secs(10);

    #[tokio::main]
    pub async fn run(args: Args) -> Result<()> {
        moqcast_base::logging::init_logging("publish", "moqcast_cli=info,moqcast_publish=info")?;
        let config = load_publish_config(&args.config)?;
        let ctrl_c = CtrlCSignal::listen();

        let client = config.session.client()?;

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

        debug!(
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
            let session = tokio::select! {
                signal = ctrl_c.wait() => break signal.map_err(Into::into),
                session = client.start_publisher_session(publisher_session_config(&config)?) => session,
            };
            match session {
                Ok(mut publisher_session) => {
                    attempt = 0;
                    let mut rate_policy =
                        MediaRatePolicy::for_nominal_bitrate(config.video.encoding.bitrate_bps);
                    // Match Web's enforced weak-uplink budget while keeping
                    // the configured encoder bitrate as the Native ceiling.
                    rate_policy.min_bitrate_bps = 100_000.min(rate_policy.max_bitrate_bps);
                    rate_policy.transport_reserve_bps = 96_000;
                    rate_policy.healthy_samples_before_increase = 3;
                    rate_policy.increase_factor = 1.5;
                    publisher_session.set_media_rate_policy(rate_policy);
                    publisher_session.set_media_rate_control_mode(config.rate_control.mode);
                    debug!(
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
                        &ctrl_c,
                    )
                    .await;
                    if session_result.as_ref().is_ok_and(|shutdown| *shutdown) {
                        // Ctrl+C is an explicit local shutdown. Stop the
                        // capture threads before dropping the WebTransport
                        // session instead of waiting for every pending FIN
                        // and signaling close handshake to complete.
                        video_capture.shutdown();
                        if let Some(capture) = audio_capture.as_mut() {
                            capture.shutdown();
                        }
                        drop(publisher_session);
                        break Ok(());
                    }
                    let finish_result = tokio::select! {
                        signal = ctrl_c.wait() => break signal.map_err(Into::into),
                        result = publisher_session.finish() => result,
                    };
                    match session_result {
                        Ok(_) => break finish_result,
                        Err(error) => eprintln!("publisher connection ended: {error:#}"),
                    }
                }
                Err(error) => eprintln!("publisher connection failed: {error:#}"),
            }
            let delay = reconnect.delay_for_attempt(attempt);
            attempt = attempt.saturating_add(1);
            eprintln!("retrying publisher session in {} ms", delay.as_millis());
            tokio::select! {
                signal = ctrl_c.wait() => break signal.map_err(Into::into),
                _ = tokio::time::sleep(delay) => {}
            }
        };

        video_capture.shutdown();
        if let Some(capture) = audio_capture.as_mut() {
            capture.shutdown();
        }
        result
    }

    async fn send_capture(
        video_samples: &mut mpsc::Receiver<CapturedFrame>,
        audio_samples: &mut mpsc::Receiver<CapturedFrame>,
        publisher_session: &mut NativePublisherSession,
        video_capture: &mut VideoCapture,
        config: &PublishConfig,
        queued_capture_bytes: Arc<AtomicUsize>,
        ctrl_c: &CtrlCSignal,
    ) -> Result<bool> {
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
        let mut metrics = NativePublisherMetrics::default();
        let mut telemetry_tick = tokio::time::interval(TELEMETRY_REPORT_INTERVAL);
        telemetry_tick.tick().await;

        loop {
            tokio::select! {
                signal = ctrl_c.wait() => {
                    signal?;
                    return Ok(true);
                }
                event = publisher_session.next_control_event() => {
                    let Some(event) = event? else {
                        return Err(anyhow!("signaling websocket closed"));
                    };
                    if matches!(event, NativePublisherControlEvent::AdaptationRequest(_)) {
                        metrics.record_adaptation_request();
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
                        CapturedFrame::Video { payload, is_keyframe, duration_us, capture_timestamp_us, dependency_lost } => {
                            if dependency_lost && !is_keyframe {
                                publisher_session.request_local_keyframe(video_track);
                                video_capture.request_keyframe();
                            }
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
                                capture_timestamp_us,
                                duration_us.or(Some(default_video_duration_us)),
                                if is_keyframe {
                                    ObjectPriority::VideoKeyframe
                                } else {
                                    ObjectPriority::VideoDelta
                                },
                                PayloadKind::EncodedVideoChunk,
                                payload,
                            );
                            debug!(
                                sequence = video_sequence,
                                group = object.header.group_id,
                                object = object.header.object_id,
                                key = is_keyframe,
                                bytes = object.payload.len(),
                                duration_us = ?object.header.duration_us,
                                prefix = %hex_prefix(&object.payload),
                                "video object"
                            );
                            let write_started_at = Instant::now();
                            let outcome = tokio::select! {
                                signal = ctrl_c.wait() => {
                                    signal?;
                                    return Ok(true);
                                },
                                outcome = publisher_session.send_with_outcome(&object) => outcome?,
                            };
                            report_publish_outcome(video_sequence, outcome);
                            metrics.record(
                                outcome,
                                object_age_ms(object.header.timing.capture_timestamp_us),
                                write_started_at.elapsed().as_millis() as u64,
                            );
                            if outcome.requires_keyframe() {
                                video_capture.request_keyframe();
                            }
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
                        CapturedFrame::Audio { packet, duration_us, capture_timestamp_us } => {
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
                            let object = media_object(
                                audio_track,
                                0,
                                audio_object_id,
                                capture_timestamp_us,
                                duration_us.or(Some(default_audio_duration_us)),
                                ObjectPriority::Audio,
                                PayloadKind::EncodedAudioBatch,
                                payload,
                            );
                            debug!(
                                sequence = audio_sequence,
                                object = object.header.object_id,
                                packet_bytes = packet.len(),
                                payload_bytes = object.payload.len(),
                                duration_us = ?object.header.duration_us,
                                packet_prefix = %hex_prefix(&packet),
                                payload_prefix = %hex_prefix(&object.payload),
                                "audio object"
                            );
                            let write_started_at = Instant::now();
                            let outcome = tokio::select! {
                                signal = ctrl_c.wait() => {
                                    signal?;
                                    return Ok(true);
                                },
                                outcome = publisher_session.send_with_outcome(&object) => outcome?,
                            };
                            report_publish_outcome(audio_sequence, outcome);
                            metrics.record(
                                outcome,
                                object_age_ms(object.header.timing.capture_timestamp_us),
                                write_started_at.elapsed().as_millis() as u64,
                            );
                            // Audio is the latency-sensitive lane. Let its
                            // send outcome update the video encoder budget too,
                            // so a stalled video write is acted on promptly.
                            let applied_bitrate_bps = video_capture.apply_rate_control(
                                outcome_congestion_decision(outcome),
                                publisher_session.media_rate_estimate(),
                                config.rate_control.mode,
                                config.video.encoding.bitrate_bps,
                            );
                            publisher_session.set_current_video_bitrate_bps(applied_bitrate_bps);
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
                        debug!(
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
                    tokio::select! {
                        signal = ctrl_c.wait() => {
                            signal?;
                            return Ok(true);
                        },
                        result = publisher_session.send_telemetry(&report) => result?,
                    }
                }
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
                debug!(
                    "publisher control keyframe_request publisher_id={} track={} reason={} requested_by={}",
                    request.publisher_id.as_deref().unwrap_or(""),
                    request.track,
                    request.reason.as_deref().unwrap_or(""),
                    request.requested_by.as_deref().unwrap_or("")
                );
                if request.track == video_track {
                    video_capture.request_keyframe();
                } else {
                    debug!(
                        "ignoring keyframe request for non-video track {}; configured video track is {video_track}",
                        request.track,
                    );
                }
            }
            NativePublisherControlEvent::AdaptationRequest(request) => {
                debug!(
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
            | NativePublishOutcome::DroppedVideoDelta { congestion, .. }
            | NativePublishOutcome::DroppedMedia { congestion, .. } => congestion,
        }
    }

    fn report_publish_outcome(sequence: u64, outcome: NativePublishOutcome) {
        match outcome {
            NativePublishOutcome::Sent {
                transport,
                wire_bytes,
                congestion,
            } => debug!(
                sequence,
                ?transport,
                wire_bytes,
                congestion = congestion.state.as_str(),
                "media object sent"
            ),
            NativePublishOutcome::DroppedMedia {
                age_ms,
                reason,
                congestion,
                ..
            }
            | NativePublishOutcome::DroppedVideoDelta {
                age_ms,
                reason,
                congestion,
            } => debug!(
                sequence,
                reason = reason.as_str(),
                age_ms,
                congestion = congestion.state.as_str(),
                "media object dropped by shared policy"
            ),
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
        let decision = publisher_session.congestion_decision_for_state(target_state);
        // A low-bitrate receiver report can describe an intentional downshift.
        // Do not renew a congestion hold if this suggestion is already met.
        if video_capture.congestion_suggestion_satisfied(decision, nominal_bitrate_bps) {
            return;
        }
        video_capture.set_remote_congestion_decision(decision, policy.timing.recovery_hold_ms);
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

    fn audio_enabled(config: &PublishConfig) -> bool {
        matches!(config.audio.as_ref(), Some(audio) if audio.enabled)
    }

    fn audio_encoding(config: &PublishConfig) -> Result<&AudioEncodingConfig> {
        enabled_audio(config)?
            .and_then(|audio| audio.encoding.as_ref())
            .ok_or_else(|| anyhow!("audio encoding is not configured"))
    }

    pub(crate) fn normalized_video_codec(encoding: &VideoEncodingConfig) -> String {
        normalize_codec_name(&encoding.codec)
    }

    fn normalized_audio_codec(encoding: &AudioEncodingConfig) -> String {
        normalize_codec_name(&encoding.codec)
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
            .find(|factory| gst::ElementFactory::find(factory).is_some())
            .map(|factory| factory.to_string())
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

    pub(crate) fn build_video_encoder(encoding: &VideoEncodingConfig) -> Result<gst::Element> {
        let codec = normalized_video_codec(encoding);
        let factory = match &encoding.encoder_factory {
            Some(factory) => factory.clone(),
            None => select_default_video_encoder_factory(&codec)?,
        };
        let encoder = element(&factory, "moqcast_video_encoder")?;
        let selection = if encoding.encoder_factory.is_some() {
            "configured"
        } else if factory == "x264enc" || factory == "vp8enc" {
            "software fallback"
        } else {
            "hardware preferred"
        };
        debug!("video encoder selected: {factory} ({selection})");

        match codec.as_str() {
            "vp8" if factory == "vp8enc" => {
                encoder.set_property("target-bitrate", encoding.bitrate_bps as i32);
                encoder.set_property("keyframe-max-dist", encoding.fps as i32);
                encoder.set_property("deadline", 1_i64);
            }
            "h264" if factory == "x264enc" => {
                encoder.set_property("bitrate", encoding.bitrate_bps / 1_000);
                encoder.set_property("key-int-max", encoding.fps);
                encoder.set_property_from_str("tune", "zerolatency");
                encoder.set_property_from_str("speed-preset", "ultrafast");
            }
            "h264" if matches!(factory.as_str(), "vtenc_h264" | "vtenc_h264_hw") => {
                encoder.set_property("bitrate", (encoding.bitrate_bps / 1_000).max(1));
                encoder.set_property("max-keyframe-interval", encoding.fps as i32);
                encoder.set_property("realtime", true);
                encoder.set_property("allow-frame-reordering", false);
            }
            _ => {}
        }

        apply_element_properties(&encoder, &encoding.encoder_properties)
            .with_context(|| format!("apply properties to video encoder {}", factory))?;
        Ok(encoder)
    }

    pub(crate) fn build_video_parser(
        encoding: &VideoEncodingConfig,
    ) -> Result<Option<gst::Element>> {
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

    pub(crate) fn build_audio_encoder(encoding: &AudioEncodingConfig) -> Result<gst::Element> {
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

    fn audio_default_duration_us(encoding: &AudioEncodingConfig) -> u64 {
        u64::from(encoding.frame_duration_ms) * 1_000
    }

    fn audio_payload_config(encoding: &AudioEncodingConfig) -> AudioPayloadConfig {
        AudioPayloadConfig {
            sample_rate: encoding.sample_rate,
            channels: encoding.channels,
        }
    }

    pub(crate) fn video_source_caps(config: &PublishConfig) -> gst::Caps {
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

    pub(crate) fn link_decodebin_to(
        decoder: &gst::Element,
        downstream: &gst::Element,
        label: &'static str,
    ) {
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
                Ok(_) => debug!(
                    "GStreamer {label} decodebin linked {} -> {}",
                    src_pad.name(),
                    sink_pad.name()
                ),
                Err(error) => eprintln!("GStreamer {label} decodebin link failed: {error:?}"),
            }
        });
    }

    pub(crate) fn spawn_bus_logger(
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
                    MessageView::StateChanged(state)
                        if state
                            .src()
                            .is_some_and(|source| source.type_().name() == "GstPipeline") =>
                    {
                        debug!(
                            "GStreamer {label} state {:?} -> {:?}",
                            state.old(),
                            state.current()
                        );
                    }
                    _ => {}
                }
            }
        }))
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

    #[cfg(test)]
    mod tests {
        use super::*;
        use std::collections::BTreeMap;

        #[test]
        fn x264_encoder_initializes_with_configured_keyframe_interval() {
            gst::init().expect("initialize GStreamer");
            if gst::ElementFactory::find("x264enc").is_none() {
                eprintln!("skipping x264 encoder test: x264enc plugin is not installed");
                return;
            }
            let encoding = VideoEncodingConfig {
                codec: "h264".to_string(),
                width: 1280,
                height: 720,
                fps: 30,
                bitrate_bps: 1_000_000,
                encoder_factory: Some("x264enc".to_string()),
                encoder_properties: BTreeMap::new(),
            };

            let encoder = build_video_encoder(&encoding).expect("initialize x264 encoder");
            assert_eq!(encoder.property::<u32>("key-int-max"), 30);
            assert_eq!(encoder.property::<u32>("bitrate"), 1_000);
        }

        #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
        #[test]
        #[ignore = "requires the GStreamer applemedia plugin"]
        fn videotoolbox_encoder_initializes_for_realtime_h264() {
            gst::init().expect("initialize GStreamer");
            let path =
                std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("config/publish_macos.toml");
            let mut config = load_publish_config(&path).unwrap();
            config.video.encoding.encoder_factory = Some("vtenc_h264".into());
            let encoder = build_video_encoder(&config.video.encoding)
                .expect("initialize VideoToolbox encoder properties");
            assert_eq!(encoder.property::<u32>("bitrate"), 1_000);
            assert_eq!(encoder.property::<i32>("max-keyframe-interval"), 30);
            assert!(encoder.property::<bool>("realtime"));
            assert!(!encoder.property::<bool>("allow-frame-reordering"));
        }

        #[test]
        #[ignore = "requires GStreamer runtime plugins: videotestsrc, x264enc, h264parse"]
        fn synthetic_capture_emits_annex_b_keyframes() {
            let path =
                std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("config/publish_macos.toml");
            let mut config = load_publish_config(&path).unwrap();
            config.video.source.factory = "videotestsrc".into();
            config
                .video
                .source
                .properties
                .insert("is-live".into(), true.into());
            config.video.encoding.width = 320;
            config.video.encoding.height = 240;
            let (sender, mut receiver) = mpsc::channel(4);
            let mut capture = VideoCapture::start(&config, sender, Arc::new(AtomicUsize::new(0)))
                .expect("start synthetic H.264 capture");
            let deadline = Instant::now() + Duration::from_secs(10);
            let keyframe = loop {
                if let Ok(CapturedFrame::Video {
                    payload,
                    is_keyframe: true,
                    ..
                }) = receiver.try_recv()
                {
                    break payload;
                }
                assert!(
                    Instant::now() < deadline,
                    "no keyframe from synthetic capture"
                );
                thread::sleep(Duration::from_millis(10));
            };
            capture.shutdown();
            assert!(
                keyframe.starts_with(&[0, 0, 0, 1]) || keyframe.starts_with(&[0, 0, 1]),
                "expected Annex-B start code, got {:?}",
                &keyframe[..keyframe.len().min(8)]
            );
            // h264parse must repeat SPS/PPS with keyframes for late subscribers.
            assert!(
                keyframe
                    .windows(4)
                    .any(|w| w[..3] == [0, 0, 1] && w[3] & 0x1f == 7),
                "missing SPS"
            );
            assert!(
                keyframe
                    .windows(4)
                    .any(|w| w[..3] == [0, 0, 1] && w[3] & 0x1f == 8),
                "missing PPS"
            );
        }
    }
}

#[cfg(any(target_os = "linux", all(target_os = "macos", target_arch = "aarch64")))]
fn main() -> anyhow::Result<()> {
    use clap::Parser;
    let args = Args::parse();
    moqcast_cli::platform::run(move || app::run(args))
}

#[cfg(not(any(target_os = "linux", all(target_os = "macos", target_arch = "aarch64"))))]
fn main() -> anyhow::Result<()> {
    anyhow::bail!("moqcast-publish supports Linux and macOS ARM64 only")
}

#[cfg(test)]
mod cli_tests {
    use super::Args;
    use clap::Parser;
    use std::path::Path;

    #[test]
    fn config_path_keeps_default_and_accepts_override() {
        let args = Args::try_parse_from(["moqcast-publish"]).unwrap();
        assert_eq!(
            args.config,
            Path::new(moqcast_cli::platform::DEFAULT_PUBLISH_CONFIG)
        );
        let args =
            Args::try_parse_from(["moqcast-publish", "--config", "custom-publish.toml"]).unwrap();
        assert_eq!(args.config, Path::new("custom-publish.toml"));
    }
}
