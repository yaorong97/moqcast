//! Linux native watch client for the current MoqCast Web MVP.
//!
//! `moqcast-client` owns signaling and WebTransport. This Linux shell uses
//! GStreamer `appsrc` so each MoqCast object remains one encoded frame at the
//! decoder boundary. A TOML config file describes session, subscribed tracks,
//! decoder selection, and playout sinks.

#[cfg(target_os = "linux")]
mod linux {
    use anyhow::{anyhow, bail, Context, Result};
    use clap::Parser;
    use gstreamer as gst;
    use gstreamer::prelude::*;
    use gstreamer_app as gst_app;
    use moqcast_client::{
        decode_mca1_audio_payload,
        ensure_supported_audio_codec as sdk_ensure_supported_audio_codec,
        ensure_supported_video_codec as sdk_ensure_supported_video_codec, normalize_codec_name,
        AudioPayloadConfig, NativeAudioProfile, NativeClient, NativeClientConfig,
        NativeMediaJitterBuffer, NativeReconnectPolicy, NativeSubscriberQoeReport,
        NativeSubscriberSession, NativeSubscriberSessionConfig, NativeVideoProfile,
        ReceivedMediaObject,
    };
    use moqcast_core::{MediaObjectHeader, PayloadKind};
    use serde::Deserialize;
    use std::collections::BTreeMap;
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

    const DEFAULT_CONFIG_PATH: &str = "apps/linux/config/watch.toml";
    const PLAYOUT_MAX_QUEUE_US: u64 = 80_000;
    const VIDEO_DEBUG_LOG_INTERVAL: u64 = 30;
    const AUDIO_DEBUG_LOG_INTERVAL: u64 = 50;
    const DEBUG_PREFIX_LEN: usize = 12;
    const QOE_REPORT_INTERVAL: Duration = Duration::from_secs(2);
    const KEYFRAME_REQUEST_MIN_INTERVAL: Duration = Duration::from_millis(800);
    const MEDIA_REORDER_WINDOW: usize = 3;

    #[derive(Debug, Parser)]
    #[command(name = "moqcast-linux-watch")]
    struct Args {
        #[arg(long, default_value = DEFAULT_CONFIG_PATH)]
        config: PathBuf,
    }

    #[derive(Debug, Deserialize)]
    struct WatchConfig {
        session: SessionConfig,
        video: VideoWatchConfig,
        #[serde(default)]
        audio: Option<AudioWatchConfig>,
    }

    #[derive(Debug, Deserialize)]
    struct SessionConfig {
        signaling_url: String,
        tenant_id: String,
        room_id: String,
        user_id: String,
        publisher_id: String,
        #[serde(default)]
        insecure: bool,
    }

    #[derive(Debug, Deserialize)]
    struct VideoWatchConfig {
        #[serde(default = "default_video_enabled")]
        enabled: bool,
        #[serde(default = "default_video_track")]
        track: String,
        #[serde(default = "default_video_codec")]
        codec: String,
        #[serde(default = "default_video_width")]
        width: u32,
        #[serde(default = "default_video_height")]
        height: u32,
        #[serde(default = "default_video_fps")]
        fps: u32,
        #[serde(default = "default_video_bitrate_bps")]
        bitrate_bps: u32,
        #[serde(default)]
        decoder_factory: Option<String>,
        #[serde(default)]
        decoder_properties: BTreeMap<String, toml::Value>,
        #[serde(default = "default_video_sink")]
        sink: ElementNodeConfig,
    }

    #[derive(Debug, Deserialize)]
    struct AudioWatchConfig {
        #[serde(default = "default_audio_enabled")]
        enabled: bool,
        #[serde(default = "default_audio_track")]
        track: String,
        #[serde(default = "default_audio_codec")]
        codec: String,
        #[serde(default)]
        decoder_factory: Option<String>,
        #[serde(default)]
        decoder_properties: BTreeMap<String, toml::Value>,
        #[serde(default = "default_audio_sink")]
        sink: ElementNodeConfig,
    }

    #[derive(Clone, Debug, Deserialize)]
    struct ElementNodeConfig {
        factory: String,
        #[serde(default)]
        properties: BTreeMap<String, toml::Value>,
    }

    fn default_video_enabled() -> bool {
        true
    }

    fn default_audio_enabled() -> bool {
        true
    }

    fn default_video_track() -> String {
        "camera/main/video".to_string()
    }

    fn default_audio_track() -> String {
        "microphone/main/audio".to_string()
    }

    fn default_video_codec() -> String {
        "vp8".to_string()
    }

    fn default_video_width() -> u32 {
        1280
    }
    fn default_video_height() -> u32 {
        720
    }
    fn default_video_fps() -> u32 {
        30
    }
    fn default_video_bitrate_bps() -> u32 {
        1_000_000
    }

    fn default_audio_codec() -> String {
        "opus".to_string()
    }

    fn default_video_sink() -> ElementNodeConfig {
        ElementNodeConfig {
            factory: "autovideosink".to_string(),
            properties: BTreeMap::new(),
        }
    }

    fn default_audio_sink() -> ElementNodeConfig {
        ElementNodeConfig {
            factory: "autoaudiosink".to_string(),
            properties: BTreeMap::new(),
        }
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    struct AudioConfig {
        sample_rate: u32,
        channels: u8,
    }

    struct AudioPayload<'a> {
        config: AudioConfig,
        packet: &'a [u8],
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
        let mut player = MediaPlayer::new(&config)?;
        if !config.video.enabled {
            bail!("video.enabled=false is not supported; the watch client requires a video track");
        }
        println!(
            "connected to video track {} codec={}; waiting for a keyframe",
            config.video.track,
            normalized_video_codec(&config.video)
        );

        if audio_enabled(&config) {
            let audio_track = audio_track(&config)?;
            println!(
                "connected to audio track {} codec={}; waiting for audio packets",
                audio_track,
                normalized_audio_codec(audio_config_ref(&config)?)
            );
        }
        let reconnect = NativeReconnectPolicy::default();
        let mut attempt = 0;
        loop {
            match client
                .start_subscriber_session(subscriber_session_config(&config))
                .await
            {
                Ok(mut subscriber_session) => {
                    attempt = 0;
                    println!(
                        "subscriber WebTransport connected to {}",
                        subscriber_session.endpoint()
                    );
                    let result = run_media(&mut subscriber_session, &mut player, &config).await;
                    let _ = subscriber_session.finish().await;
                    match result {
                        Ok(()) => return Ok(()),
                        Err(error) => eprintln!("subscriber connection ended: {error:#}"),
                    }
                }
                Err(error) => eprintln!("subscriber connection failed: {error:#}"),
            }
            let delay = reconnect.delay_for_attempt(attempt);
            attempt = attempt.saturating_add(1);
            eprintln!("retrying subscriber session in {} ms", delay.as_millis());
            tokio::select! {
                _ = tokio::signal::ctrl_c() => return Ok(()),
                _ = tokio::time::sleep(delay) => {}
            }
        }
    }

    fn load_config(path: &Path) -> Result<WatchConfig> {
        let raw = fs::read_to_string(path)
            .with_context(|| format!("read watch config {}", path.display()))?;
        let config: WatchConfig =
            toml::from_str(&raw).with_context(|| format!("parse TOML {}", path.display()))?;
        validate_config(&config)?;
        Ok(config)
    }

    fn validate_config(config: &WatchConfig) -> Result<()> {
        if config.session.publisher_id.trim().is_empty() {
            bail!("session.publisher_id must not be empty");
        }
        if !config.video.enabled {
            bail!("video.enabled must be true");
        }
        if config.video.track.trim().is_empty() {
            bail!("video.track must not be empty");
        }
        ensure_supported_video_codec(&config.video)?;

        if let Some(audio) = config.audio.as_ref().filter(|audio| audio.enabled) {
            if audio.track.trim().is_empty() {
                bail!("audio.track must not be empty");
            }
            ensure_supported_audio_codec(audio)?;
        }

        Ok(())
    }

    async fn run_media(
        subscriber_session: &mut NativeSubscriberSession,
        player: &mut MediaPlayer,
        config: &WatchConfig,
    ) -> Result<()> {
        let started_at = Instant::now();
        let mut metrics = WatchMetrics {
            // A late subscriber must never try to feed a delta frame into a
            // fresh decoder. This mirrors the Web viewer's initial state.
            waiting_for_keyframe: true,
            ..Default::default()
        };
        let mut video_jitter = NativeMediaJitterBuffer::new(MEDIA_REORDER_WINDOW);
        let mut audio_jitter = NativeMediaJitterBuffer::new(MEDIA_REORDER_WINDOW);
        let mut last_keyframe_request = None;
        let mut qoe_tick = tokio::time::interval(QOE_REPORT_INTERVAL);
        qoe_tick.tick().await;
        loop {
            let object = tokio::select! {
                object = subscriber_session.next() => object?,
                _ = qoe_tick.tick() => {
                    let video_jitter_stats = video_jitter.stats();
                    let audio_jitter_stats = audio_jitter.stats();
                    let report = metrics.qoe_report(
                        config.video.track.clone(),
                        started_at,
                        player,
                        video_jitter_stats.dropped_gap_objects,
                        audio_jitter_stats.dropped_late_objects + audio_jitter_stats.dropped_gap_objects,
                    );
                    subscriber_session.send_qoe_report(&report).await?;
                    metrics.last_report_at = Some(Instant::now());
                    continue;
                }
            };
            let Some(object) = object else {
                break;
            };
            match object {
                ReceivedMediaObject::Video(object)
                    if object.header.payload_kind == PayloadKind::EncodedVideoChunk =>
                {
                    for object in video_jitter.push(object) {
                        metrics.record_receive(&object.header, object.payload.len());
                        if object.header.priority == moqcast_core::ObjectPriority::VideoKeyframe {
                            metrics.waiting_for_keyframe = false;
                        } else if metrics.waiting_for_keyframe {
                            metrics.video_decode_gap_count =
                                metrics.video_decode_gap_count.saturating_add(1);
                            maybe_request_keyframe(
                                subscriber_session,
                                &config.video.track,
                                "waiting_for_keyframe",
                                &mut last_keyframe_request,
                            )
                            .await?;
                            continue;
                        }
                        if let Err(error) = player.push_video(&object.header, &object.payload) {
                            metrics.decode_errors = metrics.decode_errors.saturating_add(1);
                            metrics.waiting_for_keyframe = true;
                            eprintln!("video playout rejected object: {error:#}");
                            maybe_request_keyframe(
                                subscriber_session,
                                &config.video.track,
                                "video_decode_error",
                                &mut last_keyframe_request,
                            )
                            .await?;
                        } else {
                            metrics.video_frames = metrics.video_frames.saturating_add(1);
                            metrics.first_frame_at.get_or_insert_with(Instant::now);
                        }
                    }
                }
                ReceivedMediaObject::Audio(object)
                    if object.header.payload_kind == PayloadKind::EncodedAudioBatch =>
                {
                    for object in audio_jitter.push(object) {
                        metrics.record_receive(&object.header, object.payload.len());
                        if let Err(error) = player.push_audio(&object.header, &object.payload) {
                            metrics.decode_errors = metrics.decode_errors.saturating_add(1);
                            eprintln!("audio playout rejected object: {error:#}");
                        } else {
                            metrics.audio_frames = metrics.audio_frames.saturating_add(1);
                        }
                    }
                }
                _ => {}
            }
        }
        Err(anyhow!("media connection closed"))
    }

    fn subscriber_session_config(config: &WatchConfig) -> NativeSubscriberSessionConfig {
        NativeSubscriberSessionConfig {
            tenant_id: config.session.tenant_id.clone(),
            room_id: config.session.room_id.clone(),
            user_id: config.session.user_id.clone(),
            publisher_id: config.session.publisher_id.clone(),
            video_profiles: vec![video_profile(config)],
            audio_profiles: audio_profiles(config),
        }
    }

    fn video_profile(config: &WatchConfig) -> NativeVideoProfile {
        NativeVideoProfile {
            track: config.video.track.clone(),
            codec: normalized_video_codec(&config.video),
            width: config.video.width,
            height: config.video.height,
            fps: config.video.fps,
            bitrate_bps: config.video.bitrate_bps,
        }
    }

    fn audio_profiles(config: &WatchConfig) -> Vec<NativeAudioProfile> {
        config
            .audio
            .as_ref()
            .filter(|audio| audio.enabled)
            .map(|audio| NativeAudioProfile {
                track: audio.track.clone(),
                codec: normalized_audio_codec(audio),
                sample_rate: 48_000,
                channels: 2,
                bitrate_bps: None,
            })
            .into_iter()
            .collect()
    }

    #[derive(Default)]
    struct WatchMetrics {
        received_bytes: u64,
        received_objects: u64,
        video_frames: u64,
        audio_frames: u64,
        decode_errors: u64,
        video_decode_gap_count: u64,
        waiting_for_keyframe: bool,
        first_frame_at: Option<Instant>,
        last_capture_timestamp_us: Option<u64>,
        last_report_at: Option<Instant>,
    }

    impl WatchMetrics {
        fn record_receive(&mut self, header: &MediaObjectHeader, payload_len: usize) {
            self.received_objects = self.received_objects.saturating_add(1);
            self.received_bytes = self.received_bytes.saturating_add(payload_len as u64);
            self.last_capture_timestamp_us = Some(header.timing.capture_timestamp_us);
        }

        fn qoe_report(
            &self,
            track: String,
            started_at: Instant,
            player: &MediaPlayer,
            video_gap_drops: u64,
            audio_jitter_drops: u64,
        ) -> NativeSubscriberQoeReport {
            let elapsed_seconds = started_at.elapsed().as_secs_f64().max(0.001);
            let latency_ms = self.last_capture_timestamp_us.map(capture_latency_ms);
            let av_sync_skew_ms = player.av_sync_skew_ms();
            NativeSubscriberQoeReport {
                track,
                first_frame_ms: self
                    .first_frame_at
                    .map(|at| at.duration_since(started_at).as_millis() as u64),
                receive_kbps: (self.received_bytes as f64 * 8.0 / 1_000.0) / elapsed_seconds,
                // appsrc hands one encoded MoqCast object to the decoder per
                // successful push. GStreamer does not expose an accurate
                // cross-plugin decoded-frame count, so this is intentionally
                // a conservative ingest/paint approximation.
                decode_fps: self.video_frames as f64 / elapsed_seconds,
                paint_fps: self.video_frames as f64 / elapsed_seconds,
                latency_ms,
                receive_latency_ms: latency_ms,
                decode_latency_ms: None,
                paint_latency_ms: latency_ms,
                audio_playout_queue_ms: player.audio_queue_ms(),
                audio_playout_latency_ms: player.audio_latency_ms(),
                av_sync_skew_ms,
                av_sync_corrections: Some(player.av_sync_corrections),
                audio_jitter_underflow_frames: Some(0),
                audio_jitter_dropped_frames: Some(audio_jitter_drops),
                video_decode_gap_count: Some(
                    self.video_decode_gap_count.saturating_add(video_gap_drops),
                ),
                video_decode_max_gap_ms: None,
                decode_errors: self.decode_errors,
                waiting_for_keyframe: self.waiting_for_keyframe,
                relay_track_dropped_delta: None,
                relay_track_slow_subscribers: None,
                relay_subscriber_queued_objects: None,
                relay_subscriber_queued_bytes: None,
                relay_subscriber_slow_strikes: None,
            }
        }
    }

    fn capture_latency_ms(capture_timestamp_us: u64) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|now| now.as_micros() as u64)
            .unwrap_or(capture_timestamp_us)
            .saturating_sub(capture_timestamp_us)
            / 1_000
    }

    async fn maybe_request_keyframe(
        subscriber_session: &mut NativeSubscriberSession,
        track: &str,
        reason: &str,
        last_requested: &mut Option<Instant>,
    ) -> Result<()> {
        if last_requested.is_some_and(|at| at.elapsed() < KEYFRAME_REQUEST_MIN_INTERVAL) {
            return Ok(());
        }
        subscriber_session.request_keyframe(track, reason).await?;
        *last_requested = Some(Instant::now());
        println!("requested publisher keyframe track={track} reason={reason}");
        Ok(())
    }

    struct MediaPlayer {
        video: AppSrcPipeline,
        audio: Option<(AudioConfig, AppSrcPipeline)>,
        audio_sink: Option<ElementNodeConfig>,
        audio_decoder_factory: Option<String>,
        audio_decoder_properties: BTreeMap<String, toml::Value>,
        timeline_origin_us: Option<u64>,
        last_video_timestamp_us: Option<u64>,
        last_audio_timestamp_us: Option<u64>,
        av_sync_corrections: u64,
    }

    impl MediaPlayer {
        fn new(config: &WatchConfig) -> Result<Self> {
            gst::init().context("initialize GStreamer")?;
            Ok(Self {
                video: AppSrcPipeline::video(&config.video)?,
                audio: None,
                audio_sink: config.audio.as_ref().map(|audio| audio.sink.clone()),
                audio_decoder_factory: config
                    .audio
                    .as_ref()
                    .and_then(|audio| audio.decoder_factory.clone()),
                audio_decoder_properties: config
                    .audio
                    .as_ref()
                    .map(|audio| audio.decoder_properties.clone())
                    .unwrap_or_default(),
                timeline_origin_us: None,
                last_video_timestamp_us: None,
                last_audio_timestamp_us: None,
                av_sync_corrections: 0,
            })
        }

        fn push_video(&mut self, header: &MediaObjectHeader, payload: &[u8]) -> Result<()> {
            if should_debug_media(header.sequence, VIDEO_DEBUG_LOG_INTERVAL) {
                println!(
                    "watch video object seq={} group={} object={} priority={:?} bytes={} duration_us={:?} prefix={}",
                    header.sequence,
                    header.group_id,
                    header.object_id,
                    header.priority,
                    payload.len(),
                    header.duration_us,
                    hex_prefix(payload)
                );
            }
            self.last_video_timestamp_us = Some(header.timing.capture_timestamp_us);
            let origin = *self
                .timeline_origin_us
                .get_or_insert(header.timing.capture_timestamp_us);
            self.video.push(
                header.timing.capture_timestamp_us,
                header.duration_us.unwrap_or(33_333),
                payload,
                origin,
            )
        }

        fn push_audio(&mut self, header: &MediaObjectHeader, payload: &[u8]) -> Result<()> {
            let audio = decode_audio_payload(payload)?;
            if should_debug_media(header.sequence, AUDIO_DEBUG_LOG_INTERVAL) {
                println!(
                    "watch audio object seq={} bytes={} duration_us={:?} config={}Hz/{}ch packet_prefix={}",
                    header.sequence,
                    payload.len(),
                    header.duration_us,
                    audio.config.sample_rate,
                    audio.config.channels,
                    hex_prefix(audio.packet)
                );
            }
            let needs_reconfigure = match self.audio.as_ref() {
                Some((configured, _)) => *configured != audio.config,
                None => true,
            };
            if needs_reconfigure {
                let sink = self
                    .audio_sink
                    .as_ref()
                    .ok_or_else(|| anyhow!("audio sink config is missing"))?;
                self.audio = Some((
                    audio.config,
                    AppSrcPipeline::audio(
                        audio.config,
                        sink,
                        self.audio_decoder_factory.as_deref(),
                        &self.audio_decoder_properties,
                    )?,
                ));
                println!(
                    "configured audio playout: {} Hz / {} channels",
                    audio.config.sample_rate, audio.config.channels
                );
            }
            self.last_audio_timestamp_us = Some(header.timing.capture_timestamp_us);
            let (_, pipeline) = self.audio.as_mut().expect("audio pipeline is initialized");
            let origin = *self
                .timeline_origin_us
                .get_or_insert(header.timing.capture_timestamp_us);
            pipeline.push(
                header.timing.capture_timestamp_us,
                header.duration_us.unwrap_or(20_000),
                audio.packet,
                origin,
            )
        }

        fn audio_queue_ms(&self) -> Option<u64> {
            self.audio.as_ref().map(|_| PLAYOUT_MAX_QUEUE_US / 1_000)
        }

        fn audio_latency_ms(&self) -> Option<u64> {
            self.last_audio_timestamp_us
                .map(capture_latency_ms)
                .map(|latency| latency.saturating_add(PLAYOUT_MAX_QUEUE_US / 1_000))
        }

        fn av_sync_skew_ms(&self) -> Option<i64> {
            let video_latency = self.last_video_timestamp_us.map(capture_latency_ms)? as i64;
            let audio_latency = self.audio_latency_ms()? as i64;
            Some(video_latency.saturating_sub(audio_latency))
        }
    }

    struct AppSrcPipeline {
        pipeline: gst::Pipeline,
        source: gst_app::AppSrc,
    }

    impl AppSrcPipeline {
        fn video(config: &VideoWatchConfig) -> Result<Self> {
            let source = appsrc("moqcast_video_source", &video_caps(config))?;
            let queue = element("queue", "moqcast_video_queue")?;
            queue.set_property("max-size-time", PLAYOUT_MAX_QUEUE_US * 1_000);
            queue.set_property_from_str("leaky", "downstream");
            let decoder = build_video_decoder(config)?;
            let convert = element("videoconvert", "moqcast_video_convert")?;
            let sink = build_node_element(&config.sink, "moqcast_video_sink")?;
            sink.set_property("sync", false);
            Self::assemble(source, &[queue, decoder, convert, sink])
        }

        fn audio(
            config: AudioConfig,
            sink_config: &ElementNodeConfig,
            decoder_factory: Option<&str>,
            decoder_properties: &BTreeMap<String, toml::Value>,
        ) -> Result<Self> {
            let caps = gst::Caps::builder("audio/x-opus")
                .field("rate", config.sample_rate as i32)
                .field("channels", config.channels as i32)
                .field("channel-mapping-family", 0_i32)
                .build();
            let source = appsrc("moqcast_audio_source", &caps)?;
            let queue = element("queue", "moqcast_audio_queue")?;
            queue.set_property("max-size-time", PLAYOUT_MAX_QUEUE_US * 1_000);
            queue.set_property_from_str("leaky", "downstream");
            let parser = element("opusparse", "moqcast_audio_parser")?;
            let decoder = build_audio_decoder(decoder_factory, decoder_properties)?;
            let convert = element("audioconvert", "moqcast_audio_convert")?;
            let resample = element("audioresample", "moqcast_audio_resample")?;
            let sink = build_node_element(sink_config, "moqcast_audio_sink")?;
            sink.set_property("sync", true);
            Self::assemble(source, &[queue, parser, decoder, convert, resample, sink])
        }

        fn assemble(source: gst_app::AppSrc, downstream: &[gst::Element]) -> Result<Self> {
            let pipeline = gst::Pipeline::new();
            pipeline.add(source.upcast_ref::<gst::Element>())?;
            for element in downstream {
                pipeline.add(element)?;
            }
            let mut elements = Vec::with_capacity(downstream.len() + 1);
            elements.push(source.upcast_ref::<gst::Element>());
            elements.extend(downstream.iter());
            gst::Element::link_many(elements)?;
            pipeline
                .set_state(gst::State::Playing)
                .context("start GStreamer playback pipeline")?;
            Ok(Self { pipeline, source })
        }

        fn push(
            &mut self,
            timestamp_us: u64,
            duration_us: u64,
            payload: &[u8],
            timeline_origin_us: u64,
        ) -> Result<()> {
            let relative_timestamp_us = timestamp_us.saturating_sub(timeline_origin_us);
            let mut buffer =
                gst::Buffer::with_size(payload.len()).context("allocate GStreamer input buffer")?;
            {
                let buffer = buffer
                    .get_mut()
                    .ok_or_else(|| anyhow!("GStreamer buffer is unexpectedly shared"))?;
                {
                    let mut map = buffer
                        .map_writable()
                        .context("map GStreamer input buffer")?;
                    map.as_mut_slice().copy_from_slice(payload);
                }
                buffer.set_pts(gst::ClockTime::from_useconds(relative_timestamp_us));
                buffer.set_duration(gst::ClockTime::from_useconds(duration_us));
            }
            self.source
                .push_buffer(buffer)
                .map_err(|error| anyhow!("GStreamer appsrc rejected media frame: {error:?}"))?;
            Ok(())
        }
    }

    impl Drop for AppSrcPipeline {
        fn drop(&mut self) {
            let _ = self.pipeline.set_state(gst::State::Null);
        }
    }

    fn audio_enabled(config: &WatchConfig) -> bool {
        matches!(config.audio.as_ref(), Some(audio) if audio.enabled)
    }

    fn audio_track(config: &WatchConfig) -> Result<&str> {
        config
            .audio
            .as_ref()
            .filter(|audio| audio.enabled)
            .map(|audio| audio.track.as_str())
            .ok_or_else(|| anyhow!("audio is not enabled"))
    }

    fn audio_config_ref(config: &WatchConfig) -> Result<&AudioWatchConfig> {
        config
            .audio
            .as_ref()
            .filter(|audio| audio.enabled)
            .ok_or_else(|| anyhow!("audio is not enabled"))
    }

    fn normalized_video_codec(config: &VideoWatchConfig) -> String {
        normalize_codec_name(&config.codec)
    }

    fn normalized_audio_codec(config: &AudioWatchConfig) -> String {
        normalize_codec_name(&config.codec)
    }

    fn ensure_supported_video_codec(config: &VideoWatchConfig) -> Result<()> {
        sdk_ensure_supported_video_codec(&config.codec).map(|_| ())
    }

    fn ensure_supported_audio_codec(config: &AudioWatchConfig) -> Result<()> {
        sdk_ensure_supported_audio_codec(&config.codec).map(|_| ())
    }

    fn build_video_decoder(config: &VideoWatchConfig) -> Result<gst::Element> {
        let codec = normalized_video_codec(config);
        let factory = config
            .decoder_factory
            .as_deref()
            .map(str::to_string)
            .unwrap_or(match codec.as_str() {
                "vp8" => "vp8dec".to_string(),
                "h264" => "avdec_h264".to_string(),
                other => bail!("unsupported video codec '{other}'"),
            });
        let decoder = element(&factory, "moqcast_video_decoder")?;
        apply_element_properties(&decoder, &config.decoder_properties)?;
        Ok(decoder)
    }

    fn build_audio_decoder(
        decoder_factory: Option<&str>,
        decoder_properties: &BTreeMap<String, toml::Value>,
    ) -> Result<gst::Element> {
        let factory = decoder_factory.unwrap_or("opusdec");
        let decoder = element(factory, "moqcast_audio_decoder")?;
        apply_element_properties(&decoder, decoder_properties)?;
        Ok(decoder)
    }

    fn build_node_element(config: &ElementNodeConfig, name: &str) -> Result<gst::Element> {
        let element = element(&config.factory, name)?;
        apply_element_properties(&element, &config.properties)?;
        Ok(element)
    }

    fn apply_element_properties(
        element: &gst::Element,
        properties: &BTreeMap<String, toml::Value>,
    ) -> Result<()> {
        for (key, value) in properties {
            let rendered = property_value_as_string(value)?;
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

    fn video_caps(config: &VideoWatchConfig) -> gst::Caps {
        match normalized_video_codec(config).as_str() {
            "vp8" => gst::Caps::builder("video/x-vp8").build(),
            "h264" => gst::Caps::builder("video/x-h264").build(),
            _ => gst::Caps::new_empty(),
        }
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

    fn appsrc(name: &str, caps: &gst::Caps) -> Result<gst_app::AppSrc> {
        let source = element("appsrc", name)?
            .downcast::<gst_app::AppSrc>()
            .map_err(|_| anyhow!("GStreamer appsrc element has an unexpected type"))?;
        source.set_caps(Some(caps));
        source.set_property("is-live", true);
        source.set_property("format", gst::Format::Time);
        source.set_property("block", false);
        Ok(source)
    }

    fn element(factory: &str, name: &str) -> Result<gst::Element> {
        gst::ElementFactory::make(factory)
            .name(name)
            .build()
            .with_context(|| format!("create GStreamer {factory} element"))
    }

    fn decode_audio_payload(payload: &[u8]) -> Result<AudioPayload<'_>> {
        let decoded = decode_mca1_audio_payload(payload)?;
        Ok(AudioPayload {
            config: audio_config(decoded.config),
            packet: decoded.packet,
        })
    }

    fn audio_config(config: AudioPayloadConfig) -> AudioConfig {
        AudioConfig {
            sample_rate: config.sample_rate,
            channels: config.channels,
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn decodes_mca1_audio_payload() {
            let decoded = decode_audio_payload(&[b'M', b'C', b'A', b'1', 0xbb, 0x80, 2, 0, 1, 2])
                .expect("valid MCA1 payload");
            assert_eq!(decoded.config.sample_rate, 48_000);
            assert_eq!(decoded.config.channels, 2);
            assert_eq!(decoded.packet, &[1, 2]);
        }
    }
}

#[cfg(target_os = "linux")]
fn main() -> anyhow::Result<()> {
    linux::run()
}

#[cfg(not(target_os = "linux"))]
fn main() -> anyhow::Result<()> {
    anyhow::bail!("moqcast-linux-watch can only be built and run on Linux")
}
