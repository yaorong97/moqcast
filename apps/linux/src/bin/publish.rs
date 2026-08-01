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
        media_object, video_profile_is_allowed, NativeClient, NativeClientConfig, Publisher,
        SessionRequest, SignalingSocket,
    };
    use moqcast_core::{
        AudioCodecCapability, ClientCapabilities, ObjectPriority, PayloadKind, SessionRole,
        TrackName, VideoCodecCapability,
    };
    use serde::Deserialize;
    use serde_json::json;
    use std::collections::BTreeMap;
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };
    use std::thread;
    use std::time::{SystemTime, UNIX_EPOCH};
    use tokio::sync::mpsc;

    const DEFAULT_CONFIG_PATH: &str = "apps/linux/config/publish.toml";
    const VIDEO_CAPTURE_QUEUE_CAPACITY: usize = 4;
    const AUDIO_CAPTURE_QUEUE_CAPACITY: usize = 128;
    const VIDEO_DEBUG_LOG_INTERVAL: u64 = 30;
    const AUDIO_DEBUG_LOG_INTERVAL: u64 = 50;
    const DEBUG_PREFIX_LEN: usize = 12;
    const AUDIO_PAYLOAD_CONFIG_LEN: usize = 8;

    #[derive(Debug, Parser)]
    #[command(name = "moqcast-linux-publish")]
    struct Args {
        #[arg(long, default_value = DEFAULT_CONFIG_PATH)]
        config: PathBuf,
    }

    #[derive(Debug, Deserialize)]
    struct PublishConfig {
        session: SessionConfig,
        video: VideoPublishConfig,
        #[serde(default)]
        audio: Option<AudioPublishConfig>,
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
        let session = client
            .create_session(SessionRequest {
                role: SessionRole::Publisher,
                tenant_id: config.session.tenant_id.clone(),
                room_id: config.session.room_id.clone(),
                user_id: config.session.user_id.clone(),
                target_publisher_id: None,
                capabilities: capabilities(&config)?,
            })
            .await?;
        let requested_video_profile = video_capability(&config);
        if !video_profile_is_allowed(&session, &requested_video_profile) {
            bail!(
                "signaling server does not allow configured video profile {} {}x{}@{}fps {}bps",
                requested_video_profile.codec,
                requested_video_profile.width,
                requested_video_profile.height,
                requested_video_profile.fps,
                requested_video_profile.bitrate_bps,
            );
        }
        let publisher = client.connect_publisher(&session).await?;
        let mut signaling = client.connect_signaling(&session).await?;
        announce_tracks(&mut signaling, &session.namespace, &config, true).await?;

        let (video_sender, video_receiver) = mpsc::channel(VIDEO_CAPTURE_QUEUE_CAPACITY);
        let (audio_sender, audio_receiver) = mpsc::channel(AUDIO_CAPTURE_QUEUE_CAPACITY);
        let mut video_capture = VideoCapture::start(&config, video_sender)?;
        let mut audio_capture = if audio_enabled(&config) {
            Some(AudioCapture::start(&config, audio_sender)?)
        } else {
            None
        };

        println!(
            "publishing video source={} codec={} {}x{}@{}fps bitrate={}bps{} to {}",
            config.video.source.factory,
            normalized_video_codec(&config.video.encoding),
            config.video.encoding.width,
            config.video.encoding.height,
            config.video.encoding.fps,
            config.video.encoding.bitrate_bps,
            if audio_enabled(&config) {
                format!(
                    " + audio {} {}Hz/{}ch",
                    normalized_audio_codec(audio_encoding(&config)?),
                    audio_encoding(&config)?.sample_rate,
                    audio_encoding(&config)?.channels
                )
            } else {
                String::new()
            },
            session.endpoint
        );
        println!(
            "publisher_id={}; viewers can subscribe to {}",
            session.namespace.publisher_id.0, config.video.track
        );

        let result = send_capture(
            video_receiver,
            audio_receiver,
            publisher,
            &mut signaling,
            &config,
        )
        .await;

        video_capture.shutdown();
        if let Some(capture) = audio_capture.as_mut() {
            capture.shutdown();
        }
        let unpublish_result =
            announce_tracks(&mut signaling, &session.namespace, &config, false).await;
        let close_result = signaling.close().await;
        unpublish_result?;
        close_result?;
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
        mut video_samples: mpsc::Receiver<CapturedFrame>,
        mut audio_samples: mpsc::Receiver<CapturedFrame>,
        mut publisher: Publisher,
        signaling: &mut SignalingSocket,
        config: &PublishConfig,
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

        loop {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {
                    publisher.finish().await?;
                    return Ok(());
                }
                event = signaling.next_text() => {
                    if event?.is_none() {
                        return Err(anyhow!("signaling websocket closed"));
                    }
                    // Snapshot and control events are drained here. Keyframe and
                    // adaptation handling follows when platform encoders gain a control channel.
                }
                frame = video_samples.recv() => {
                    match frame.ok_or_else(|| anyhow!("GStreamer video capture pipeline stopped"))? {
                        CapturedFrame::Video { payload, is_keyframe, duration_us } => {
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
                            publisher.send(&object).await?;
                            video_object_id = video_object_id.saturating_add(1);
                            video_sequence = video_sequence.saturating_add(1);
                        }
                        CapturedFrame::Audio { .. } => {}
                    }
                }
                frame = audio_samples.recv() => {
                    match frame.ok_or_else(|| anyhow!("GStreamer audio capture pipeline stopped"))? {
                        CapturedFrame::Audio { packet, duration_us } => {
                            let audio = enabled_audio(config)?
                                .ok_or_else(|| anyhow!("audio frame received while audio is disabled"))?;
                            let encoding = audio.encoding.as_ref().expect("validated");
                            let payload = encode_audio_payload(packet.as_slice(), encoding)?;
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
                            publisher.send(&object).await?;
                            audio_object_id = audio_object_id.saturating_add(1);
                            audio_sequence = audio_sequence.saturating_add(1);
                        }
                        CapturedFrame::Video { .. } => {}
                    }
                }
            }
        }
    }

    fn capabilities(config: &PublishConfig) -> Result<ClientCapabilities> {
        let mut tracks = vec![TrackName(config.video.track.clone())];
        let mut audio_codecs = Vec::new();

        if let Some(audio) = enabled_audio(config)? {
            let encoding = audio.encoding.as_ref().expect("validated");
            tracks.push(TrackName(audio.track.clone()));
            audio_codecs.push(AudioCodecCapability {
                codec: normalized_audio_codec(encoding),
                sample_rate: encoding.sample_rate,
                channels: encoding.channels,
            });
        }

        Ok(ClientCapabilities {
            transports: vec!["webtransport".to_string()],
            moq_draft: "draft-18".to_string(),
            object_formats: vec![moqcast_core::ENCODED_FRAME_OBJECT_FORMAT.to_string()],
            media_protocols: vec![moqcast_core::CURRENT_MEDIA_PROTOCOL],
            video_codecs: vec![video_capability(config)],
            audio_codecs,
            tracks,
        })
    }

    fn video_capability(config: &PublishConfig) -> VideoCodecCapability {
        VideoCodecCapability {
            codec: normalized_video_codec(&config.video.encoding),
            width: config.video.encoding.width,
            height: config.video.encoding.height,
            fps: config.video.encoding.fps,
            bitrate_bps: config.video.encoding.bitrate_bps,
        }
    }

    async fn announce_tracks(
        signaling: &mut SignalingSocket,
        namespace: &moqcast_core::Namespace,
        config: &PublishConfig,
        published: bool,
    ) -> Result<()> {
        let event_type = if published {
            "track.published"
        } else {
            "track.unpublished"
        };
        signaling
            .send_json(&json!({
                "type": event_type,
                "track": {
                    "namespace": namespace,
                    "track": config.video.track,
                    "kind": "video",
                    "codec": normalized_video_codec(&config.video.encoding),
                    "width": config.video.encoding.width,
                    "height": config.video.encoding.height,
                    "fps": config.video.encoding.fps,
                    "bitrate_bps": config.video.encoding.bitrate_bps,
                }
            }))
            .await?;
        if let Some(audio) = enabled_audio(config)? {
            let encoding = audio.encoding.as_ref().expect("validated");
            signaling
                .send_json(&json!({
                    "type": event_type,
                    "track": {
                        "namespace": namespace,
                        "track": audio.track,
                        "kind": "audio",
                        "codec": normalized_audio_codec(encoding),
                        "width": null,
                        "height": null,
                        "fps": null,
                        "bitrate_bps": encoding.bitrate_bps,
                    }
                }))
                .await?;
        }
        Ok(())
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
    }

    impl VideoCapture {
        fn start(config: &PublishConfig, sender: mpsc::Sender<CapturedFrame>) -> Result<Self> {
            gst::init().context("initialize GStreamer")?;

            let pipeline = gst::Pipeline::new();
            let source = build_node_element(&config.video.source, "moqcast_video_source")?;
            let caps = element("capsfilter", "moqcast_video_caps")?;
            caps.set_property("caps", video_source_caps(config));
            let decoder = element("decodebin", "moqcast_video_decoder")?;
            let convert = element("videoconvert", "moqcast_video_convert")?;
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
                    &encoder,
                    parser,
                    sink.upcast_ref(),
                ])?;
                gst::Element::link_many([&source, &caps, &decoder])?;
                gst::Element::link_many([&convert, &encoder, parser, sink.upcast_ref()])?;
            } else {
                pipeline.add_many([
                    &source,
                    &caps,
                    &decoder,
                    &convert,
                    &encoder,
                    sink.upcast_ref(),
                ])?;
                gst::Element::link_many([&source, &caps, &decoder])?;
                gst::Element::link_many([&convert, &encoder, sink.upcast_ref()])?;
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
                        let frame = CapturedFrame::Video {
                            payload: map.as_slice().to_vec(),
                            is_keyframe: !buffer.flags().contains(gst::BufferFlags::DELTA_UNIT),
                            duration_us: buffer
                                .duration()
                                .map(|duration| duration.useconds())
                                .filter(|duration| *duration > 0),
                        };
                        let _ = sender.try_send(frame);
                        Ok(gst::FlowSuccess::Ok)
                    })
                    .build(),
            );
            pipeline
                .set_state(gst::State::Playing)
                .context("start video capture pipeline")?;
            Ok(Self { pipeline })
        }

        fn shutdown(&mut self) {
            let _ = self.pipeline.set_state(gst::State::Null);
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
        fn start(config: &PublishConfig, sender: mpsc::Sender<CapturedFrame>) -> Result<Self> {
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
                        let frame = CapturedFrame::Audio {
                            packet: map.as_slice().to_vec(),
                            duration_us: buffer
                                .duration()
                                .map(|duration| duration.useconds())
                                .filter(|duration| *duration > 0),
                        };
                        let _ = sender.try_send(frame);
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
        encoding.codec.trim().to_ascii_lowercase()
    }

    fn normalized_audio_codec(encoding: &AudioEncodingConfig) -> String {
        encoding.codec.trim().to_ascii_lowercase()
    }

    fn ensure_supported_video_codec(encoding: &VideoEncodingConfig) -> Result<()> {
        match normalized_video_codec(encoding).as_str() {
            "vp8" | "h264" => Ok(()),
            other => bail!("unsupported video codec '{other}', expected vp8 or h264"),
        }
    }

    fn ensure_supported_audio_codec(encoding: &AudioEncodingConfig) -> Result<()> {
        match normalized_audio_codec(encoding).as_str() {
            "opus" => Ok(()),
            other => bail!("unsupported audio codec '{other}', expected opus"),
        }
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

    fn encode_audio_payload(packet: &[u8], encoding: &AudioEncodingConfig) -> Result<Vec<u8>> {
        let sample_rate = u16::try_from(encoding.sample_rate)
            .context("audio sample_rate must fit into MCA1 header")?;
        let mut payload = Vec::with_capacity(AUDIO_PAYLOAD_CONFIG_LEN + packet.len());
        payload.extend_from_slice(b"MCA1");
        payload.extend_from_slice(&sample_rate.to_be_bytes());
        payload.push(encoding.channels);
        payload.push(0);
        payload.extend_from_slice(packet);
        Ok(payload)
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

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn encodes_mca1_audio_payload() {
            let encoding = AudioEncodingConfig {
                codec: "opus".to_string(),
                sample_rate: 48_000,
                channels: 2,
                bitrate_bps: 48_000,
                frame_duration_ms: 20,
                encoder_factory: None,
                encoder_properties: BTreeMap::new(),
            };
            assert_eq!(
                encode_audio_payload(&[1, 2], &encoding).expect("payload"),
                vec![b'M', b'C', b'A', b'1', 0xbb, 0x80, 2, 0, 1, 2]
            );
        }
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
