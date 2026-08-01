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
    use moqcast_client::{NativeClient, NativeClientConfig, SessionRequest, Subscriber};
    use moqcast_core::{
        AudioCodecCapability, ClientCapabilities, MediaObjectHeader, PayloadKind, SessionRole,
        TrackName, VideoCodecCapability,
    };
    use serde::Deserialize;
    use std::collections::BTreeMap;
    use std::fs;
    use std::path::{Path, PathBuf};

    const DEFAULT_CONFIG_PATH: &str = "apps/linux/config/watch.toml";
    const AUDIO_PAYLOAD_CONFIG_LEN: usize = 8;
    const PLAYOUT_MAX_QUEUE_US: u64 = 80_000;
    const VIDEO_DEBUG_LOG_INTERVAL: u64 = 30;
    const AUDIO_DEBUG_LOG_INTERVAL: u64 = 50;
    const DEBUG_PREFIX_LEN: usize = 12;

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

    #[derive(Debug, Deserialize)]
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
        let session = client
            .create_session(SessionRequest {
                role: SessionRole::Subscriber,
                tenant_id: config.session.tenant_id.clone(),
                room_id: config.session.room_id.clone(),
                user_id: config.session.user_id.clone(),
                target_publisher_id: Some(config.session.publisher_id.clone()),
                capabilities: capabilities(&config),
            })
            .await?;

        let mut player = MediaPlayer::new(&config)?;
        if !config.video.enabled {
            bail!("video.enabled=false is not supported; the watch client requires a video track");
        }
        let mut video = client
            .connect_subscriber(&session, &config.video.track)
            .await?;
        println!(
            "connected to video track {} codec={}; waiting for a keyframe",
            config.video.track,
            normalized_video_codec(&config.video)
        );

        if audio_enabled(&config) {
            let audio_track = audio_track(&config)?;
            let mut audio = client.connect_subscriber(&session, audio_track).await?;
            println!(
                "connected to audio track {} codec={}; waiting for audio packets",
                audio_track,
                normalized_audio_codec(audio_config_ref(&config)?)
            );
            run_audio_video(&mut video, &mut audio, &mut player).await
        } else {
            run_video(&mut video, &mut player).await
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

    async fn run_video(video: &mut Subscriber, player: &mut MediaPlayer) -> Result<()> {
        while let Some(object) = video.next().await {
            if object.header.payload_kind == PayloadKind::EncodedVideoChunk {
                player.push_video(&object.header, &object.payload)?;
            }
        }
        Err(anyhow!("video media connection closed"))
    }

    async fn run_audio_video(
        video: &mut Subscriber,
        audio: &mut Subscriber,
        player: &mut MediaPlayer,
    ) -> Result<()> {
        loop {
            tokio::select! {
                object = video.next() => match object {
                    Some(object) if object.header.payload_kind == PayloadKind::EncodedVideoChunk => {
                        player.push_video(&object.header, &object.payload)?;
                    }
                    Some(_) => {}
                    None => return Err(anyhow!("video media connection closed")),
                },
                object = audio.next() => match object {
                    Some(object) if object.header.payload_kind == PayloadKind::EncodedAudioBatch => {
                        player.push_audio(&object.header, &object.payload)?;
                    }
                    Some(_) => {}
                    None => return Err(anyhow!("audio media connection closed")),
                },
            }
        }
    }

    fn capabilities(config: &WatchConfig) -> ClientCapabilities {
        let mut tracks = vec![TrackName(config.video.track.clone())];
        let mut audio_codecs = Vec::new();

        if let Some(audio) = config.audio.as_ref().filter(|audio| audio.enabled) {
            tracks.push(TrackName(audio.track.clone()));
            audio_codecs.push(AudioCodecCapability {
                codec: normalized_audio_codec(audio),
                sample_rate: 48_000,
                channels: 2,
            });
        }

        ClientCapabilities {
            transports: vec!["webtransport".to_string()],
            moq_draft: "draft-18".to_string(),
            object_formats: vec![moqcast_core::ENCODED_FRAME_OBJECT_FORMAT.to_string()],
            media_protocols: vec![moqcast_core::CURRENT_MEDIA_PROTOCOL],
            video_codecs: vec![VideoCodecCapability {
                codec: normalized_video_codec(&config.video),
                width: 1280,
                height: 720,
                fps: 30,
                bitrate_bps: 1_000_000,
            }],
            audio_codecs,
            tracks,
        }
    }

    struct MediaPlayer {
        video: AppSrcPipeline,
        audio: Option<(AudioConfig, AppSrcPipeline)>,
        audio_sink: Option<ElementNodeConfig>,
        audio_decoder_factory: Option<String>,
        audio_decoder_properties: BTreeMap<String, toml::Value>,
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
            self.video.push(
                header.timing.capture_timestamp_us,
                header.duration_us.unwrap_or(33_333),
                payload,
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
            let (_, pipeline) = self.audio.as_mut().expect("audio pipeline is initialized");
            pipeline.push(
                header.timing.capture_timestamp_us,
                header.duration_us.unwrap_or(20_000),
                audio.packet,
            )
        }
    }

    #[derive(Clone)]
    struct ElementNodeConfigClone(ElementNodeConfig);

    struct AppSrcPipeline {
        pipeline: gst::Pipeline,
        source: gst_app::AppSrc,
        first_timestamp_us: Option<u64>,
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
            Ok(Self {
                pipeline,
                source,
                first_timestamp_us: None,
            })
        }

        fn push(&mut self, timestamp_us: u64, duration_us: u64, payload: &[u8]) -> Result<()> {
            let base = self.first_timestamp_us.get_or_insert(timestamp_us);
            let relative_timestamp_us = timestamp_us.saturating_sub(*base);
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
        config.codec.trim().to_ascii_lowercase()
    }

    fn normalized_audio_codec(config: &AudioWatchConfig) -> String {
        config.codec.trim().to_ascii_lowercase()
    }

    fn ensure_supported_video_codec(config: &VideoWatchConfig) -> Result<()> {
        match normalized_video_codec(config).as_str() {
            "vp8" | "h264" => Ok(()),
            other => bail!("unsupported video codec '{other}', expected vp8 or h264"),
        }
    }

    fn ensure_supported_audio_codec(config: &AudioWatchConfig) -> Result<()> {
        match normalized_audio_codec(config).as_str() {
            "opus" => Ok(()),
            other => bail!("unsupported audio codec '{other}', expected opus"),
        }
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
        if payload.len() < AUDIO_PAYLOAD_CONFIG_LEN {
            return Err(anyhow!("audio payload is shorter than its MCA1 header"));
        }
        if payload[0..4] != *b"MCA1" {
            return Err(anyhow!("unsupported audio payload magic"));
        }
        let sample_rate = u16::from_be_bytes([payload[4], payload[5]]) as u32;
        let channels = payload[6];
        if sample_rate == 0 || channels == 0 || payload[7] != 0 {
            return Err(anyhow!("invalid MCA1 audio configuration"));
        }
        Ok(AudioPayload {
            config: AudioConfig {
                sample_rate,
                channels,
            },
            packet: &payload[AUDIO_PAYLOAD_CONFIG_LEN..],
        })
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
