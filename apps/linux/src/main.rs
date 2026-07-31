//! Linux native watch client for the current MoqCast Web MVP.
//!
//! `moqcast-client` owns signaling and WebTransport. This Linux shell uses
//! GStreamer `appsrc` so each MoqCast object remains one encoded frame at the
//! decoder boundary; a pipe would lose those object boundaries.

#[cfg(target_os = "linux")]
mod linux {
    use anyhow::{anyhow, Context, Result};
    use clap::Parser;
    use gstreamer as gst;
    use gstreamer::prelude::*;
    use gstreamer_app as gst_app;
    use moqcast_client::{NativeClient, NativeClientConfig, SessionRequest, Subscriber};
    use moqcast_core::{
        AudioCodecCapability, ClientCapabilities, MediaObjectHeader, PayloadKind, SessionRole,
        TrackName, VideoCodecCapability,
    };

    const AUDIO_PAYLOAD_CONFIG_LEN: usize = 8;
    const DEFAULT_AUDIO_DURATION_US: u64 = 20_000;
    const DEFAULT_VIDEO_DURATION_US: u64 = 33_333;
    const PLAYOUT_MAX_QUEUE_US: u64 = 80_000;
    const VIDEO_DEBUG_LOG_INTERVAL: u64 = 30;
    const AUDIO_DEBUG_LOG_INTERVAL: u64 = 50;
    const DEBUG_PREFIX_LEN: usize = 12;

    #[derive(Debug, Parser)]
    #[command(name = "moqcast-linux-watch")]
    struct Args {
        #[arg(long, default_value = "http://127.0.0.1:8080/")]
        signaling_url: reqwest::Url,

        #[arg(long, default_value = "demo")]
        tenant_id: String,

        #[arg(long, default_value = "live_123")]
        room_id: String,

        #[arg(long, default_value = "linux_viewer")]
        user_id: String,

        #[arg(long)]
        publisher_id: String,

        /// Accept the local Relay's self-signed certificate. Never use in public deployment.
        #[arg(long, default_value_t = false)]
        insecure: bool,

        #[arg(long, default_value_t = false)]
        no_audio: bool,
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
        let mut config = NativeClientConfig::new(args.signaling_url);
        config.allow_insecure_certificate = args.insecure;
        let client = NativeClient::new(config);
        let session = client
            .create_session(SessionRequest {
                role: SessionRole::Subscriber,
                tenant_id: args.tenant_id,
                room_id: args.room_id,
                user_id: args.user_id,
                target_publisher_id: Some(args.publisher_id),
                capabilities: capabilities(),
            })
            .await?;

        let mut video = client
            .connect_subscriber(&session, "camera/main/video")
            .await?;
        let mut player = MediaPlayer::new()?;
        println!("connected to video track; waiting for a keyframe");

        if args.no_audio {
            run_video(&mut video, &mut player).await
        } else {
            let mut audio = client
                .connect_subscriber(&session, "microphone/main/audio")
                .await?;
            println!("connected to audio track; waiting for Opus packets");
            run_audio_video(&mut video, &mut audio, &mut player).await
        }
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

    fn capabilities() -> ClientCapabilities {
        ClientCapabilities {
            transports: vec!["webtransport".to_string()],
            moq_draft: "draft-18".to_string(),
            object_formats: vec!["encoded-frame".to_string()],
            video_codecs: vec![VideoCodecCapability {
                codec: "vp8".to_string(),
                width: 1280,
                height: 720,
                fps: 30,
                bitrate_bps: 1_000_000,
            }],
            audio_codecs: vec![AudioCodecCapability {
                codec: "opus".to_string(),
                sample_rate: 48_000,
                channels: 2,
            }],
            tracks: vec![
                TrackName("camera/main/video".to_string()),
                TrackName("microphone/main/audio".to_string()),
            ],
        }
    }

    struct MediaPlayer {
        video: AppSrcPipeline,
        audio: Option<(AudioConfig, AppSrcPipeline)>,
    }

    impl MediaPlayer {
        fn new() -> Result<Self> {
            gst::init().context("initialize GStreamer")?;
            Ok(Self {
                video: AppSrcPipeline::video()?,
                audio: None,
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
                header.timestamp_us,
                header.duration_us.unwrap_or(DEFAULT_VIDEO_DURATION_US),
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
                self.audio = Some((audio.config, AppSrcPipeline::audio(audio.config)?));
                println!(
                    "configured Opus playout: {} Hz / {} channels",
                    audio.config.sample_rate, audio.config.channels
                );
            }
            let (_, pipeline) = self.audio.as_mut().expect("audio pipeline is initialized");
            pipeline.push(
                header.timestamp_us,
                header.duration_us.unwrap_or(DEFAULT_AUDIO_DURATION_US),
                audio.packet,
            )
        }
    }

    struct AppSrcPipeline {
        pipeline: gst::Pipeline,
        source: gst_app::AppSrc,
        first_timestamp_us: Option<u64>,
    }

    impl AppSrcPipeline {
        fn video() -> Result<Self> {
            let source = appsrc(
                "moqcast_video_source",
                &gst::Caps::builder("video/x-vp8").build(),
            )?;
            let queue = element("queue", "moqcast_video_queue")?;
            queue.set_property("max-size-time", PLAYOUT_MAX_QUEUE_US * 1_000);
            queue.set_property_from_str("leaky", "downstream");
            let decoder = element("vp8dec", "moqcast_vp8_decoder")?;
            let convert = element("videoconvert", "moqcast_video_convert")?;
            let sink = element("autovideosink", "moqcast_video_sink")?;
            sink.set_property("sync", false);
            Self::assemble(source, &[queue, decoder, convert, sink])
        }

        fn audio(config: AudioConfig) -> Result<Self> {
            let caps = gst::Caps::builder("audio/x-opus")
                .field("rate", config.sample_rate as i32)
                .field("channels", config.channels as i32)
                .field("channel-mapping-family", 0_i32)
                .build();
            let source = appsrc("moqcast_audio_source", &caps)?;
            let queue = element("queue", "moqcast_audio_queue")?;
            queue.set_property("max-size-time", PLAYOUT_MAX_QUEUE_US * 1_000);
            queue.set_property_from_str("leaky", "downstream");
            let parser = element("opusparse", "moqcast_opus_parser")?;
            let decoder = element("opusdec", "moqcast_opus_decoder")?;
            let convert = element("audioconvert", "moqcast_audio_convert")?;
            let resample = element("audioresample", "moqcast_audio_resample")?;
            let sink = element("autoaudiosink", "moqcast_audio_sink")?;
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
