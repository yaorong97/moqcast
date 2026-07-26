//! x86 Ubuntu V4L2 camera publisher for the current MoqCast Web MVP.
//!
//! GStreamer owns capture and VP8 encoding. `appsink` exposes one encoded
//! frame per sample, which is mapped to one MoqCast object by `moqcast-client`.

#[cfg(target_os = "linux")]
mod linux {
    use anyhow::{anyhow, Context, Result};
    use clap::Parser;
    use gstreamer as gst;
    use gstreamer::prelude::*;
    use gstreamer_app as gst_app;
    use moqcast_client::{
        media_object, NativeClient, NativeClientConfig, Publisher, SessionRequest, SignalingSocket,
    };
    use moqcast_core::{
        AudioCodecCapability, ClientCapabilities, ObjectPriority, PayloadKind, SessionRole,
        TrackName, VideoCodecCapability,
    };
    use serde_json::json;
    use std::time::{SystemTime, UNIX_EPOCH};
    use tokio::sync::mpsc;

    const VIDEO_TRACK: &str = "camera/main/video";
    const AUDIO_TRACK: &str = "microphone/main/audio";
    const AUDIO_SAMPLE_RATE: u32 = 48_000;
    const AUDIO_CHANNELS: u8 = 2;
    const AUDIO_FRAME_DURATION_US: u64 = 20_000;
    const AUDIO_PAYLOAD_CONFIG_LEN: usize = 8;
    const CAPTURE_QUEUE_CAPACITY: usize = 8;

    #[derive(Debug, Parser)]
    #[command(name = "moqcast-linux-publish")]
    struct Args {
        #[arg(long, default_value = "http://127.0.0.1:8080/")]
        signaling_url: reqwest::Url,

        #[arg(long, default_value = "demo")]
        tenant_id: String,

        #[arg(long, default_value = "live_123")]
        room_id: String,

        #[arg(long, default_value = "linux_camera")]
        user_id: String,

        #[arg(long, default_value = "/dev/video0")]
        device: String,

        #[arg(long, default_value_t = 1280)]
        width: u32,

        #[arg(long, default_value_t = 720)]
        height: u32,

        #[arg(long, default_value_t = 30)]
        fps: u32,

        #[arg(long, default_value_t = 1_000_000)]
        bitrate_bps: u32,

        #[arg(long, default_value_t = false)]
        no_audio: bool,

        /// Accept the local Relay's self-signed certificate. Never use in public deployment.
        #[arg(long, default_value_t = false)]
        insecure: bool,
    }

    #[tokio::main]
    pub async fn run() -> Result<()> {
        let args = Args::parse();
        if args.fps == 0 {
            return Err(anyhow!("fps must be greater than zero"));
        }

        let mut config = NativeClientConfig::new(args.signaling_url);
        config.allow_insecure_certificate = args.insecure;
        let client = NativeClient::new(config);
        let session = client
            .create_session(SessionRequest {
                role: SessionRole::Publisher,
                tenant_id: args.tenant_id,
                room_id: args.room_id,
                user_id: args.user_id,
                target_publisher_id: None,
                capabilities: capabilities(&args),
            })
            .await?;
        let publisher = client.connect_publisher(&session).await?;
        let mut signaling = client
            .connect_signaling(&session, SessionRole::Publisher)
            .await?;
        announce_tracks(&mut signaling, &session.namespace, &args, true).await?;
        let (sender, receiver) = mpsc::channel(CAPTURE_QUEUE_CAPACITY);
        let mut video_capture = Vp8Capture::start(&args, sender.clone())?;
        let mut audio_capture = if args.no_audio {
            None
        } else {
            Some(OpusCapture::start(sender)?)
        };
        println!(
            "publishing {} {}x{}@{}fps VP8{} to {}",
            args.device,
            args.width,
            args.height,
            args.fps,
            if args.no_audio { "" } else { " + Opus" },
            session.endpoint
        );
        println!(
            "publisher_id={}; viewers can subscribe to {}",
            session.namespace.publisher_id.0, VIDEO_TRACK
        );

        let result = send_capture(receiver, publisher, &mut signaling, args.fps).await;
        video_capture.shutdown();
        if let Some(capture) = audio_capture.as_mut() {
            capture.shutdown();
        }
        let unpublish_result =
            announce_tracks(&mut signaling, &session.namespace, &args, false).await;
        let close_result = signaling.close().await;
        unpublish_result?;
        close_result?;
        result
    }

    async fn send_capture(
        mut samples: mpsc::Receiver<CapturedFrame>,
        mut publisher: Publisher,
        signaling: &mut SignalingSocket,
        fps: u32,
    ) -> Result<()> {
        let mut group_id = 0_u64;
        let mut video_object_id = 0_u64;
        let mut video_sequence = 0_u64;
        let mut audio_object_id = 0_u64;
        let mut audio_sequence = 0_u64;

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
                    // adaptation handling follows when VP8 gains a control channel.
                }
                frame = samples.recv() => {
                    match frame.ok_or_else(|| anyhow!("GStreamer capture pipeline stopped"))? {
                        CapturedFrame::Video { payload, is_keyframe, duration_us } => {
                            if is_keyframe {
                                group_id = group_id.saturating_add(1);
                                video_object_id = 0;
                            }
                            let object = media_object(
                                VIDEO_TRACK,
                                group_id,
                                video_object_id,
                                video_sequence,
                                wall_clock_timestamp_us(),
                                duration_us.or(Some(1_000_000 / fps as u64)),
                                if is_keyframe {
                                    ObjectPriority::VideoKeyframe
                                } else {
                                    ObjectPriority::VideoDelta
                                },
                                PayloadKind::EncodedVideoChunk,
                                payload,
                            );
                            publisher.send(&object).await?;
                            video_object_id = video_object_id.saturating_add(1);
                            video_sequence = video_sequence.saturating_add(1);
                        }
                        CapturedFrame::Audio { packet, duration_us } => {
                            let object = media_object(
                                AUDIO_TRACK,
                                0,
                                audio_object_id,
                                audio_sequence,
                                wall_clock_timestamp_us(),
                                duration_us.or(Some(AUDIO_FRAME_DURATION_US)),
                                ObjectPriority::Audio,
                                PayloadKind::EncodedAudioBatch,
                                encode_audio_payload(&packet),
                            );
                            publisher.send(&object).await?;
                            audio_object_id = audio_object_id.saturating_add(1);
                            audio_sequence = audio_sequence.saturating_add(1);
                        }
                    }
                }
            }
        }
    }

    fn capabilities(args: &Args) -> ClientCapabilities {
        ClientCapabilities {
            transports: vec!["webtransport".to_string()],
            moq_draft: "draft-18".to_string(),
            object_formats: vec!["encoded-frame".to_string()],
            video_codecs: vec![VideoCodecCapability {
                codec: "vp8".to_string(),
                width: args.width,
                height: args.height,
                fps: args.fps,
                bitrate_bps: args.bitrate_bps,
            }],
            audio_codecs: vec![AudioCodecCapability {
                codec: "opus".to_string(),
                sample_rate: AUDIO_SAMPLE_RATE,
                channels: AUDIO_CHANNELS,
            }],
            tracks: if args.no_audio {
                vec![TrackName(VIDEO_TRACK.to_string())]
            } else {
                vec![
                    TrackName(VIDEO_TRACK.to_string()),
                    TrackName(AUDIO_TRACK.to_string()),
                ]
            },
        }
    }

    async fn announce_tracks(
        signaling: &mut SignalingSocket,
        namespace: &moqcast_core::Namespace,
        args: &Args,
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
                    "track": VIDEO_TRACK,
                    "kind": "video",
                    "codec": "vp8",
                    "width": args.width,
                    "height": args.height,
                    "fps": args.fps,
                    "bitrate_bps": args.bitrate_bps,
                }
            }))
            .await?;
        if !args.no_audio {
            signaling
                .send_json(&json!({
                    "type": event_type,
                    "track": {
                        "namespace": namespace,
                        "track": AUDIO_TRACK,
                        "kind": "audio",
                        "codec": "opus",
                        "width": null,
                        "height": null,
                        "fps": null,
                        "bitrate_bps": 64_000,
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

    struct Vp8Capture {
        pipeline: gst::Pipeline,
    }

    impl Vp8Capture {
        fn start(args: &Args, sender: mpsc::Sender<CapturedFrame>) -> Result<Self> {
            gst::init().context("initialize GStreamer")?;
            let pipeline = gst::Pipeline::new();
            let source = element("v4l2src", "moqcast_camera_source")?;
            source.set_property("device", &args.device);
            let caps = element("capsfilter", "moqcast_camera_caps")?;
            caps.set_property(
                "caps",
                gst::Caps::builder("video/x-raw")
                    .field("width", args.width as i32)
                    .field("height", args.height as i32)
                    .field("framerate", gst::Fraction::new(args.fps as i32, 1))
                    .build(),
            );
            let convert = element("videoconvert", "moqcast_camera_convert")?;
            let encoder = element("vp8enc", "moqcast_vp8_encoder")?;
            encoder.set_property("target-bitrate", args.bitrate_bps as i32);
            encoder.set_property("keyframe-max-dist", args.fps as i32);
            encoder.set_property("deadline", 1_i64);
            let parser = element("vp8parse", "moqcast_vp8_parser")?;
            let sink = element("appsink", "moqcast_vp8_sink")?
                .downcast::<gst_app::AppSink>()
                .map_err(|_| anyhow!("GStreamer appsink element has an unexpected type"))?;
            sink.set_property("sync", false);
            sink.set_property("max-buffers", CAPTURE_QUEUE_CAPACITY as u32);
            sink.set_property("drop", true);

            pipeline.add_many([
                &source,
                &caps,
                &convert,
                &encoder,
                &parser,
                sink.upcast_ref(),
            ])?;
            gst::Element::link_many([
                &source,
                &caps,
                &convert,
                &encoder,
                &parser,
                sink.upcast_ref(),
            ])?;

            sink.set_callbacks(
                gst_app::AppSinkCallbacks::builder()
                    .new_sample(move |sink| {
                        let sample = sink.pull_sample().map_err(|_| gst::FlowError::Eos)?;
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
                        // A stale captured frame is less harmful than stopping capture.
                        let _ = sender.try_send(frame);
                        Ok(gst::FlowSuccess::Ok)
                    })
                    .build(),
            );
            pipeline
                .set_state(gst::State::Playing)
                .context("start V4L2 VP8 capture pipeline")?;
            Ok(Self { pipeline })
        }

        fn shutdown(&mut self) {
            let _ = self.pipeline.set_state(gst::State::Null);
        }
    }

    impl Drop for Vp8Capture {
        fn drop(&mut self) {
            self.shutdown();
        }
    }

    struct OpusCapture {
        pipeline: gst::Pipeline,
    }

    impl OpusCapture {
        fn start(sender: mpsc::Sender<CapturedFrame>) -> Result<Self> {
            let pipeline = gst::Pipeline::new();
            let source = element("autoaudiosrc", "moqcast_audio_source")?;
            let convert = element("audioconvert", "moqcast_audio_convert")?;
            let resample = element("audioresample", "moqcast_audio_resample")?;
            let caps = element("capsfilter", "moqcast_audio_caps")?;
            caps.set_property(
                "caps",
                gst::Caps::builder("audio/x-raw")
                    .field("rate", AUDIO_SAMPLE_RATE as i32)
                    .field("channels", AUDIO_CHANNELS as i32)
                    .build(),
            );
            let encoder = element("opusenc", "moqcast_opus_encoder")?;
            encoder.set_property("bitrate", 64_000_i32);
            encoder.set_property_from_str("frame-size", "20");
            let sink = element("appsink", "moqcast_opus_sink")?
                .downcast::<gst_app::AppSink>()
                .map_err(|_| anyhow!("GStreamer appsink element has an unexpected type"))?;
            sink.set_property("sync", false);
            sink.set_property("max-buffers", CAPTURE_QUEUE_CAPACITY as u32);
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
                .context("start Opus audio capture pipeline")?;
            Ok(Self { pipeline })
        }

        fn shutdown(&mut self) {
            let _ = self.pipeline.set_state(gst::State::Null);
        }
    }

    impl Drop for OpusCapture {
        fn drop(&mut self) {
            self.shutdown();
        }
    }

    fn element(factory: &str, name: &str) -> Result<gst::Element> {
        gst::ElementFactory::make(factory)
            .name(name)
            .build()
            .with_context(|| format!("create GStreamer {factory} element"))
    }

    fn wall_clock_timestamp_us() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_micros() as u64
    }

    fn encode_audio_payload(packet: &[u8]) -> Vec<u8> {
        let mut payload = Vec::with_capacity(AUDIO_PAYLOAD_CONFIG_LEN + packet.len());
        payload.extend_from_slice(b"MCA1");
        payload.extend_from_slice(&(AUDIO_SAMPLE_RATE as u16).to_be_bytes());
        payload.push(AUDIO_CHANNELS);
        payload.push(0);
        payload.extend_from_slice(packet);
        payload
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn encodes_mca1_audio_payload() {
            assert_eq!(
                encode_audio_payload(&[1, 2]),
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
