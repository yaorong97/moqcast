use anyhow::{anyhow, Context, Result};
use gstreamer as gst;
use gstreamer::prelude::*;
use gstreamer_app as gst_app;
use moqcast_core::{MediaCongestionDecision, MediaRateControlMode, MediaRateEstimate};
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc,
};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tracing::debug;

use crate::app::{
    build_audio_encoder, build_video_encoder, build_video_parser, link_decodebin_to,
    normalized_video_codec, spawn_bus_logger, video_source_caps, AUDIO_CAPTURE_QUEUE_CAPACITY,
    VIDEO_CAPTURE_QUEUE_CAPACITY,
};
use moqcast_cli::config::{enabled_audio, PublishConfig};
use moqcast_cli::gst_elements::{build_node_element, element};

pub(crate) enum CapturedFrame {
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

pub(crate) struct VideoCapture {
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
    last_keyframe_request: Option<Instant>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct VideoEncoderCapabilities {
    bitrate: bool,
    fps: bool,
    profile: bool,
}

impl VideoCapture {
    pub(crate) fn start(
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
        if normalized_video_codec(&config.video.encoding) == "h264" {
            // VideoToolbox emits AVC. Require h264parse to convert to the
            // Annex-B access units consumed by both native and Web viewers.
            sink.set_caps(Some(
                &gst::Caps::builder("video/x-h264")
                    .field("stream-format", "byte-stream")
                    .field("alignment", "au")
                    .build(),
            ));
        }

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
            gst::Element::link_many([&convert, &video_rate, &encoder, parser, sink.upcast_ref()])?;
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
                        debug!("video appsink produced first sample");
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
        debug!(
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
            last_keyframe_request: None,
        })
    }

    pub(crate) fn set_remote_congestion_decision(
        &mut self,
        decision: MediaCongestionDecision,
        recovery_hold_ms: u64,
    ) {
        self.remote_decision = Some((
            decision,
            Instant::now() + Duration::from_millis(recovery_hold_ms),
        ));
    }

    pub(crate) fn apply_congestion_decision(
        &mut self,
        decision: MediaCongestionDecision,
        nominal_bitrate_bps: u32,
    ) -> u32 {
        let decision = self.effective_congestion_decision(decision);
        self.apply_fps_limit(decision, self.nominal_fps);
        self.apply_bitrate_limit(decision, None, nominal_bitrate_bps)
    }

    pub(crate) fn apply_rate_control(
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
        debug!(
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
            debug!(
                "native congestion state={} bitrate={}bps scale={}permille rate_limit_bps={}",
                decision.state.as_str(),
                target_bitrate_bps,
                decision.video_bitrate_scale_per_mille,
                rate_limit_bps.map_or_else(|| "none".to_string(), |value| value.to_string()),
            );
        }
        self.applied_bitrate_bps
    }

    pub(crate) fn request_keyframe(&mut self) {
        if self
            .last_keyframe_request
            .is_some_and(|at| at.elapsed() < Duration::from_secs(1))
        {
            return;
        }
        self.last_keyframe_request = Some(Instant::now());
        let structure = gst::Structure::builder("GstForceKeyUnit")
            .field("all-headers", true)
            .field("count", 0_u32)
            .build();
        let event = gst::event::CustomUpstream::new(structure);
        if self.encoder.send_event(event) {
            debug!(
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

    pub(crate) fn shutdown(&mut self) {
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

pub(crate) struct AudioCapture {
    pipeline: gst::Pipeline,
}

impl AudioCapture {
    pub(crate) fn start(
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

    pub(crate) fn shutdown(&mut self) {
        let _ = self.pipeline.set_state(gst::State::Null);
    }
}

impl Drop for AudioCapture {
    fn drop(&mut self) {
        self.shutdown();
    }
}
