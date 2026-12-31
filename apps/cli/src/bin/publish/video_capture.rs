//! GStreamer video capture pipeline and live encoder property application for the publisher.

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

use crate::capture::{
    capture_timestamp_us, spawn_bus_logger, CapturedVideoFrame, VIDEO_CAPTURE_QUEUE_CAPACITY,
};
use crate::encoder::build_video_encoder;
use crate::video_adaptation::{VideoAdaptation, VideoAdaptationChanges, VideoEncoderCapabilities};
use moqcast_cli::config::VideoEncodingConfig;
use moqcast_cli::gst_elements::element;

pub(crate) struct VideoCapture {
    pipeline: gst::Pipeline,
    video_rate: gst::Element,
    output_caps: gst::Element,
    encoder: gst::Element,
    encoder_factory: String,
    adaptation: VideoAdaptation,
    last_keyframe_request: Option<Instant>,
}

impl VideoCapture {
    /// Attach a source with one raw video output to the shared encoder pipeline.
    pub(crate) fn start(
        source: gst::Element,
        encoding: &VideoEncodingConfig,
        sender: mpsc::Sender<CapturedVideoFrame>,
        queued_capture_bytes: Arc<AtomicUsize>,
    ) -> Result<Self> {
        let pipeline = gst::Pipeline::new();
        let convert = element("videoconvert", "moqcast_video_convert")?;
        let video_rate = element("videorate", "moqcast_video_rate")?;
        video_rate.set_property("max-rate", encoding.fps as i32);
        let scale = element("videoscale", "moqcast_video_scale")?;
        let output_caps = element("capsfilter", "moqcast_video_output_caps")?;
        let nominal_size = (encoding.width, encoding.height);
        output_caps.set_property("caps", raw_video_size(nominal_size));
        let encoder = build_video_encoder(encoding)?;
        let parser = element("h264parse", "moqcast_video_parser")?;
        parser.set_property("config-interval", -1_i32);
        let sink = element("appsink", "moqcast_video_sink")?
            .downcast::<gst_app::AppSink>()
            .map_err(|_| anyhow!("GStreamer appsink element has an unexpected type"))?;
        sink.set_property("sync", false);
        sink.set_property("max-buffers", VIDEO_CAPTURE_QUEUE_CAPACITY as u32);
        sink.set_property("drop", false);
        // Normalize encoder output to Annex-B access units for all viewers.
        sink.set_caps(Some(
            &gst::Caps::builder("video/x-h264")
                .field("stream-format", "byte-stream")
                .field("alignment", "au")
                .build(),
        ));

        let chain = [
            &source,
            &convert,
            &video_rate,
            &scale,
            &output_caps,
            &encoder,
            &parser,
            sink.upcast_ref(),
        ];
        pipeline.add_many(chain.iter().copied())?;
        gst::Element::link_many(chain).context("link video source and encoder pipeline")?;
        let _bus_logger = spawn_bus_logger(&pipeline, "video")?;
        let saw_first_sample = Arc::new(AtomicBool::new(false));
        let saw_first_sample_for_callback = Arc::clone(&saw_first_sample);

        let dependency_lost = AtomicBool::new(false);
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
                    let frame = CapturedVideoFrame {
                        capture_timestamp_us: capture_timestamp_us(sink, &sample),
                        dependency_lost: dependency_lost.swap(false, Ordering::Relaxed),
                        payload: map.as_slice().to_vec(),
                        is_keyframe: !buffer.flags().contains(gst::BufferFlags::DELTA_UNIT),
                        duration_us: buffer
                            .duration()
                            .map(|duration| duration.useconds())
                            .filter(|duration| *duration > 0),
                    };
                    // Reserve before publishing: the receiver may run immediately.
                    queued_capture_bytes.fetch_add(frame_bytes, Ordering::Relaxed);
                    if sender.try_send(frame).is_err() {
                        queued_capture_bytes.fetch_sub(frame_bytes, Ordering::Relaxed);
                        dependency_lost.store(true, Ordering::Relaxed);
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
        let capabilities = VideoEncoderCapabilities::for_factory(
            &encoder_factory,
            live_bitrate_property(&encoder, &encoder_factory).is_some(),
        );
        debug!(
            "video encoder capabilities factory={} bitrate={} fps={} profile={}",
            encoder_factory, capabilities.bitrate, capabilities.fps, capabilities.profile,
        );
        Ok(Self {
            pipeline,
            video_rate,
            output_caps,
            encoder,
            encoder_factory,
            adaptation: VideoAdaptation::new(
                nominal_size,
                encoding.fps,
                encoding.bitrate_bps,
                capabilities,
            ),
            last_keyframe_request: None,
        })
    }

    pub(crate) fn set_remote_congestion_decision(
        &mut self,
        decision: MediaCongestionDecision,
        recovery_hold_ms: u64,
    ) {
        self.adaptation
            .set_remote_congestion_decision(decision, recovery_hold_ms, Instant::now());
    }

    pub(crate) fn congestion_suggestion_satisfied(
        &self,
        decision: MediaCongestionDecision,
        nominal_bitrate_bps: u32,
    ) -> bool {
        self.adaptation
            .congestion_suggestion_satisfied(decision, nominal_bitrate_bps)
    }

    pub(crate) fn apply_congestion_decision(
        &mut self,
        decision: MediaCongestionDecision,
        nominal_bitrate_bps: u32,
    ) -> u32 {
        let (target_bitrate_bps, changes) = self.adaptation.apply_congestion_decision(
            decision,
            nominal_bitrate_bps,
            Instant::now(),
        );
        self.apply_changes(changes, None);
        target_bitrate_bps
    }

    pub(crate) fn apply_rate_control(
        &mut self,
        decision: MediaCongestionDecision,
        rate: Option<&MediaRateEstimate>,
        mode: MediaRateControlMode,
        nominal_bitrate_bps: u32,
    ) -> u32 {
        let rate_limit_bps = rate.map(|estimate| estimate.target_bitrate_bps);
        let (target_bitrate_bps, changes) = self.adaptation.apply_rate_control(
            decision,
            rate,
            mode,
            nominal_bitrate_bps,
            Instant::now(),
        );
        self.apply_changes(changes, rate_limit_bps);
        target_bitrate_bps
    }

    fn apply_changes(&mut self, changes: VideoAdaptationChanges, rate_limit_bps: Option<u32>) {
        if let Some((width, height)) = changes.new_size {
            self.output_caps
                .set_property("caps", raw_video_size((width, height)));
            debug!(
                width,
                height,
                bitrate = self.adaptation.applied_bitrate_bps(),
                "adapted native encoder resolution"
            );
        }
        if changes.request_keyframe {
            self.request_keyframe();
        }
        if let Some(target_bitrate_bps) = changes.new_bitrate_bps {
            if self.set_encoder_bitrate(target_bitrate_bps) {
                if let Some(decision) = changes.effective_decision {
                    debug!(
                        "native congestion state={} bitrate={}bps scale={}permille rate_limit_bps={}",
                        decision.state.as_str(),
                        target_bitrate_bps,
                        decision.video_bitrate_scale_per_mille,
                        rate_limit_bps
                            .map_or_else(|| "none".to_string(), |value| value.to_string()),
                    );
                }
            }
        }
        if let Some(target_fps) = changes.new_fps {
            self.video_rate.set_property("max-rate", target_fps as i32);
            if let Some(decision) = changes.effective_decision {
                debug!(
                    "native congestion state={} fps={} scale={}permille",
                    decision.state.as_str(),
                    target_fps,
                    decision.video_fps_scale_per_mille,
                );
            }
        }
    }

    fn set_encoder_bitrate(&self, target_bitrate_bps: u32) -> bool {
        match self.encoder_factory.as_str() {
            "x264enc" => {
                self.encoder
                    .set_property("bitrate", target_bitrate_bps / 1_000);
                true
            }
            _ => live_bitrate_property(&self.encoder, &self.encoder_factory).is_some_and(
                |(spec, divisor)| {
                    let value = (target_bitrate_bps / divisor).max(1);
                    let property = spec.name();
                    if let Some(spec) = spec.downcast_ref::<gst::glib::ParamSpecUInt>() {
                        self.encoder
                            .set_property(property, value.clamp(spec.minimum(), spec.maximum()));
                        true
                    } else if let Some(spec) = spec.downcast_ref::<gst::glib::ParamSpecInt>() {
                        self.encoder.set_property(
                            property,
                            (value.min(i32::MAX as u32) as i32)
                                .clamp(spec.minimum(), spec.maximum()),
                        );
                        true
                    } else {
                        false
                    }
                },
            ),
        }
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

impl Drop for VideoCapture {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn raw_video_size((width, height): (u32, u32)) -> gst::Caps {
    gst::Caps::builder("video/x-raw")
        .field("width", width as i32)
        .field("height", height as i32)
        .build()
}

/// Only known units and properties explicitly mutable in PLAYING are eligible.
/// Unknown hardware still gets the independent pre-encoder FPS limiter.
fn live_bitrate_property(
    encoder: &gst::Element,
    factory: &str,
) -> Option<(gst::glib::ParamSpec, u32)> {
    let (property, divisor) = match factory {
        "mpph264enc" => ("bps", 1),
        "vtenc_h264" | "vtenc_h264_hw" => ("bitrate", 1_000),
        _ => return None,
    };
    let spec = encoder.find_property(property)?;
    (spec.flags().contains(gst::PARAM_FLAG_MUTABLE_PLAYING)
        && (spec.is::<gst::glib::ParamSpecInt>() || spec.is::<gst::glib::ParamSpecUInt>()))
    .then_some((spec, divisor))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[ignore = "requires GStreamer videotestsrc, x264enc, h264parse, videoscale"]
    fn live_capture_reports_queue_gaps_and_renegotiates_resolution() {
        gst::init().unwrap();
        let path =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("config/publish_macos.toml");
        let mut config = moqcast_cli::config::load_publish_config(&path).unwrap();
        config.video.source.factory = "videotestsrc".into();
        config
            .video
            .source
            .properties
            .insert("is-live".into(), true.into());
        config.video.encoding.encoder_factory = Some("x264enc".into());
        config.video.encoding.width = 640;
        config.video.encoding.height = 360;
        let (sender, mut receiver) = mpsc::channel(1);
        let bytes = Arc::new(AtomicUsize::new(0));
        let camera = crate::camera::build(&config.video).unwrap();
        let mut capture = VideoCapture::start(
            camera.upcast(),
            &config.video.encoding,
            sender,
            bytes.clone(),
        )
        .unwrap();
        std::thread::sleep(Duration::from_millis(400));
        let CapturedVideoFrame {
            payload,
            capture_timestamp_us,
            ..
        } = receiver.try_recv().expect("first captured frame");
        bytes.fetch_sub(payload.len(), Ordering::Relaxed);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_micros() as u64;
        assert!(
            now.saturating_sub(capture_timestamp_us) >= 200_000,
            "timestamp must include queue age"
        );
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            if let Ok(CapturedVideoFrame {
                payload,
                dependency_lost,
                ..
            }) = receiver.try_recv()
            {
                bytes.fetch_sub(payload.len(), Ordering::Relaxed);
                assert!(
                    dependency_lost,
                    "full encoded queue must invalidate the dependency chain"
                );
                break;
            }
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(5));
        }
        for (bitrate, expected) in [(300_000, (320, 180)), (800_000, (640, 360))] {
            capture.adaptation.clear_resize_cooldown_for_test();
            if bitrate > 300_000 {
                let changes = capture
                    .adaptation
                    .plan_resolution_limit(bitrate, Instant::now());
                capture.apply_changes(changes, None);
                assert_eq!(
                    capture.adaptation.applied_size(),
                    (320, 180),
                    "upgrade must respect its hold"
                );
                capture
                    .adaptation
                    .expire_profile_hold_for_test(Instant::now());
            }
            let changes = capture
                .adaptation
                .plan_resolution_limit(bitrate, Instant::now());
            capture.apply_changes(changes, None);
            let deadline = Instant::now() + Duration::from_secs(3);
            loop {
                if let Ok(CapturedVideoFrame {
                    payload,
                    is_keyframe,
                    ..
                }) = receiver.try_recv()
                {
                    bytes.fetch_sub(payload.len(), Ordering::Relaxed);
                    let caps = capture
                        .encoder
                        .static_pad("sink")
                        .unwrap()
                        .current_caps()
                        .unwrap();
                    let caps = caps.structure(0).unwrap();
                    let size = (
                        caps.get::<i32>("width").unwrap(),
                        caps.get::<i32>("height").unwrap(),
                    );
                    if is_keyframe && size == expected {
                        break;
                    }
                }
                assert!(
                    Instant::now() < deadline,
                    "resolution/keyframe renegotiation stalled"
                );
                std::thread::sleep(Duration::from_millis(5));
            }
        }
        capture.shutdown();
        while let Ok(CapturedVideoFrame { payload, .. }) = receiver.try_recv() {
            bytes.fetch_sub(payload.len(), Ordering::Relaxed);
        }
        assert_eq!(bytes.load(Ordering::Relaxed), 0);
    }
}
