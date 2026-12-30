//! GStreamer video capture and encoder control for the publisher.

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
    capture_timestamp_us, spawn_bus_logger, CapturedFrame, VIDEO_CAPTURE_QUEUE_CAPACITY,
};
use crate::encoder::build_video_encoder;
use moqcast_cli::config::VideoEncodingConfig;
use moqcast_cli::gst_elements::element;

pub(crate) struct VideoCapture {
    pipeline: gst::Pipeline,
    video_rate: gst::Element,
    output_caps: gst::Element,
    nominal_size: (u32, u32),
    applied_size: (u32, u32),
    last_resize: Option<Instant>,
    encoder: gst::Element,
    encoder_factory: String,
    capabilities: VideoEncoderCapabilities,
    applied_bitrate_bps: u32,
    nominal_fps: u32,
    applied_fps: u32,
    last_profile_change: Option<Instant>,
    healthy_since: Option<Instant>,
    enforced_recovery: bool,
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
    /// Attach a source with one raw video output to the shared encoder pipeline.
    pub(crate) fn start(
        source: gst::Element,
        encoding: &VideoEncodingConfig,
        sender: mpsc::Sender<CapturedFrame>,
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
                    let frame = CapturedFrame::Video {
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
        let mut capabilities = video_encoder_capabilities(&encoder_factory);
        capabilities.bitrate |= live_bitrate_property(&encoder, &encoder_factory).is_some();
        debug!(
            "video encoder capabilities factory={} bitrate={} fps={} profile={}",
            encoder_factory, capabilities.bitrate, capabilities.fps, capabilities.profile,
        );
        Ok(Self {
            pipeline,
            video_rate,
            output_caps,
            nominal_size,
            applied_size: nominal_size,
            last_resize: None,
            encoder,
            encoder_factory,
            capabilities,
            applied_bitrate_bps: encoding.bitrate_bps,
            nominal_fps: encoding.fps,
            applied_fps: encoding.fps,
            last_profile_change: None,
            healthy_since: None,
            enforced_recovery: false,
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

    pub(crate) fn congestion_suggestion_satisfied(
        &self,
        decision: MediaCongestionDecision,
        nominal_bitrate_bps: u32,
    ) -> bool {
        !congestion_suggestion_reduces_bitrate(
            decision,
            nominal_bitrate_bps,
            self.applied_bitrate_bps,
        )
    }

    pub(crate) fn apply_congestion_decision(
        &mut self,
        decision: MediaCongestionDecision,
        nominal_bitrate_bps: u32,
    ) -> u32 {
        let decision = self.effective_congestion_decision(decision);
        let target_bitrate_bps = self.apply_bitrate_limit(decision, None, nominal_bitrate_bps);
        self.apply_fps_limit(decision, self.nominal_fps, target_bitrate_bps);
        target_bitrate_bps
    }

    pub(crate) fn apply_rate_control(
        &mut self,
        decision: MediaCongestionDecision,
        rate: Option<&MediaRateEstimate>,
        mode: MediaRateControlMode,
        nominal_bitrate_bps: u32,
    ) -> u32 {
        if mode != MediaRateControlMode::Enforced {
            return self.applied_bitrate_bps;
        }
        let rate_limit_bps = rate.map(|estimate| estimate.target_bitrate_bps);
        let decision = self.effective_congestion_decision(decision);
        self.enforced_recovery = true;
        if decision.state.rank() == 0 && rate.is_some_and(|rate| rate.state.rank() == 0) {
            self.healthy_since.get_or_insert_with(Instant::now);
        } else {
            self.healthy_since = None;
        }
        let target_bitrate_bps =
            self.apply_bitrate_limit(decision, rate_limit_bps, nominal_bitrate_bps);
        self.apply_fps_limit(decision, self.nominal_fps, target_bitrate_bps);
        target_bitrate_bps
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

    fn apply_fps_limit(
        &mut self,
        decision: MediaCongestionDecision,
        nominal_fps: u32,
        target_bitrate_bps: u32,
    ) {
        if !self.capabilities.fps {
            return;
        }
        let congestion_fps = nominal_fps
            .saturating_mul(decision.video_fps_scale_per_mille as u32)
            .saturating_div(1_000)
            .max(1);
        // Keep the native shell on the same discrete FPS tiers as the Web
        // publisher. The bitrate controller may produce an arbitrary target,
        // so map it to the highest supported profile tier below that target.
        let profile_fps = profile_fps_for_bitrate(nominal_fps, target_bitrate_bps);
        let mut target_fps = congestion_fps.min(profile_fps).max(1);
        if target_fps > self.applied_fps && !self.profile_upgrade_allowed() {
            target_fps = self.applied_fps;
        }
        if target_fps == self.applied_fps {
            return;
        }
        self.video_rate.set_property("max-rate", target_fps as i32);
        if target_fps < self.applied_fps {
            self.last_profile_change = Some(Instant::now());
        }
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
        let mut target_bitrate_bps = rate_limit_bps
            .map(|limit| target_bitrate_bps.min(limit))
            .unwrap_or(target_bitrate_bps);
        target_bitrate_bps = profile_bitrate_for_target(
            nominal_bitrate_bps,
            target_bitrate_bps,
            decision.video_profile_downshift_steps,
        );
        if target_bitrate_bps > self.applied_bitrate_bps && !self.profile_upgrade_allowed() {
            target_bitrate_bps = self.applied_bitrate_bps;
        }
        self.apply_resolution_limit(target_bitrate_bps);
        if target_bitrate_bps == self.applied_bitrate_bps {
            return self.applied_bitrate_bps;
        }
        let updated = match self.encoder_factory.as_str() {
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
        };
        if updated {
            if target_bitrate_bps < self.applied_bitrate_bps {
                self.last_profile_change = Some(Instant::now());
            }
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

    fn apply_resolution_limit(&mut self, bitrate: u32) {
        if !self.capabilities.profile {
            return;
        }
        // Match the Web profile ladder: 300kbps is the 180p ceiling,
        // 350kbps is the 360p profile, and up to 1.2Mbps uses a 720p ceiling.
        let max_height = if bitrate <= 300_000 {
            180
        } else if bitrate <= 350_000 {
            360
        } else if bitrate <= 1_200_000 {
            720
        } else {
            self.nominal_size.1
        };
        let height = self.nominal_size.1.min(max_height).max(2) / 2 * 2;
        let width = ((u64::from(self.nominal_size.0) * u64::from(height)
            / u64::from(self.nominal_size.1)) as u32)
            .max(2)
            / 2
            * 2;
        let target = (width, height);
        if target == self.applied_size {
            return;
        }
        if height > self.applied_size.1 && !self.profile_upgrade_allowed() {
            return;
        }
        // Enforced mode also gates recovery on a healthy rate estimate.
        let hold = if height > self.applied_size.1 {
            if self.enforced_recovery {
                5
            } else {
                45
            }
        } else {
            1
        };
        if self
            .last_resize
            .is_some_and(|at| at.elapsed() < Duration::from_secs(hold))
        {
            return;
        }
        self.output_caps
            .set_property("caps", raw_video_size(target));
        self.applied_size = target;
        self.last_resize = Some(Instant::now());
        self.last_profile_change = Some(Instant::now());
        self.request_keyframe();
        debug!(width, height, bitrate, "adapted native encoder resolution");
    }

    fn profile_upgrade_allowed(&self) -> bool {
        let hold = Duration::from_secs(if self.enforced_recovery { 5 } else { 45 });
        self.last_profile_change
            .is_none_or(|at| at.elapsed() >= hold)
            && (!self.enforced_recovery
                || self.healthy_since.is_some_and(|at| at.elapsed() >= hold))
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

fn profile_fps_for_bitrate(nominal_fps: u32, bitrate_bps: u32) -> u32 {
    let profile_fps = if bitrate_bps <= 120_000 {
        // Emergency 180p profile: keep motion continuity at 15fps.
        15
    } else if bitrate_bps <= 180_000 {
        12
    } else if bitrate_bps <= 400_000 {
        15
    } else if bitrate_bps < 1_000_000 {
        24
    } else {
        nominal_fps
    };
    profile_fps.min(nominal_fps.max(1))
}

fn congestion_suggestion_reduces_bitrate(
    decision: MediaCongestionDecision,
    nominal_bitrate_bps: u32,
    applied_bitrate_bps: u32,
) -> bool {
    let budget = nominal_bitrate_bps
        .saturating_mul(u32::from(decision.video_bitrate_scale_per_mille))
        / 1_000;
    profile_bitrate_for_target(
        nominal_bitrate_bps,
        budget,
        decision.video_profile_downshift_steps,
    ) < applied_bitrate_bps
}

fn profile_bitrate_for_target(
    nominal_bitrate_bps: u32,
    target_bitrate_bps: u32,
    downshift_steps: u8,
) -> u32 {
    if target_bitrate_bps >= nominal_bitrate_bps {
        return nominal_bitrate_bps;
    }
    let snapped = [
        1_200_000, 1_000_000, 700_000, 400_000, 350_000, 300_000, 180_000, 100_000,
    ]
    .into_iter()
    .find(|profile| *profile <= target_bitrate_bps)
    .unwrap_or(100_000);
    // The shared policy expresses a direct profile downshift for the common
    // 720p/1Mbps CLI profile. Preserve custom high-resolution ceilings while
    // still applying the same rate estimate and emergency floor.
    if nominal_bitrate_bps <= 1_200_000 {
        let congestion_cap = [
            nominal_bitrate_bps,
            700_000,
            400_000,
            350_000,
            300_000,
            180_000,
            100_000,
        ][usize::from(downshift_steps.min(6))];
        snapped.min(congestion_cap)
    } else {
        snapped
    }
}

fn video_encoder_capabilities(factory: &str) -> VideoEncoderCapabilities {
    let is_x264 = factory == "x264enc";
    VideoEncoderCapabilities {
        bitrate: is_x264,
        // videorate limits the frame rate before the encoder.
        fps: true,
        // x264 supports resolution changes through videoscale and capsfilter.
        profile: is_x264,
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
    fn observation_modes_do_not_reconfigure_the_encoder_under_pressure() {
        gst::init().unwrap();
        // Core elements need no capture device or encoder plugins. If the
        // observation modes try to configure them, the property write fails.
        let pipeline = gst::Pipeline::new();
        let element = pipeline.clone().upcast::<gst::Element>();
        let mut capture = VideoCapture {
            pipeline,
            video_rate: element.clone(),
            output_caps: element.clone(),
            nominal_size: (1280, 720),
            applied_size: (1280, 720),
            last_resize: None,
            encoder: element,
            encoder_factory: "x264enc".into(),
            capabilities: VideoEncoderCapabilities {
                bitrate: true,
                fps: true,
                profile: true,
            },
            applied_bitrate_bps: 1_000_000,
            nominal_fps: 30,
            applied_fps: 30,
            last_profile_change: None,
            healthy_since: None,
            enforced_recovery: false,
            remote_decision: None,
            last_keyframe_request: None,
        };
        let decision = moqcast_core::MediaCongestionPolicy::default()
            .decision_for_state(moqcast_core::MediaCongestionState::Severe);
        capture.set_remote_congestion_decision(decision, 10_000);
        for mode in [MediaRateControlMode::Off, MediaRateControlMode::Shadow] {
            assert_eq!(
                capture.apply_rate_control(decision, None, mode, 1_000_000),
                1_000_000
            );
            assert_eq!(capture.applied_fps, 30);
            assert_eq!(capture.applied_size, (1280, 720));
        }
    }

    #[test]
    fn satisfied_remote_suggestions_do_not_renew_recovery_holds() {
        let decision = moqcast_core::MediaCongestionPolicy::default()
            .decision_for_state(moqcast_core::MediaCongestionState::Congested);
        assert!(congestion_suggestion_reduces_bitrate(
            decision, 1_000_000, 1_000_000
        ));
        assert!(!congestion_suggestion_reduces_bitrate(
            decision, 1_000_000, 100_000
        ));
        assert!(!congestion_suggestion_reduces_bitrate(
            decision, 1_000_000, 400_000
        ));
    }

    #[test]
    fn native_profile_fps_tiers_match_web_profiles() {
        assert_eq!(profile_fps_for_bitrate(30, 100_000), 15);
        assert_eq!(profile_fps_for_bitrate(30, 180_000), 12);
        assert_eq!(profile_fps_for_bitrate(30, 300_000), 15);
        assert_eq!(profile_fps_for_bitrate(30, 400_000), 15);
        assert_eq!(profile_fps_for_bitrate(30, 700_000), 24);
        assert_eq!(profile_fps_for_bitrate(30, 1_000_000), 30);
        assert_eq!(profile_fps_for_bitrate(15, 1_000_000), 15);
    }

    #[test]
    fn native_profile_bitrates_use_the_shared_discrete_ladder() {
        assert_eq!(profile_bitrate_for_target(1_000_000, 900_000, 1), 700_000);
        assert_eq!(profile_bitrate_for_target(1_000_000, 900_000, 2), 400_000);
        assert_eq!(profile_bitrate_for_target(1_000_000, 400_000, 3), 350_000);
        assert_eq!(profile_bitrate_for_target(1_000_000, 200_000, 0), 180_000);
        assert_eq!(profile_bitrate_for_target(1_000_000, 99_000, 0), 100_000);
        assert_eq!(
            profile_bitrate_for_target(3_000_000, 2_000_000, 1),
            1_200_000
        );
    }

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
        let first = receiver.try_recv().expect("first captured frame");
        if let CapturedFrame::Video {
            payload,
            capture_timestamp_us,
            ..
        } = first
        {
            bytes.fetch_sub(payload.len(), Ordering::Relaxed);
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_micros() as u64;
            assert!(
                now.saturating_sub(capture_timestamp_us) >= 200_000,
                "timestamp must include queue age"
            );
        } else {
            panic!("expected video");
        }
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            if let Ok(CapturedFrame::Video {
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
            capture.last_resize = None;
            if bitrate > 300_000 {
                capture.apply_resolution_limit(bitrate);
                assert_eq!(
                    capture.applied_size,
                    (320, 180),
                    "upgrade must respect its hold"
                );
                capture.last_profile_change = Some(Instant::now() - Duration::from_secs(46));
            }
            capture.apply_resolution_limit(bitrate);
            let deadline = Instant::now() + Duration::from_secs(3);
            loop {
                if let Ok(CapturedFrame::Video {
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
        while let Ok(CapturedFrame::Video { payload, .. }) = receiver.try_recv() {
            bytes.fetch_sub(payload.len(), Ordering::Relaxed);
        }
        assert_eq!(bytes.load(Ordering::Relaxed), 0);
    }
}
