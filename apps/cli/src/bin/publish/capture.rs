//! Frame data, queue bounds, bus logging, and timestamp conversion shared by publisher capture pipelines.

use anyhow::{anyhow, Result};
use gstreamer as gst;
use gstreamer::prelude::*;
use gstreamer_app as gst_app;
use std::thread;
use tracing::debug;

pub(crate) const VIDEO_CAPTURE_QUEUE_CAPACITY: usize = 4;
// Keep the capture backlog bounded near the audio freshness budget. A
// multi-second queue turns a brief video stall into seconds of late audio
// even though the transport itself is using the datagram fast path.
pub(crate) const AUDIO_CAPTURE_QUEUE_CAPACITY: usize = 16;

pub(crate) struct CapturedVideoFrame {
    pub payload: Vec<u8>,
    pub is_keyframe: bool,
    pub dependency_lost: bool,
    pub duration_us: Option<u64>,
    pub capture_timestamp_us: u64,
}

pub(crate) struct CapturedAudioFrame {
    pub packet: Vec<u8>,
    pub duration_us: Option<u64>,
    pub capture_timestamp_us: u64,
}

/// Map the sample's running-time PTS to wall time. The segment mapping handles
/// encoder PTS offsets (e.g. x264); subtracting elapsed time includes encoding.
pub(crate) fn capture_timestamp_us(sink: &gst_app::AppSink, sample: &gst::Sample) -> u64 {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as u64;
    let elapsed = sample
        .buffer()
        .and_then(|buffer| buffer.pts())
        .and_then(|pts| {
            sample
                .segment()?
                .downcast_ref::<gst::ClockTime>()?
                .to_running_time(pts)
        })
        .and_then(|pts| {
            sink.current_running_time()
                .map(|current| current.saturating_sub(pts))
        })
        .map(|age| age.useconds())
        .unwrap_or(0);
    now.saturating_sub(elapsed)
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
