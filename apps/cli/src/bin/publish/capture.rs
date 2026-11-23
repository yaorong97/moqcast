//! Frame data and timestamp conversion shared by publisher capture pipelines.

use gstreamer as gst;
use gstreamer::prelude::*;
use gstreamer_app as gst_app;

pub(crate) enum CapturedFrame {
    Video {
        payload: Vec<u8>,
        is_keyframe: bool,
        dependency_lost: bool,
        duration_us: Option<u64>,
        capture_timestamp_us: u64,
    },
    Audio {
        packet: Vec<u8>,
        duration_us: Option<u64>,
        capture_timestamp_us: u64,
    },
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
