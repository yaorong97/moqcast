use moqcast_client::NativeSubscriberQoeReport;
use moqcast_core::MediaObjectHeader;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

#[derive(Default)]
pub(super) struct WatchMetrics {
    pub(crate) received_bytes: u64,
    pub(crate) received_objects: u64,
    pub(crate) video_frames: u64,
    pub(crate) audio_frames: u64,
    pub(crate) decode_errors: u64,
    pub(crate) video_decode_gap_count: u64,
    pub(crate) waiting_for_keyframe: bool,
    pub(crate) first_frame_at: Option<Instant>,
    pub(crate) last_capture_timestamp_us: Option<u64>,
    pub(super) last_report_at: Option<Instant>,
}

impl WatchMetrics {
    pub(super) fn record_receive(&mut self, header: &MediaObjectHeader, payload_len: usize) {
        self.received_objects = self.received_objects.saturating_add(1);
        self.received_bytes = self.received_bytes.saturating_add(payload_len as u64);
        self.last_capture_timestamp_us = Some(header.timing.capture_timestamp_us);
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn qoe_report(
        &self,
        track: String,
        started_at: Instant,
        audio_playout_queue_ms: Option<u64>,
        audio_playout_latency_ms: Option<u64>,
        av_sync_skew_ms: Option<i64>,
        av_sync_corrections: u64,
        video_gap_drops: u64,
        audio_jitter_drops: u64,
    ) -> NativeSubscriberQoeReport {
        let elapsed_seconds = started_at.elapsed().as_secs_f64().max(0.001);
        let latency_ms = self.last_capture_timestamp_us.map(capture_latency_ms);
        NativeSubscriberQoeReport {
            track,
            first_frame_ms: self
                .first_frame_at
                .map(|at| at.duration_since(started_at).as_millis() as u64),
            receive_kbps: (self.received_bytes as f64 * 8.0 / 1_000.0) / elapsed_seconds,
            decode_fps: self.video_frames as f64 / elapsed_seconds,
            paint_fps: self.video_frames as f64 / elapsed_seconds,
            latency_ms,
            receive_latency_ms: latency_ms,
            decode_latency_ms: None,
            paint_latency_ms: latency_ms,
            audio_playout_queue_ms,
            audio_playout_latency_ms,
            av_sync_skew_ms,
            av_sync_corrections: Some(av_sync_corrections),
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
