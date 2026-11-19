use moqcast_cli::diagnostics::capture_latency_ms;
use moqcast_client::NativeSubscriberQoeReport;
use moqcast_core::MediaObjectHeader;
use std::io::{self, BufWriter, Write};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    mpsc, Arc,
};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Optional, bounded background JSONL writer. File IO never runs on the media loop.
pub(super) struct MetricsSink {
    sender: Option<mpsc::SyncSender<serde_json::Value>>,
    worker: Option<std::thread::JoinHandle<io::Result<()>>>,
    dropped: Arc<AtomicU64>,
    anchor: Instant,
    anchor_epoch_ms: u64,
    run_epoch_ms: Option<u64>,
}

impl MetricsSink {
    fn new(run_epoch_ms: Option<u64>) -> Self {
        Self {
            sender: None,
            worker: None,
            dropped: Arc::new(AtomicU64::new(0)),
            anchor: Instant::now(),
            anchor_epoch_ms: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64,
            run_epoch_ms,
        }
    }

    pub(super) fn from_env() -> io::Result<Self> {
        let mut sink = Self::new(None);
        let Some(path) = std::env::var_os("MOQCAST_WATCH_METRICS_PATH").filter(|p| !p.is_empty())
        else {
            return Ok(sink);
        };
        sink.run_epoch_ms = std::env::var("MOQCAST_TEST_RUN_EPOCH_MS")
            .ok()
            .map(|value| {
                value
                    .parse::<u64>()
                    .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))
            })
            .transpose()?;
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)?;
        sink.start_writer(file)?;
        Ok(sink)
    }

    fn start_writer(&mut self, file: std::fs::File) -> io::Result<()> {
        let (sender, receiver) = mpsc::sync_channel::<serde_json::Value>(4096);
        let dropped = Arc::clone(&self.dropped);
        self.worker = Some(
            std::thread::Builder::new()
                .name("watch-metrics".into())
                .spawn(move || {
                    let mut writer = BufWriter::with_capacity(64 * 1024, file);
                    let mut flushed = Instant::now();
                    loop {
                        match receiver.recv_timeout(Duration::from_millis(250)) {
                            Ok(record) => {
                                serde_json::to_writer(&mut writer, &record)?;
                                writer.write_all(b"\n")?;
                            }
                            Err(mpsc::RecvTimeoutError::Timeout) => {}
                            Err(mpsc::RecvTimeoutError::Disconnected) => break,
                        }
                        if flushed.elapsed() >= Duration::from_millis(250) {
                            writer.flush()?;
                            flushed = Instant::now();
                        }
                    }
                    serde_json::to_writer(
                        &mut writer,
                        &serde_json::json!({
                            "type": "metrics_status",
                            "dropped_records": dropped.load(Ordering::Relaxed),
                        }),
                    )?;
                    writer.write_all(b"\n")?;
                    writer.flush()
                })?,
        );
        self.sender = Some(sender);
        Ok(())
    }

    fn write(&mut self, mut record: serde_json::Value, started_at: Instant) {
        let Some(sender) = &self.sender else { return };
        let epoch_ms = self.anchor_epoch_ms + self.anchor.elapsed().as_millis() as u64;
        record["at_epoch_ms"] = epoch_ms.into();
        record["t_ms"] = self
            .run_epoch_ms
            .map_or_else(
                || started_at.elapsed().as_millis() as u64,
                |start| epoch_ms.saturating_sub(start),
            )
            .into();
        if sender.try_send(record).is_err() {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(super) fn record_object(
        &mut self,
        started_at: Instant,
        kind: &str,
        track: &str,
        header: &MediaObjectHeader,
        payload_len: usize,
    ) {
        if self.sender.is_none() {
            return;
        }
        self.write(
            serde_json::json!({
                "type": "object", "kind": kind, "track": track,
                "group_id": header.group_id, "object_id": header.object_id,
                "payload_bytes": payload_len,
                "keyframe": header.priority == moqcast_core::ObjectPriority::VideoKeyframe,
                "capture_timestamp_us": header.timing.capture_timestamp_us,
                "capture_latency_ms": capture_latency_ms(header.timing.capture_timestamp_us),
            }),
            started_at,
        );
    }

    pub(super) fn record_window(
        &mut self,
        started_at: Instant,
        report: &NativeSubscriberQoeReport,
    ) {
        if self.sender.is_none() {
            return;
        }
        if let Ok(mut record) = serde_json::to_value(report) {
            record["type"] = "qoe".into();
            self.write(record, started_at);
        }
    }
}

impl Drop for MetricsSink {
    fn drop(&mut self) {
        self.sender.take();
        if let Some(worker) = self.worker.take() {
            match worker.join() {
                Ok(Ok(())) => {}
                result => eprintln!("metrics sink failed: {result:?}"),
            }
        }
    }
}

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
    pub(crate) last_video_receive_latency_ms: Option<u64>,
    pub(super) report_baseline: Option<(Instant, u64, u64)>,
}

impl WatchMetrics {
    pub(super) fn record_receive(&mut self, header: &MediaObjectHeader, payload_len: usize) {
        self.received_objects = self.received_objects.saturating_add(1);
        self.received_bytes = self.received_bytes.saturating_add(payload_len as u64);
        if header.payload_kind == moqcast_core::PayloadKind::EncodedVideoChunk {
            self.last_video_receive_latency_ms =
                Some(capture_latency_ms(header.timing.capture_timestamp_us));
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn qoe_report(
        &mut self,
        track: String,
        started_at: Instant,
        audio_playout_queue_ms: Option<u64>,
        audio_playout_latency_ms: Option<u64>,
        av_sync_skew_ms: Option<i64>,
        av_sync_corrections: u64,
        video_gap_skips: u64,
        audio_jitter_drops: u64,
    ) -> NativeSubscriberQoeReport {
        let now = Instant::now();
        let (previous_at, previous_bytes, previous_frames) = self
            .report_baseline
            .replace((now, self.received_bytes, self.video_frames))
            .unwrap_or((started_at, 0, 0));
        let elapsed_seconds = now.duration_since(previous_at).as_secs_f64().max(0.001);
        let window_bytes = self.received_bytes.saturating_sub(previous_bytes);
        let window_frames = self.video_frames.saturating_sub(previous_frames);
        let latency_ms = self.last_video_receive_latency_ms;
        NativeSubscriberQoeReport {
            track,
            first_frame_ms: self
                .first_frame_at
                .map(|at| at.duration_since(started_at).as_millis() as u64),
            receive_kbps: (window_bytes as f64 * 8.0 / 1_000.0) / elapsed_seconds,
            decode_fps: window_frames as f64 / elapsed_seconds,
            paint_fps: window_frames as f64 / elapsed_seconds,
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
            video_decode_gap_count: Some(self.video_decode_gap_count),
            video_decode_max_gap_ms: None,
            video_gap_skips: Some(video_gap_skips),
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

#[cfg(test)]
mod metrics_sink_tests {
    use super::*;

    #[test]
    fn writer_flushes_on_drop_and_reconnect_keeps_run_clock() {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        let origin = now.as_millis() as u64 - 5_000;
        let path = std::env::temp_dir().join(format!(
            "moqcast-metrics-{}-{}.jsonl",
            std::process::id(),
            now.as_nanos()
        ));
        for _ in 0..2 {
            let file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&path)
                .unwrap();
            let mut sink = MetricsSink::new(Some(origin));
            sink.start_writer(file).unwrap();
            sink.write(serde_json::json!({ "type": "sample" }), Instant::now());
            // Drop must drain the worker even though its periodic flush has not fired.
        }
        let records: Vec<serde_json::Value> = std::fs::read_to_string(&path)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        std::fs::remove_file(path).unwrap();
        assert_eq!(records.len(), 4);
        assert!(records[0]["t_ms"].as_u64().unwrap() >= 5_000);
        assert!(records[2]["t_ms"].as_u64().unwrap() >= records[0]["t_ms"].as_u64().unwrap());
        for record in [&records[1], &records[3]] {
            assert_eq!(record["type"], "metrics_status");
            assert_eq!(record["dropped_records"], 0);
        }
    }

    #[test]
    fn full_metrics_queue_drops_observation_without_blocking_media() {
        let mut sink = MetricsSink::new(None);
        let (sender, _receiver) = mpsc::sync_channel(1);
        sink.sender = Some(sender);
        sink.write(serde_json::json!({}), Instant::now());
        sink.write(serde_json::json!({}), Instant::now());
        assert_eq!(sink.dropped.load(Ordering::Relaxed), 1);
    }
}
