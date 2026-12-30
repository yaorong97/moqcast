//! Stateful media packetization, sending, congestion feedback, and telemetry for a publisher session.

use anyhow::{anyhow, Result};
use moqcast_base::shutdown::CtrlCSignal;
use moqcast_cli::config::{
    enabled_audio, AudioEncodingConfig, AudioPublishConfig, PublishConfig,
    VideoDeltaTransportModeConfig,
};
use moqcast_cli::diagnostics::hex_prefix;
use moqcast_client::{
    encode_mca1_audio_payload, media_object, AudioPayloadConfig, NativePendingMedia,
    NativePublishOutcome, NativePublisherControlEvent, NativePublisherMetrics,
    NativePublisherSession,
};
use moqcast_core::{
    MediaCongestionDecision, MediaCongestionState, MediaRateControlMode, ObjectPriority,
    PayloadKind,
};
use std::future::Future;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use tracing::debug;

use crate::capture::CapturedFrame;
use crate::encoder::normalized_video_codec;
use crate::video_capture::VideoCapture;

pub(crate) struct PublishSender<'a> {
    config: &'a PublishConfig,
    audio: Option<&'a AudioPublishConfig>,
    default_video_duration_us: u64,
    queued_capture_bytes: Arc<AtomicUsize>,
    group_id: u64,
    video_object_id: u64,
    video_sequence: u64,
    audio_object_id: u64,
    audio_sequence: u64,
    started_at: Instant,
    metrics: NativePublisherMetrics,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct VideoObjectSlot {
    group_id: u64,
    object_id: u64,
    sequence: u64,
    duration_us: u64,
    priority: ObjectPriority,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PreparedAudioObject<'a> {
    track: &'a str,
    object_id: u64,
    sequence: u64,
    duration_us: u64,
    payload: Vec<u8>,
}

impl<'a> PublishSender<'a> {
    pub(crate) fn new(
        config: &'a PublishConfig,
        queued_capture_bytes: Arc<AtomicUsize>,
    ) -> Result<Self> {
        Ok(Self {
            config,
            audio: enabled_audio(config)?,
            default_video_duration_us: 1_000_000 / u64::from(config.video.encoding.fps),
            queued_capture_bytes,
            group_id: 0,
            video_object_id: 0,
            video_sequence: 0,
            audio_object_id: 0,
            audio_sequence: 0,
            started_at: Instant::now(),
            metrics: NativePublisherMetrics::default(),
        })
    }

    pub(crate) fn handle_control_event(
        &mut self,
        event: Option<NativePublisherControlEvent>,
        publisher_session: &NativePublisherSession,
        video_capture: &mut VideoCapture,
    ) -> Result<()> {
        let Some(event) = event else {
            return Err(anyhow!("signaling websocket closed"));
        };
        if matches!(event, NativePublisherControlEvent::AdaptationRequest(_)) {
            self.metrics.record_adaptation_request();
        }
        handle_publisher_control_event(
            event,
            publisher_session,
            video_capture,
            &self.config.video.track,
            self.config.video.encoding.bitrate_bps,
            self.config.rate_control.mode,
        );
        Ok(())
    }

    pub(crate) async fn handle_video_frame(
        &mut self,
        frame: Option<CapturedFrame>,
        queued_objects: usize,
        publisher_session: &mut NativePublisherSession,
        video_capture: &mut VideoCapture,
        ctrl_c: &CtrlCSignal,
    ) -> Result<bool> {
        self.update_pending_media(publisher_session, queued_objects);
        let frame = frame.ok_or_else(|| anyhow!("GStreamer video capture pipeline stopped"))?;
        let CapturedFrame::Video {
            payload,
            is_keyframe,
            duration_us,
            capture_timestamp_us,
            dependency_lost,
        } = frame
        else {
            return Ok(false);
        };

        let video_track = self.config.video.track.as_str();
        if dependency_lost && !is_keyframe {
            publisher_session.request_local_keyframe(video_track);
            video_capture.request_keyframe();
        }
        let slot = self.next_video_slot(payload.len(), is_keyframe, duration_us);
        let object = media_object(
            video_track,
            slot.group_id,
            slot.object_id,
            capture_timestamp_us,
            Some(slot.duration_us),
            slot.priority,
            PayloadKind::EncodedVideoChunk,
            payload,
        );
        debug!(
            sequence = slot.sequence,
            group = object.header.group_id,
            object = object.header.object_id,
            key = is_keyframe,
            bytes = object.payload.len(),
            duration_us = ?object.header.duration_us,
            prefix = %hex_prefix(&object.payload),
            "video object"
        );
        let write_started_at = Instant::now();
        let Some(outcome) =
            await_or_shutdown(ctrl_c, publisher_session.send_with_outcome(&object)).await?
        else {
            return Ok(true);
        };
        let write_elapsed_ms = write_started_at.elapsed().as_millis() as u64;
        self.observe_send_outcome(
            slot.sequence,
            outcome,
            object.header.timing.capture_timestamp_us,
            write_elapsed_ms,
            publisher_session,
            video_capture,
        );
        if outcome.requires_keyframe() {
            video_capture.request_keyframe();
        }
        Ok(false)
    }

    pub(crate) async fn handle_audio_frame(
        &mut self,
        frame: Option<CapturedFrame>,
        queued_objects: usize,
        publisher_session: &mut NativePublisherSession,
        video_capture: &mut VideoCapture,
        ctrl_c: &CtrlCSignal,
    ) -> Result<bool> {
        self.update_pending_media(publisher_session, queued_objects);
        let frame = frame.ok_or_else(|| anyhow!("GStreamer audio capture pipeline stopped"))?;
        let CapturedFrame::Audio {
            packet,
            duration_us,
            capture_timestamp_us,
        } = frame
        else {
            return Ok(false);
        };

        let prepared = self.prepare_audio(&packet, duration_us)?;
        let sequence = prepared.sequence;
        let object = media_object(
            prepared.track,
            0,
            prepared.object_id,
            capture_timestamp_us,
            Some(prepared.duration_us),
            ObjectPriority::Audio,
            PayloadKind::EncodedAudioBatch,
            prepared.payload,
        );
        debug!(
            sequence,
            object = object.header.object_id,
            packet_bytes = packet.len(),
            payload_bytes = object.payload.len(),
            duration_us = ?object.header.duration_us,
            packet_prefix = %hex_prefix(&packet),
            payload_prefix = %hex_prefix(&object.payload),
            "audio object"
        );
        let write_started_at = Instant::now();
        let Some(outcome) =
            await_or_shutdown(ctrl_c, publisher_session.send_with_outcome(&object)).await?
        else {
            return Ok(true);
        };
        let write_elapsed_ms = write_started_at.elapsed().as_millis() as u64;
        // Audio is the latency-sensitive lane. Let its send outcome update the
        // video encoder budget too, so a stalled video write is acted on promptly.
        self.observe_send_outcome(
            sequence,
            outcome,
            object.header.timing.capture_timestamp_us,
            write_elapsed_ms,
            publisher_session,
            video_capture,
        );
        Ok(false)
    }

    pub(crate) async fn report_telemetry(
        &mut self,
        publisher_session: &mut NativePublisherSession,
        ctrl_c: &CtrlCSignal,
    ) -> Result<bool> {
        let pending = publisher_session.pending_media();
        self.metrics.observe_pending(pending.objects);
        if let Some(rate) = publisher_session.media_rate_estimate() {
            debug!(
                "native rate_control mode={} state={} target={}bps capacity={} confidence={} source={} reasons={}",
                self.config.rate_control.mode.as_str(),
                rate.state.as_str(),
                rate.target_bitrate_bps,
                rate.capacity_bps
                    .map_or_else(|| "unavailable".to_string(), |value| value.to_string()),
                rate.confidence.as_str(),
                rate.source.as_str(),
                rate.reasons.join(","),
            );
        }
        let report = self.metrics.telemetry_report(
            self.config.video.track.clone(),
            match self.config.transport.video_delta_mode {
                VideoDeltaTransportModeConfig::StreamFirst => "stream_first",
                VideoDeltaTransportModeConfig::DatagramFirst => "datagram_first",
            }
            .to_string(),
            publisher_session
                .congestion_decision()
                .state
                .as_str()
                .to_string(),
            format!(
                "{} {}x{}@{} {}bps",
                normalized_video_codec(&self.config.video.encoding),
                self.config.video.encoding.width,
                self.config.video.encoding.height,
                self.config.video.encoding.fps,
                self.config.video.encoding.bitrate_bps,
            ),
            self.started_at,
            pending,
        );
        Ok(
            await_or_shutdown(ctrl_c, publisher_session.send_telemetry(&report))
                .await?
                .is_none(),
        )
    }

    fn update_pending_media(
        &self,
        publisher_session: &mut NativePublisherSession,
        queued_objects: usize,
    ) {
        publisher_session.set_pending_media(NativePendingMedia {
            objects: queued_objects,
            bytes: self.queued_capture_bytes.load(Ordering::Relaxed),
            oldest_age_ms: 0,
        });
    }

    fn release_queued_bytes(&self, byte_len: usize) {
        let _ = self.queued_capture_bytes.fetch_update(
            Ordering::Relaxed,
            Ordering::Relaxed,
            |current| Some(current.saturating_sub(byte_len)),
        );
    }

    fn next_video_slot(
        &mut self,
        payload_len: usize,
        is_keyframe: bool,
        duration_us: Option<u64>,
    ) -> VideoObjectSlot {
        self.release_queued_bytes(payload_len);
        if is_keyframe {
            self.group_id = self.group_id.saturating_add(1);
            self.video_object_id = 0;
        }
        let object_id = self.video_object_id;
        let sequence = self.video_sequence;
        self.video_object_id = self.video_object_id.saturating_add(1);
        self.video_sequence = self.video_sequence.saturating_add(1);

        VideoObjectSlot {
            group_id: self.group_id,
            object_id,
            sequence,
            duration_us: duration_us.unwrap_or(self.default_video_duration_us),
            priority: if is_keyframe {
                ObjectPriority::VideoKeyframe
            } else {
                ObjectPriority::VideoDelta
            },
        }
    }

    fn prepare_audio(
        &mut self,
        packet: &[u8],
        duration_us: Option<u64>,
    ) -> Result<PreparedAudioObject<'a>> {
        self.release_queued_bytes(packet.len());
        let audio = self
            .audio
            .ok_or_else(|| anyhow!("audio frame received while audio is disabled"))?;
        let encoding = audio.required_encoding()?;
        let payload = encode_mca1_audio_payload(packet, audio_payload_config(encoding))?;
        let object_id = self.audio_object_id;
        let sequence = self.audio_sequence;
        self.audio_object_id = self.audio_object_id.saturating_add(1);
        self.audio_sequence = self.audio_sequence.saturating_add(1);

        Ok(PreparedAudioObject {
            track: &audio.track,
            object_id,
            sequence,
            duration_us: duration_us.unwrap_or_else(|| audio_default_duration_us(encoding)),
            payload,
        })
    }

    fn observe_send_outcome(
        &mut self,
        sequence: u64,
        outcome: NativePublishOutcome,
        capture_timestamp_us: u64,
        write_elapsed_ms: u64,
        publisher_session: &mut NativePublisherSession,
        video_capture: &mut VideoCapture,
    ) {
        report_publish_outcome(sequence, outcome);
        self.metrics.record(
            outcome,
            object_age_ms(capture_timestamp_us),
            write_elapsed_ms,
        );
        let applied_bitrate_bps = video_capture.apply_rate_control(
            outcome_congestion_decision(outcome),
            publisher_session.media_rate_estimate(),
            self.config.rate_control.mode,
            self.config.video.encoding.bitrate_bps,
        );
        publisher_session.set_current_video_bitrate_bps(applied_bitrate_bps);
    }
}

async fn await_or_shutdown<T, E>(
    ctrl_c: &CtrlCSignal,
    future: impl Future<Output = std::result::Result<T, E>>,
) -> Result<Option<T>>
where
    E: Into<anyhow::Error>,
{
    tokio::select! {
        signal = ctrl_c.wait() => {
            signal?;
            Ok(None)
        }
        result = future => result.map(Some).map_err(Into::into),
    }
}

fn handle_publisher_control_event(
    event: NativePublisherControlEvent,
    publisher_session: &NativePublisherSession,
    video_capture: &mut VideoCapture,
    video_track: &str,
    nominal_bitrate_bps: u32,
    rate_control_mode: MediaRateControlMode,
) {
    match event {
        NativePublisherControlEvent::KeyframeRequest(request) => {
            debug!(
                "publisher control keyframe_request publisher_id={} track={} reason={} requested_by={}",
                request.publisher_id.as_deref().unwrap_or(""),
                request.track,
                request.reason.as_deref().unwrap_or(""),
                request.requested_by.as_deref().unwrap_or("")
            );
            if request.track == video_track {
                video_capture.request_keyframe();
            } else {
                debug!(
                    "ignoring keyframe request for non-video track {}; configured video track is {video_track}",
                    request.track,
                );
            }
        }
        NativePublisherControlEvent::AdaptationRequest(request) => {
            debug!(
                "publisher control adaptation_request publisher_id={} track={} target_state={} source={} reason={} samples={}/{} severe={} score={}/{}",
                request.publisher_id,
                request.track,
                request.target_state.as_str(),
                request.source.as_deref().unwrap_or(""),
                request.reason,
                request.bad_sample_count,
                request.sample_count,
                request.severe_sample_count,
                request.max_score.unwrap_or_default(),
                request.avg_score.unwrap_or_default()
            );
            if rate_control_mode == MediaRateControlMode::Enforced {
                apply_remote_congestion_suggestion(
                    request.target_state,
                    publisher_session,
                    video_capture,
                    nominal_bitrate_bps,
                );
            }
        }
    }
}

fn outcome_congestion_decision(outcome: NativePublishOutcome) -> MediaCongestionDecision {
    match outcome {
        NativePublishOutcome::Sent { congestion, .. }
        | NativePublishOutcome::DroppedVideoDelta { congestion, .. }
        | NativePublishOutcome::DroppedMedia { congestion, .. } => congestion,
    }
}

fn report_publish_outcome(sequence: u64, outcome: NativePublishOutcome) {
    match outcome {
        NativePublishOutcome::Sent {
            transport,
            wire_bytes,
            congestion,
        } => debug!(
            sequence,
            ?transport,
            wire_bytes,
            congestion = congestion.state.as_str(),
            "media object sent"
        ),
        NativePublishOutcome::DroppedMedia {
            age_ms,
            reason,
            congestion,
            ..
        }
        | NativePublishOutcome::DroppedVideoDelta {
            age_ms,
            reason,
            congestion,
        } => debug!(
            sequence,
            reason = reason.as_str(),
            age_ms,
            congestion = congestion.state.as_str(),
            "media object dropped by shared policy"
        ),
    }
}

fn apply_remote_congestion_suggestion(
    target_state: MediaCongestionState,
    publisher_session: &NativePublisherSession,
    video_capture: &mut VideoCapture,
    nominal_bitrate_bps: u32,
) {
    if target_state.rank() == 0 {
        return;
    }
    let policy = publisher_session.congestion_policy();
    let decision = publisher_session.congestion_decision_for_state(target_state);
    // A low-bitrate receiver report can describe an intentional downshift.
    // Do not renew a congestion hold if this suggestion is already met.
    if video_capture.congestion_suggestion_satisfied(decision, nominal_bitrate_bps) {
        return;
    }
    video_capture.set_remote_congestion_decision(decision, policy.timing.recovery_hold_ms);
    video_capture
        .apply_congestion_decision(publisher_session.congestion_decision(), nominal_bitrate_bps);
}

fn audio_default_duration_us(encoding: &AudioEncodingConfig) -> u64 {
    u64::from(encoding.frame_duration_ms) * 1_000
}

fn audio_payload_config(encoding: &AudioEncodingConfig) -> AudioPayloadConfig {
    AudioPayloadConfig {
        sample_rate: encoding.sample_rate,
        channels: encoding.channels,
    }
}

fn wall_clock_timestamp_us() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as u64
}

fn object_age_ms(capture_timestamp_us: u64) -> u64 {
    wall_clock_timestamp_us().saturating_sub(capture_timestamp_us) / 1_000
}

#[cfg(test)]
mod tests {
    use super::*;
    use moqcast_cli::config::load_publish_config;
    use std::path::Path;

    #[test]
    fn video_and_audio_packetization_tracks_groups_sequences_and_queued_bytes() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("config/publish.toml");
        let config = load_publish_config(&path).expect("load default publish config");
        let queued_bytes = Arc::new(AtomicUsize::new(18));
        let mut sender =
            PublishSender::new(&config, Arc::clone(&queued_bytes)).expect("create sender");

        let keyframe = sender.next_video_slot(4, true, None);
        assert_eq!(
            keyframe,
            VideoObjectSlot {
                group_id: 1,
                object_id: 0,
                sequence: 0,
                duration_us: 1_000_000 / u64::from(config.video.encoding.fps),
                priority: ObjectPriority::VideoKeyframe,
            }
        );
        assert_eq!(queued_bytes.load(Ordering::Relaxed), 14);

        let delta = sender.next_video_slot(2, false, Some(33_000));
        assert_eq!(
            delta,
            VideoObjectSlot {
                group_id: 1,
                object_id: 1,
                sequence: 1,
                duration_us: 33_000,
                priority: ObjectPriority::VideoDelta,
            }
        );
        assert_eq!(queued_bytes.load(Ordering::Relaxed), 12);

        let next_gop = sender.next_video_slot(3, true, None);
        assert_eq!(next_gop.group_id, 2);
        assert_eq!(next_gop.object_id, 0);
        assert_eq!(next_gop.sequence, 2);
        assert_eq!(queued_bytes.load(Ordering::Relaxed), 9);

        if config.audio.as_ref().is_some_and(|audio| audio.enabled) {
            let audio_obj = sender
                .prepare_audio(&[0xaa; 12], None)
                .expect("encode audio packet");
            assert_eq!(audio_obj.sequence, 0);
            assert_eq!(audio_obj.object_id, 0);
            assert!(audio_obj.payload.len() > 12);
            assert_eq!(queued_bytes.load(Ordering::Relaxed), 0);
        }
    }
}
