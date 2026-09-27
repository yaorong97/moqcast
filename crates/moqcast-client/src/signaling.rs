//! Signaling event models and WebSocket transport.

use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use moqcast_core::protocol::{
    AudioQoe, ClientSignalingEvent, ClientSignalingMessage, CongestionTelemetry, ProfileTelemetry,
    PublisherIdentity, PublisherTelemetryReport, QoeCounters, RelayPressure, RelayTelemetry,
    ReportContext, SendTelemetry, ServerSignalingEvent, ServerSignalingMessage,
    SubscriberQoeReport, TrackCatalogEntry as ProtocolTrackCatalogEntry, TrackEvent,
    TransportTelemetry, VideoKeyframeRequest, VideoQoe,
};
use moqcast_core::{Namespace, RoomId, UserId, PROTOCOL_SCHEMA_VERSION};
use serde::{Deserialize, Serialize};
use tokio_tungstenite::{
    tungstenite::protocol::Message as WebSocketMessage, MaybeTlsStream, WebSocketStream,
};

use crate::{NativeCongestionState, TrackCatalogEntry};
#[derive(Debug, Clone, Deserialize, PartialEq, Eq, Serialize)]
pub struct NativeKeyframeRequest {
    pub publisher_id: Option<String>,
    pub track: String,
    pub reason: Option<String>,
    pub requested_by: Option<String>,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq, Serialize)]
pub struct NativeAdaptationRequest {
    pub publisher_id: String,
    pub track: String,
    pub target_state: NativeCongestionState,
    pub source: Option<String>,
    pub reason: String,
    pub sample_count: usize,
    pub bad_sample_count: usize,
    pub severe_sample_count: usize,
    pub max_score: Option<u32>,
    pub avg_score: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NativePublisherControlEvent {
    KeyframeRequest(NativeKeyframeRequest),
    AdaptationRequest(NativeAdaptationRequest),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NativeSignalingEvent {
    RoomSnapshot {
        revision: u64,
        tracks: Vec<TrackCatalogEntry>,
    },
    TrackPublished {
        revision: u64,
        track: TrackCatalogEntry,
    },
    TrackUnpublished {
        revision: u64,
        track: TrackCatalogEntry,
    },
    SessionClosed {
        session_id: String,
        role: String,
    },
}

pub fn parse_native_signaling_event(text: &str) -> Result<Option<NativeSignalingEvent>> {
    let message = serde_json::from_str::<ServerSignalingMessage>(text)
        .context("parse signaling event envelope")?;
    if message.schema_version != PROTOCOL_SCHEMA_VERSION {
        anyhow::bail!(
            "unsupported signaling protocol version {}",
            message.schema_version
        );
    }
    match message.event {
        ServerSignalingEvent::RoomSnapshot(snapshot) => {
            Ok(Some(NativeSignalingEvent::RoomSnapshot {
                revision: snapshot.revision,
                tracks: snapshot.tracks.into_iter().map(native_track).collect(),
            }))
        }
        ServerSignalingEvent::TrackPublished(event) => {
            Ok(Some(NativeSignalingEvent::TrackPublished {
                revision: event.revision,
                track: native_track(event.track),
            }))
        }
        ServerSignalingEvent::TrackUnpublished(event) => {
            Ok(Some(NativeSignalingEvent::TrackUnpublished {
                revision: event.revision,
                track: native_track(event.track),
            }))
        }
        ServerSignalingEvent::SessionClosed(event) => {
            Ok(Some(NativeSignalingEvent::SessionClosed {
                session_id: event.session_id,
                role: match event.role {
                    moqcast_core::SessionRole::Publisher => "publisher",
                    moqcast_core::SessionRole::Subscriber => "subscriber",
                }
                .to_string(),
            }))
        }
        ServerSignalingEvent::VideoKeyframeRequest(_)
        | ServerSignalingEvent::PublisherAdaptationRequest(_) => Ok(None),
    }
}

/// Common wire fields for `subscriber.qoe.report`. Optional platform-specific
/// measurements remain optional so a native player never fabricates browser
/// metrics it cannot observe.
#[derive(Debug, Clone, Default, Serialize)]
pub struct NativeSubscriberQoeReport {
    pub track: String,
    pub first_frame_ms: Option<u64>,
    pub receive_kbps: f64,
    pub decode_fps: f64,
    pub paint_fps: f64,
    pub latency_ms: Option<u64>,
    pub receive_latency_ms: Option<u64>,
    pub decode_latency_ms: Option<u64>,
    pub paint_latency_ms: Option<u64>,
    pub audio_playout_queue_ms: Option<u64>,
    pub audio_playout_latency_ms: Option<u64>,
    pub av_sync_skew_ms: Option<i64>,
    pub av_sync_corrections: Option<u64>,
    pub audio_jitter_underflow_frames: Option<u64>,
    pub audio_jitter_dropped_frames: Option<u64>,
    pub video_decode_gap_count: Option<u64>,
    pub video_decode_max_gap_ms: Option<u64>,
    pub decode_errors: u64,
    pub waiting_for_keyframe: bool,
    pub relay_track_dropped_delta: Option<u64>,
    pub relay_track_slow_subscribers: Option<u64>,
    pub relay_subscriber_queued_objects: Option<u64>,
    pub relay_subscriber_queued_bytes: Option<u64>,
    pub relay_subscriber_slow_strikes: Option<u64>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct NativePublisherTelemetryReport {
    pub track: String,
    pub video_delta_transport_mode: String,
    pub congestion_state: String,
    pub video_profile: String,
    pub send_kbps: f64,
    pub pending_objects: usize,
    pub pending_bytes: usize,
    pub max_pending_objects: usize,
    pub last_write_ms: Option<f64>,
    pub write_p50_ms: f64,
    pub write_p95_ms: f64,
    pub max_write_ms: f64,
    pub last_object_age_ms: Option<f64>,
    pub max_object_age_ms: f64,
    pub dropped_objects: u64,
    pub dropped_video_delta_objects: u64,
    pub drop_reason_writer_missing: u64,
    pub drop_reason_pending_limit: u64,
    pub drop_reason_object_age: u64,
    pub drop_reason_writer_slow: u64,
    pub datagram_preferred_objects: u64,
    pub datagram_fallback_objects: u64,
    pub stream_sent_objects: u64,
    pub qoe_reports_sent: u64,
    pub qoe_reports_received: u64,
    pub qoe_adaptation_requests_received: u64,
}

pub fn parse_publisher_control_event(text: &str) -> Result<Option<NativePublisherControlEvent>> {
    let message = serde_json::from_str::<ServerSignalingMessage>(text)
        .context("parse signaling publisher control envelope")?;
    if message.schema_version != PROTOCOL_SCHEMA_VERSION {
        anyhow::bail!(
            "unsupported signaling protocol version {}",
            message.schema_version
        );
    }
    match message.event {
        ServerSignalingEvent::VideoKeyframeRequest(event) => Ok(Some(
            NativePublisherControlEvent::KeyframeRequest(NativeKeyframeRequest {
                publisher_id: event.publisher_id,
                track: event.track,
                reason: Some(event.reason),
                requested_by: event.requested_by,
            }),
        )),
        ServerSignalingEvent::PublisherAdaptationRequest(event) => Ok(Some(
            NativePublisherControlEvent::AdaptationRequest(NativeAdaptationRequest {
                publisher_id: event.publisher_id,
                track: event.track,
                target_state: event.target_state,
                source: Some(event.source),
                reason: event.reason,
                sample_count: usize::try_from(event.sample_count).unwrap_or(usize::MAX),
                bad_sample_count: usize::try_from(event.bad_sample_count).unwrap_or(usize::MAX),
                severe_sample_count: usize::try_from(event.severe_sample_count)
                    .unwrap_or(usize::MAX),
                max_score: Some(event.max_score),
                avg_score: Some(event.avg_score),
            }),
        )),
        ServerSignalingEvent::RoomSnapshot(_)
        | ServerSignalingEvent::TrackPublished(_)
        | ServerSignalingEvent::TrackUnpublished(_)
        | ServerSignalingEvent::SessionClosed(_) => Ok(None),
    }
}

fn protocol_track(track: &TrackCatalogEntry) -> ProtocolTrackCatalogEntry {
    ProtocolTrackCatalogEntry {
        namespace: moqcast_core::protocol::ProtocolNamespace {
            tenant_id: track.namespace.tenant_id.clone(),
            room_id: track.namespace.room_id.0.clone(),
            publisher_id: track.namespace.publisher_id.0.clone(),
        },
        track: track.track.clone(),
        kind: track.kind.clone(),
        codec: track.codec.clone(),
        width: track.width,
        height: track.height,
        fps: track.fps,
        bitrate_bps: track.bitrate_bps,
    }
}

fn native_track(track: ProtocolTrackCatalogEntry) -> TrackCatalogEntry {
    TrackCatalogEntry {
        namespace: Namespace {
            tenant_id: track.namespace.tenant_id,
            room_id: RoomId(track.namespace.room_id),
            publisher_id: UserId(track.namespace.publisher_id),
        },
        track: track.track,
        kind: track.kind,
        codec: track.codec,
        width: track.width,
        height: track.height,
        fps: track.fps,
        bitrate_bps: track.bitrate_bps,
    }
}

fn protocol_qoe_report(
    report: &NativeSubscriberQoeReport,
    session_id: &str,
    publisher_id: &str,
) -> SubscriberQoeReport {
    SubscriberQoeReport {
        context: ReportContext {
            session_id: Some(session_id.to_string()),
            publisher_id: Some(publisher_id.to_string()),
            track: report.track.clone(),
        },
        video: VideoQoe {
            first_frame_ms: report.first_frame_ms,
            receive_kbps: report.receive_kbps,
            decode_fps: report.decode_fps,
            paint_fps: report.paint_fps,
            latency_ms: report.latency_ms,
            receive_latency_ms: report.receive_latency_ms,
            receive_to_decode_ms: None,
            decode_latency_ms: report.decode_latency_ms,
            paint_latency_ms: report.paint_latency_ms,
            decode_to_paint_ms: None,
            video_decode_gap_count: report.video_decode_gap_count,
            video_decode_max_gap_ms: report.video_decode_max_gap_ms,
            decode_errors: report.decode_errors,
            waiting_for_keyframe: report.waiting_for_keyframe,
        },
        audio: AudioQoe {
            audio_playout_queue_ms: report.audio_playout_queue_ms,
            audio_playout_latency_ms: report.audio_playout_latency_ms,
            av_sync_skew_ms: report.av_sync_skew_ms,
            av_sync_corrections: report.av_sync_corrections,
            audio_jitter_underflow_frames: report.audio_jitter_underflow_frames,
            audio_jitter_dropped_frames: report.audio_jitter_dropped_frames,
        },
        relay: RelayPressure {
            relay_track_dropped_delta: report.relay_track_dropped_delta,
            relay_track_slow_subscribers: report.relay_track_slow_subscribers,
            relay_subscriber_queued_objects: report.relay_subscriber_queued_objects,
            relay_subscriber_queued_bytes: report.relay_subscriber_queued_bytes,
            relay_subscriber_slow_strikes: report.relay_subscriber_slow_strikes,
        },
    }
}

fn protocol_publisher_telemetry(
    report: &NativePublisherTelemetryReport,
    session_id: &str,
    publisher_id: &str,
) -> PublisherTelemetryReport {
    PublisherTelemetryReport {
        identity: PublisherIdentity {
            session_id: Some(session_id.to_string()),
            publisher_id: Some(publisher_id.to_string()),
            track: report.track.clone(),
            video_delta_transport_mode: report.video_delta_transport_mode.clone(),
        },
        congestion: CongestionTelemetry {
            congestion_state: report.congestion_state.clone(),
            congestion_state_since_ms: None,
            congestion_transition_count: None,
            congestion_candidate_state: None,
            congestion_candidate_age_ms: None,
            last_congestion_transition_from: None,
            last_congestion_transition_to: None,
            last_congestion_transition_dwell_ms: None,
        },
        profile: ProfileTelemetry {
            video_profile: report.video_profile.clone(),
            profile_age_ms: None,
            profile_transition_count: None,
            last_profile_transition_from: None,
            last_profile_transition_to: None,
            last_profile_transition_reason: None,
            last_profile_transition_dwell_ms: None,
            healthy_recovery_score: None,
            healthy_recovery_age_ms: None,
            profile_window_dropped_objects: None,
            profile_window_playback_gaps: None,
            profile_window_remote_adaptations: None,
        },
        send: SendTelemetry {
            send_kbps: report.send_kbps,
            pending_objects: usize_to_u64(report.pending_objects),
            pending_bytes: usize_to_u64(report.pending_bytes),
            max_pending_objects: usize_to_u64(report.max_pending_objects),
            last_write_ms: report.last_write_ms,
            write_p50_ms: report.write_p50_ms,
            write_p95_ms: report.write_p95_ms,
            max_write_ms: report.max_write_ms,
            last_object_age_ms: report.last_object_age_ms,
            max_object_age_ms: report.max_object_age_ms,
            dropped_objects: report.dropped_objects,
            dropped_video_delta_objects: report.dropped_video_delta_objects,
            decoder_queue_drops: 0,
            keyframe_requests_sent: 0,
            drop_reason_writer_missing: report.drop_reason_writer_missing,
            drop_reason_pending_limit: report.drop_reason_pending_limit,
            drop_reason_object_age: report.drop_reason_object_age,
            drop_reason_writer_slow: report.drop_reason_writer_slow,
            drop_reason_severe_congestion: 0,
            drop_reason_dependency: 0,
            drop_reason_encoder_queue: 0,
            drop_reason_decoder_queue: 0,
            datagram_preferred_objects: report.datagram_preferred_objects,
            datagram_fallback_objects: report.datagram_fallback_objects,
            datagram_fallback_ratio: None,
            stream_sent_objects: report.stream_sent_objects,
        },
        transport: TransportTelemetry::default(),
        relay: RelayTelemetry::default(),
        qoe: QoeCounters {
            qoe_reports_sent: report.qoe_reports_sent,
            qoe_reports_received: report.qoe_reports_received,
            qoe_adaptation_requests_received: report.qoe_adaptation_requests_received,
        },
    }
}

fn usize_to_u64(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

pub struct SignalingSocket {
    pub(crate) socket: WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>,
}

impl SignalingSocket {
    pub async fn send_json<T: Serialize>(&mut self, event: &T) -> Result<()> {
        let event = serde_json::to_string(event).context("serialize signaling event")?;
        self.socket
            .send(WebSocketMessage::Text(event))
            .await
            .context("send signaling event")
    }

    pub async fn announce_track(
        &mut self,
        track: &TrackCatalogEntry,
        published: bool,
    ) -> Result<()> {
        let event = TrackEvent {
            track: protocol_track(track),
        };
        let event = if published {
            ClientSignalingEvent::TrackPublished(event)
        } else {
            ClientSignalingEvent::TrackUnpublished(event)
        };
        self.send_json(&ClientSignalingMessage::new(event)).await
    }

    pub async fn announce_tracks(
        &mut self,
        tracks: &[TrackCatalogEntry],
        published: bool,
    ) -> Result<()> {
        for track in tracks {
            self.announce_track(track, published).await?;
        }
        Ok(())
    }

    pub(crate) async fn send_qoe_report(
        &mut self,
        report: &NativeSubscriberQoeReport,
        session_id: &str,
        publisher_id: &str,
    ) -> Result<()> {
        self.send_json(&ClientSignalingMessage::new(
            ClientSignalingEvent::SubscriberQoeReport(Box::new(protocol_qoe_report(
                report,
                session_id,
                publisher_id,
            ))),
        ))
        .await
    }

    pub(crate) async fn send_publisher_telemetry(
        &mut self,
        report: &NativePublisherTelemetryReport,
        session_id: &str,
        publisher_id: &str,
    ) -> Result<()> {
        self.send_json(&ClientSignalingMessage::new(
            ClientSignalingEvent::PublisherTelemetryReport(Box::new(protocol_publisher_telemetry(
                report,
                session_id,
                publisher_id,
            ))),
        ))
        .await
    }

    pub(crate) async fn request_keyframe(
        &mut self,
        publisher_id: &str,
        track: &str,
        reason: &str,
        requested_by: &str,
    ) -> Result<()> {
        self.send_json(&ClientSignalingMessage::new(
            ClientSignalingEvent::VideoKeyframeRequest(VideoKeyframeRequest {
                publisher_id: Some(publisher_id.to_string()),
                track: track.to_string(),
                reason: reason.to_string(),
                requested_by: Some(requested_by.to_string()),
            }),
        ))
        .await
    }

    pub async fn close(mut self) -> Result<()> {
        self.socket
            .close(None)
            .await
            .context("close signaling websocket")
    }

    /// Drains room events even when a platform shell does not act on them yet.
    pub async fn next_text(&mut self) -> Result<Option<String>> {
        loop {
            let Some(message) = self.socket.next().await else {
                return Ok(None);
            };
            match message.context("receive signaling event")? {
                WebSocketMessage::Text(text) => return Ok(Some(text.to_string())),
                WebSocketMessage::Ping(payload) => {
                    self.socket
                        .send(WebSocketMessage::Pong(payload))
                        .await
                        .context("reply signaling websocket ping")?;
                }
                WebSocketMessage::Close(_) => return Ok(None),
                _ => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn qoe_wire_event_has_required_signaling_identity() {
        let report = NativeSubscriberQoeReport {
            track: "camera/main/video".into(),
            receive_kbps: 12.5,
            decode_fps: 30.0,
            paint_fps: 30.0,
            ..Default::default()
        };
        let json = serde_json::to_value(ClientSignalingMessage::new(
            ClientSignalingEvent::SubscriberQoeReport(Box::new(protocol_qoe_report(
                &report,
                "session",
                "publisher",
            ))),
        ))
        .expect("serialize QoE report envelope");
        assert_eq!(json["type"], "subscriber.qoe.report");
        assert_eq!(json["schema_version"], PROTOCOL_SCHEMA_VERSION);
        assert_eq!(json["payload"]["session_id"], "session");
        assert_eq!(json["payload"]["publisher_id"], "publisher");
        assert_eq!(json["payload"]["track"], "camera/main/video");
    }

    #[test]
    fn parses_track_catalog_events_for_native_shells() {
        let event = parse_native_signaling_event(
            r#"{"schema_version":1,"type":"track.published","payload":{"revision":7,"track":{"namespace":{"tenant_id":"demo","room_id":"room","publisher_id":"camera"},"track":"camera/main/video","kind":"video","codec":"vp8","width":1280,"height":720,"fps":30,"bitrate_bps":1000000}}}"#,
        )
        .expect("parse event");
        let Some(NativeSignalingEvent::TrackPublished { revision, track }) = event else {
            panic!("expected published track event");
        };
        assert_eq!(revision, 7);
        assert_eq!(track.namespace.publisher_id.0, "camera");
        assert_eq!(track.track, "camera/main/video");
    }

    #[test]
    fn parses_publisher_adaptation_request_control_event() {
        let event = parse_publisher_control_event(
            r#"{"schema_version":1,"type":"publisher.adaptation.request","payload":{"publisher_id":"camera-01","track":"camera/main/video","target_state":"congested","source":"subscriber_qoe","reason":"subscriber_qoe_aggregate_congested","sample_count":3,"bad_sample_count":2,"severe_sample_count":0,"max_score":62,"avg_score":48}}"#,
        )
        .expect("parse control event")
        .expect("known control event");

        assert_eq!(
            event,
            NativePublisherControlEvent::AdaptationRequest(NativeAdaptationRequest {
                publisher_id: "camera-01".to_string(),
                track: "camera/main/video".to_string(),
                target_state: NativeCongestionState::Congested,
                source: Some("subscriber_qoe".to_string()),
                reason: "subscriber_qoe_aggregate_congested".to_string(),
                sample_count: 3,
                bad_sample_count: 2,
                severe_sample_count: 0,
                max_score: Some(62),
                avg_score: Some(48),
            })
        );
    }

    #[test]
    fn parses_keyframe_request_control_event() {
        let event = parse_publisher_control_event(
            r#"{"schema_version":1,"type":"video.keyframe.request","payload":{"publisher_id":"camera-01","track":"camera/main/video","reason":"decoder_error","requested_by":"viewer-01"}}"#,
        )
        .expect("parse control event")
        .expect("known control event");

        assert_eq!(
            event,
            NativePublisherControlEvent::KeyframeRequest(NativeKeyframeRequest {
                publisher_id: Some("camera-01".to_string()),
                track: "camera/main/video".to_string(),
                reason: Some("decoder_error".to_string()),
                requested_by: Some("viewer-01".to_string()),
            })
        );
    }

    #[test]
    fn ignores_non_control_signaling_events() {
        let event = parse_publisher_control_event(
            r#"{"schema_version":1,"type":"room.snapshot","payload":{"revision":0,"tracks":[]}}"#,
        )
        .expect("parse non-control event");

        assert_eq!(event, None);
    }
}
