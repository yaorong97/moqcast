//! Signaling event models and WebSocket transport.

use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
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
    RoomSnapshot(Vec<TrackCatalogEntry>),
    TrackPublished(TrackCatalogEntry),
    TrackUnpublished(TrackCatalogEntry),
    SessionClosed { session_id: String, role: String },
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type")]
enum SignalingEventWire {
    #[serde(rename = "room.snapshot")]
    RoomSnapshot { tracks: Vec<TrackCatalogEntry> },
    #[serde(rename = "track.published")]
    TrackPublished { track: TrackCatalogEntry },
    #[serde(rename = "track.unpublished")]
    TrackUnpublished { track: TrackCatalogEntry },
    #[serde(rename = "session.closed")]
    SessionClosed { session_id: String, role: String },
    #[serde(other)]
    Other,
}

pub fn parse_native_signaling_event(text: &str) -> Result<Option<NativeSignalingEvent>> {
    match serde_json::from_str::<SignalingEventWire>(text).context("parse signaling event")? {
        SignalingEventWire::RoomSnapshot { tracks } => {
            Ok(Some(NativeSignalingEvent::RoomSnapshot(tracks)))
        }
        SignalingEventWire::TrackPublished { track } => {
            Ok(Some(NativeSignalingEvent::TrackPublished(track)))
        }
        SignalingEventWire::TrackUnpublished { track } => {
            Ok(Some(NativeSignalingEvent::TrackUnpublished(track)))
        }
        SignalingEventWire::SessionClosed { session_id, role } => {
            Ok(Some(NativeSignalingEvent::SessionClosed {
                session_id,
                role,
            }))
        }
        SignalingEventWire::Other => Ok(None),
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

#[derive(Serialize)]
pub(crate) struct SubscriberQoeReportEvent<'a> {
    #[serde(rename = "type")]
    pub(crate) event_type: &'static str,
    pub(crate) session_id: &'a str,
    pub(crate) publisher_id: &'a str,
    #[serde(flatten)]
    pub(crate) report: &'a NativeSubscriberQoeReport,
}

#[derive(Serialize)]
pub(crate) struct PublisherTelemetryReportEvent<'a> {
    #[serde(rename = "type")]
    pub(crate) event_type: &'static str,
    pub(crate) session_id: &'a str,
    pub(crate) publisher_id: &'a str,
    #[serde(flatten)]
    pub(crate) report: &'a NativePublisherTelemetryReport,
}

#[derive(Serialize)]
pub(crate) struct KeyframeRequestEvent<'a> {
    #[serde(rename = "type")]
    pub(crate) event_type: &'static str,
    pub(crate) publisher_id: &'a str,
    pub(crate) track: &'a str,
    pub(crate) reason: &'a str,
    pub(crate) requested_by: &'a str,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type")]
enum PublisherControlEventWire {
    #[serde(rename = "video.keyframe.request")]
    KeyframeRequest(NativeKeyframeRequest),
    #[serde(rename = "publisher.adaptation.request")]
    AdaptationRequest(NativeAdaptationRequest),
    #[serde(other)]
    Other,
}

pub fn parse_publisher_control_event(text: &str) -> Result<Option<NativePublisherControlEvent>> {
    match serde_json::from_str::<PublisherControlEventWire>(text)
        .context("parse signaling publisher control event")?
    {
        PublisherControlEventWire::KeyframeRequest(event) => {
            Ok(Some(NativePublisherControlEvent::KeyframeRequest(event)))
        }
        PublisherControlEventWire::AdaptationRequest(event) => {
            Ok(Some(NativePublisherControlEvent::AdaptationRequest(event)))
        }
        PublisherControlEventWire::Other => Ok(None),
    }
}

#[derive(Serialize)]
struct TrackAnnouncementEvent<'a> {
    #[serde(rename = "type")]
    event_type: &'static str,
    track: &'a TrackCatalogEntry,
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
        self.send_json(&TrackAnnouncementEvent {
            event_type: if published {
                "track.published"
            } else {
                "track.unpublished"
            },
            track,
        })
        .await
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
        let json = serde_json::to_value(SubscriberQoeReportEvent {
            event_type: "subscriber.qoe.report",
            session_id: "session",
            publisher_id: "publisher",
            report: &report,
        })
        .expect("serialize QoE report");
        assert_eq!(json["type"], "subscriber.qoe.report");
        assert_eq!(json["session_id"], "session");
        assert_eq!(json["publisher_id"], "publisher");
        assert_eq!(json["track"], "camera/main/video");
    }

    #[test]
    fn parses_track_catalog_events_for_native_shells() {
        let event = parse_native_signaling_event(
            r#"{"type":"track.published","track":{"namespace":{"tenant_id":"demo","room_id":"room","publisher_id":"camera"},"track":"camera/main/video","kind":"video","codec":"vp8","width":1280,"height":720,"fps":30,"bitrate_bps":1000000}}"#,
        )
        .expect("parse event");
        let Some(NativeSignalingEvent::TrackPublished(track)) = event else {
            panic!("expected published track event");
        };
        assert_eq!(track.namespace.publisher_id.0, "camera");
        assert_eq!(track.track, "camera/main/video");
    }

    #[test]
    fn parses_publisher_adaptation_request_control_event() {
        let event = parse_publisher_control_event(
            r#"{"type":"publisher.adaptation.request","publisher_id":"camera-01","track":"camera/main/video","target_state":"congested","source":"subscriber_qoe","reason":"subscriber_qoe_aggregate_congested","sample_count":3,"bad_sample_count":2,"severe_sample_count":0,"max_score":62,"avg_score":48}"#,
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
            r#"{"type":"video.keyframe.request","publisher_id":"camera-01","track":"camera/main/video","reason":"decoder_error","requested_by":"viewer-01"}"#,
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
        let event = parse_publisher_control_event(r#"{"type":"room.snapshot","tracks":[]}"#)
            .expect("parse non-control event");

        assert_eq!(event, None);
    }
}
