//! Signaling WebSocket connection and message I/O.

mod messages;

pub use messages::{
    parse_native_signaling_event, parse_publisher_control_event, NativeAdaptationRequest,
    NativeKeyframeRequest, NativePublisherControlEvent, NativePublisherTelemetryReport,
    NativeSignalingEvent, NativeSubscriberQoeReport,
};

use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use moqcast_core::protocol::{
    ClientSignalingEvent, ClientSignalingMessage, TrackEvent, VideoKeyframeRequest,
};
use serde::Serialize;
use tokio_tungstenite::{
    tungstenite::protocol::Message as WebSocketMessage, MaybeTlsStream, WebSocketStream,
};

use crate::TrackCatalogEntry;
use messages::{protocol_publisher_telemetry, protocol_qoe_report, protocol_track};

pub struct SignalingSocket {
    socket: WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>,
}

impl SignalingSocket {
    pub(crate) async fn connect(
        signaling_url: &reqwest::Url,
        session: &moqcast_core::CreateSessionResponse,
    ) -> Result<Self> {
        let mut url = signaling_url
            .join("v1/ws")
            .context("invalid signaling URL")?;
        match url.scheme() {
            "http" => url
                .set_scheme("ws")
                .map_err(|_| anyhow::anyhow!("set websocket scheme"))?,
            "https" => url
                .set_scheme("wss")
                .map_err(|_| anyhow::anyhow!("set secure websocket scheme"))?,
            _ => anyhow::bail!("signaling URL must use http or https"),
        }
        {
            let mut query = url.query_pairs_mut();
            query.append_pair("session_id", &session.session_id.to_string());
            query.append_pair("ticket", &session.signaling_ticket);
        }
        let (socket, _) = tokio_tungstenite::connect_async(url.as_str())
            .await
            .context("connect signaling websocket")?;
        Ok(SignalingSocket { socket })
    }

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
        let tracks = tracks.iter().map(protocol_track).collect();
        let event = if published {
            ClientSignalingEvent::TracksPublished(moqcast_core::protocol::TrackBatchEvent {
                tracks,
            })
        } else {
            ClientSignalingEvent::TracksUnpublished(moqcast_core::protocol::TrackBatchEvent {
                tracks,
            })
        };
        self.send_json(&ClientSignalingMessage::new(event)).await?;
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
