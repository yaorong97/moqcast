//! Platform-neutral native MoqCast client primitives.
//!
//! Platform shells own capture, encoding, decoding, rendering, and lifecycle.
//! This crate owns signaling session creation and the current `MQC1`/`MQC2` media wire
//! protocol over WebTransport, so Android and Linux do not duplicate it.

use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use moqcast_core::{
    ClientCapabilities, CreateSessionRequest, CreateSessionResponse, MediaObjectHeader,
    MediaObjectTiming, Namespace, ObjectPriority, PayloadKind, RoomId, SessionRole, TrackName,
    UserId,
};
use moqcast_transport::{encode_stream_frame, MediaObject, StreamFrameDecoder};
use reqwest::Url;
use serde::Serialize;
use tokio::sync::mpsc;
use tokio_tungstenite::{
    tungstenite::protocol::Message as WebSocketMessage, MaybeTlsStream, WebSocketStream,
};
use wtransport::{
    endpoint::endpoint_side::Client as EndpointClient, ClientConfig, Connection, Endpoint,
};

const RECEIVE_CHANNEL_CAPACITY: usize = 128;

#[derive(Debug, Clone)]
pub struct SessionRequest {
    pub role: SessionRole,
    pub tenant_id: String,
    pub room_id: String,
    pub user_id: String,
    pub target_publisher_id: Option<String>,
    pub capabilities: ClientCapabilities,
}

impl SessionRequest {
    pub fn into_wire(self) -> CreateSessionRequest {
        CreateSessionRequest {
            role: self.role,
            tenant_id: self.tenant_id,
            room_id: RoomId(self.room_id),
            user_id: UserId(self.user_id),
            target_publisher_id: self.target_publisher_id.map(UserId),
            capabilities: self.capabilities,
        }
    }
}

#[derive(Debug, Clone)]
pub struct NativeClientConfig {
    pub signaling_url: Url,
    /// Only use for the local Relay self-signed certificate.
    pub allow_insecure_certificate: bool,
}

impl NativeClientConfig {
    pub fn new(signaling_url: Url) -> Self {
        Self {
            signaling_url,
            allow_insecure_certificate: false,
        }
    }
}

pub struct NativeClient {
    http: reqwest::Client,
    config: NativeClientConfig,
}

impl NativeClient {
    pub fn new(config: NativeClientConfig) -> Self {
        Self {
            http: reqwest::Client::new(),
            config,
        }
    }

    pub async fn create_session(&self, request: SessionRequest) -> Result<CreateSessionResponse> {
        let endpoint = self
            .config
            .signaling_url
            .join("v1/session")
            .context("invalid signaling URL")?;
        self.http
            .post(endpoint)
            .json(&request.into_wire())
            .send()
            .await
            .context("create signaling session request failed")?
            .error_for_status()
            .context("signaling rejected session request")?
            .json()
            .await
            .context("invalid signaling session response")
    }

    pub async fn connect_publisher(&self, session: &CreateSessionResponse) -> Result<Publisher> {
        self.connect(session, None, false)
            .await?
            .into_publisher()
            .await
    }

    /// Connects to the room event channel for track catalog and control events.
    pub async fn connect_signaling(
        &self,
        session: &CreateSessionResponse,
        role: SessionRole,
    ) -> Result<SignalingSocket> {
        let mut url = self
            .config
            .signaling_url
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
            query.append_pair("tenant_id", &session.namespace.tenant_id);
            query.append_pair("room_id", &session.namespace.room_id.0);
            query.append_pair("publisher_id", &session.namespace.publisher_id.0);
            query.append_pair("role", role_name(role));
            query.append_pair("session_id", &session.session_id.to_string());
            query.append_pair("token", &session.token);
        }
        let (socket, _) = tokio_tungstenite::connect_async(url.as_str())
            .await
            .context("connect signaling websocket")?;
        Ok(SignalingSocket { socket })
    }

    pub async fn connect_subscriber(
        &self,
        session: &CreateSessionResponse,
        track: &str,
    ) -> Result<Subscriber> {
        self.connect(session, Some(track), true)
            .await?
            .into_subscriber()
    }

    async fn connect(
        &self,
        session: &CreateSessionResponse,
        track: Option<&str>,
        subscriber: bool,
    ) -> Result<NativeConnection> {
        let mut media_url = Url::parse(&session.endpoint).context("invalid media endpoint")?;
        {
            let mut query = media_url.query_pairs_mut();
            query.append_pair(
                "role",
                if subscriber {
                    "subscriber"
                } else {
                    "publisher"
                },
            );
            query.append_pair("token", &session.token);
            if let Some(track) = track {
                query.append_pair("track", track);
            }
        }

        let config = if self.config.allow_insecure_certificate {
            ClientConfig::builder()
                .with_bind_default()
                .with_no_cert_validation()
                .build()
        } else {
            ClientConfig::builder()
                .with_bind_default()
                .with_native_certs()
                .build()
        };
        let endpoint = Endpoint::client(config).context("create WebTransport endpoint")?;
        let connection = endpoint
            .connect(media_url.as_str())
            .await
            .context("connect WebTransport media session")?;
        Ok(NativeConnection {
            connection,
            endpoint,
        })
    }
}

pub struct SignalingSocket {
    socket: WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>,
}

impl SignalingSocket {
    pub async fn send_json<T: Serialize>(&mut self, event: &T) -> Result<()> {
        let event = serde_json::to_string(event).context("serialize signaling event")?;
        self.socket
            .send(WebSocketMessage::Text(event))
            .await
            .context("send signaling event")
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

struct NativeConnection {
    connection: Connection,
    // Keep the endpoint alive for the entire QUIC session.
    endpoint: Endpoint<EndpointClient>,
}

impl NativeConnection {
    async fn into_publisher(self) -> Result<Publisher> {
        let stream = self
            .connection
            .open_uni()
            .await
            .context("open publisher media stream")?
            .await
            .context("initialize publisher media stream")?;
        Ok(Publisher {
            connection: self.connection,
            endpoint: self.endpoint,
            stream,
        })
    }

    fn into_subscriber(self) -> Result<Subscriber> {
        let (tx, rx) = mpsc::channel(RECEIVE_CHANNEL_CAPACITY);
        let connection = self.connection.clone();
        tokio::spawn(async move { receive_media(connection, tx).await });
        Ok(Subscriber {
            receiver: rx,
            connection: self.connection,
            endpoint: self.endpoint,
        })
    }
}

pub struct Publisher {
    connection: Connection,
    endpoint: Endpoint<EndpointClient>,
    stream: wtransport::stream::SendStream,
}

impl Publisher {
    pub async fn send(&mut self, object: &MediaObject) -> Result<()> {
        let wire = object.encode_wire()?;
        if object.header.priority == ObjectPriority::VideoDelta {
            if self.connection.send_datagram(&wire).is_ok() {
                return Ok(());
            }
        }
        let frame = encode_stream_frame(&wire)?;
        self.stream
            .write_all(&frame)
            .await
            .context("write media object")
    }

    pub async fn finish(&mut self) -> Result<()> {
        self.stream.finish().await.context("finish media stream")
    }

    pub fn endpoint(&self) -> &Endpoint<EndpointClient> {
        &self.endpoint
    }
}

pub struct Subscriber {
    receiver: mpsc::Receiver<MediaObject>,
    connection: Connection,
    endpoint: Endpoint<EndpointClient>,
}

impl Subscriber {
    pub async fn next(&mut self) -> Option<MediaObject> {
        self.receiver.recv().await
    }

    pub fn connection(&self) -> &Connection {
        &self.connection
    }

    pub fn endpoint(&self) -> &Endpoint<EndpointClient> {
        &self.endpoint
    }
}

async fn receive_media(connection: Connection, sender: mpsc::Sender<MediaObject>) {
    loop {
        tokio::select! {
            stream = connection.accept_uni() => {
                let Ok(mut stream) = stream else { break; };
                let mut decoder = StreamFrameDecoder::default();
                let mut buffer = vec![0_u8; 64 * 1024];
                loop {
                    match stream.read(&mut buffer).await {
                        Ok(Some(size)) => match decoder.push(&buffer[..size]) {
                            Ok(objects) => {
                                for object in objects {
                                    if sender.send(object).await.is_err() {
                                        return;
                                    }
                                }
                            }
                            Err(_) => return,
                        },
                        Ok(None) => break,
                        Err(_) => return,
                    }
                }
            }
            datagram = connection.receive_datagram() => {
                let Ok(datagram) = datagram else { break; };
                let Ok(object) = MediaObject::decode_wire(&datagram.payload()) else { continue; };
                if sender.send(object).await.is_err() {
                    return;
                }
            }
        }
    }
}

pub fn media_object(
    track: impl Into<String>,
    group_id: u64,
    object_id: u64,
    sequence: u64,
    timestamp_us: u64,
    duration_us: Option<u64>,
    priority: ObjectPriority,
    payload_kind: PayloadKind,
    payload: Vec<u8>,
) -> MediaObject {
    MediaObject {
        header: MediaObjectHeader {
            track: TrackName(track.into()),
            group_id,
            object_id,
            sequence,
            timing: MediaObjectTiming::legacy(timestamp_us),
            duration_us,
            priority,
            payload_kind,
        },
        payload,
    }
}

pub fn namespace_for(session: &CreateSessionResponse) -> Namespace {
    session.namespace.clone()
}

/// Checks a local encoder configuration against the profile policy returned
/// with a signaling session.
pub fn video_profile_is_allowed(
    session: &CreateSessionResponse,
    profile: &moqcast_core::VideoCodecCapability,
) -> bool {
    session.selected.allows_video_profile(profile)
}

fn role_name(role: SessionRole) -> &'static str {
    match role {
        SessionRole::Publisher => "publisher",
        SessionRole::Subscriber => "subscriber",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subscriber_request_preserves_target_publisher() {
        let request = SessionRequest {
            role: SessionRole::Subscriber,
            tenant_id: "demo".to_string(),
            room_id: "room".to_string(),
            user_id: "viewer".to_string(),
            target_publisher_id: Some("camera-01".to_string()),
            capabilities: ClientCapabilities {
                transports: vec!["webtransport".to_string()],
                moq_draft: "draft-18".to_string(),
                object_formats: vec!["encoded-frame".to_string()],
                video_codecs: Vec::new(),
                audio_codecs: Vec::new(),
                tracks: Vec::new(),
            },
        }
        .into_wire();
        assert_eq!(
            request.target_publisher_id,
            Some(UserId("camera-01".to_string()))
        );
    }
}
