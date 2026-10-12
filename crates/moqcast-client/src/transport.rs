//! WebTransport connection setup and MOQT control stream ownership.
//!
//! Publisher and subscriber implementations retain the endpoint and control
//! streams for the lifetime of the media session.

mod publisher;
mod subscriber;

pub use publisher::Publisher;
pub use subscriber::Subscriber;

use anyhow::{Context, Result};
use moqcast_core::CreateSessionResponse;
use moqcast_transport::moqt;
use reqwest::Url;
use wtransport::{
    endpoint::endpoint_side::Client as EndpointClient, ClientConfig, Connection, Endpoint,
};

pub(crate) struct NativeConnection {
    connection: Connection,
    // Keep the endpoint alive for the entire QUIC session.
    endpoint: Endpoint<EndpointClient>,
    // The control stream must remain open for the lifetime of the session.
    control_streams: MoqtControlStreams,
}

impl NativeConnection {
    pub(crate) async fn connect(
        session: &CreateSessionResponse,
        subscriber: bool,
        allow_insecure_certificate: bool,
    ) -> Result<NativeConnection> {
        let mut media_url = Url::parse(&session.endpoint).context("invalid media endpoint")?;
        {
            let mut query = media_url.query_pairs_mut();
            query.append_pair("token", &session.token);
            if subscriber {
                query.append_pair("role", "subscriber");
            }
        }

        let config = if allow_insecure_certificate {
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
        let mut options = wtransport::endpoint::ConnectOptions::builder(media_url.as_str());
        options = options.add_header("wt-available-protocols", "\"moqt-18\"");
        let connection = endpoint
            .connect(options.build())
            .await
            .context("connect WebTransport media session")?;
        // Upstream wtransport 0.7.1 does not expose CONNECT response headers.
        // Send the profile offer, then validate the selected profile's SETUP;
        // the peer's wt-protocol selection cannot be checked by this adapter.
        let control_streams = establish_moqt_session(&connection).await?;
        Ok(NativeConnection {
            connection,
            endpoint,
            control_streams,
        })
    }
}

struct MoqtControlStreams {
    _send: wtransport::stream::SendStream,
    _receive: Option<wtransport::stream::RecvStream>,
    monitor: Option<tokio::task::JoinHandle<()>>,
}

impl Drop for MoqtControlStreams {
    fn drop(&mut self) {
        if let Some(monitor) = &self.monitor {
            monitor.abort();
        }
    }
}

async fn establish_moqt_session(connection: &Connection) -> Result<MoqtControlStreams> {
    let mut control = connection.open_uni().await?.await?;
    control
        .write_all(&moqt::protocol::encode_setup("moqcast-native/0.1")?)
        .await?;
    let mut peer_control = connection.accept_uni().await?;
    moqt::protocol::decode_setup(&read_control_message(&mut peer_control).await?)?;
    let monitored_connection = connection.clone();
    let monitor = tokio::spawn(async move {
        // SETUP is unique. Remaining control-stream messages are unsupported by
        // this adapter and must not silently change session state. EOF/reset is
        // a session-level failure, not a normal media-stream FIN.
        let _ = read_control_message(&mut peer_control).await;
        monitored_connection.close(
            wtransport::VarInt::from_u32(0x10),
            b"standard MOQT control stream ended or unsupported control message",
        );
    });
    Ok(MoqtControlStreams {
        _send: control,
        _receive: None,
        monitor: Some(monitor),
    })
}

/// Read exactly one full-vi64 standard control frame, retaining the stream.
async fn read_control_message(stream: &mut wtransport::stream::RecvStream) -> Result<Vec<u8>> {
    let mut message = Vec::new();
    loop {
        let mut byte = [0];
        stream.read_exact(&mut byte).await?;
        message.push(byte[0]);
        match moqt::decode_varint(&message) {
            Ok(_) => break,
            Err(moqt::Error::Incomplete) => continue,
            Err(error) => return Err(error.into()),
        }
    }
    let mut length = [0; 2];
    stream.read_exact(&mut length).await?;
    message.extend_from_slice(&length);
    let mut body = vec![0; u16::from_be_bytes(length) as usize];
    stream.read_exact(&mut body).await?;
    message.extend_from_slice(&body);
    Ok(message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use moqcast_core::{MediaCongestionPolicy, Namespace, RoomId, SelectedCapabilities, UserId};
    use std::time::Duration;
    use wtransport::{Identity, ServerConfig};

    fn session(endpoint: String) -> CreateSessionResponse {
        CreateSessionResponse {
            schema_version: moqcast_core::PROTOCOL_SCHEMA_VERSION,
            session_id: "00000000-0000-0000-0000-000000000000".parse().unwrap(),
            endpoint,
            namespace: Namespace {
                tenant_id: "test".into(),
                room_id: RoomId("opaque".into()),
                publisher_id: UserId("publisher".into()),
            },
            token: "test-token".into(),
            signaling_ticket: "ticket".into(),
            media_certificate_hash: None,
            congestion_policy: MediaCongestionPolicy::default(),
            selected: SelectedCapabilities {
                transport: "webtransport".into(),
                moq_draft: "draft-18".into(),
                object_format: "opaque-test".into(),
                media_protocol: moqcast_core::MediaProtocolVersion::Moqt,
                video_codec: None,
                audio_codec: None,
                allowed_video_profiles: Vec::new(),
            },
        }
    }

    #[tokio::test]
    async fn standard_control_fin_closes_media_connection() -> Result<()> {
        tokio::time::timeout(Duration::from_secs(10), async {
            let server = Endpoint::server(
                ServerConfig::builder()
                    .with_bind_address("127.0.0.1:0".parse()?)
                    .with_identity(Identity::self_signed(["localhost", "127.0.0.1"])?)
                    .build(),
            )?;
            let client = Endpoint::client(
                ClientConfig::builder()
                    .with_bind_default()
                    .with_no_cert_validation()
                    .build(),
            )?;
            let (connection, peer) = tokio::try_join!(
                async {
                    Ok::<_, anyhow::Error>(
                        client
                            .connect(format!("https://{}/moq", server.local_addr()?))
                            .await?,
                    )
                },
                async { Ok::<_, anyhow::Error>(server.accept().await.await?.accept().await?) },
            )?;
            let (streams, mut peer_streams) = tokio::try_join!(
                establish_moqt_session(&connection),
                establish_moqt_session(&peer),
            )?;
            peer_streams._send.finish().await?;
            let _ = connection.closed().await;
            drop(streams);
            Ok::<_, anyhow::Error>(())
        })
        .await?
    }

    #[tokio::test]
    async fn standard_connect_offers_protocol_and_handles_connect_rejection() -> Result<()> {
        tokio::time::timeout(Duration::from_secs(10), async {
            for accepted in [false, true] {
                let server = Endpoint::server(
                    ServerConfig::builder()
                        .with_bind_address("127.0.0.1:0".parse()?)
                        .with_identity(Identity::self_signed(["localhost", "127.0.0.1"])?)
                        .build(),
                )?;
                let session = session(format!("https://{}/moq", server.local_addr()?));
                let (result, peer) =
                    tokio::join!(NativeConnection::connect(&session, true, true), async {
                        let request = server.accept().await.await?;
                        assert_eq!(
                            request
                                .headers()
                                .get("wt-available-protocols")
                                .map(String::as_str),
                            Some("\"moqt-18\"")
                        );
                        if !accepted {
                            request.forbidden().await;
                            return Ok::<_, anyhow::Error>(None);
                        }
                        let peer = request
                            .accept_with_headers([("wt-protocol", "\"moqt-18\"")])
                            .await?;
                        let streams = establish_moqt_session(&peer).await?;
                        Ok(Some((peer, streams)))
                    },);
                if accepted {
                    let (_peer, _streams) = peer?.expect("accepted connection");
                    let _native = result?;
                } else {
                    assert!(result.is_err());
                    assert!(peer?.is_none());
                }
            }
            Ok::<_, anyhow::Error>(())
        })
        .await?
    }
}
