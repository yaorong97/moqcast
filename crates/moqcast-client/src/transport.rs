//! WebTransport connection setup and MOQT control stream ownership.
//!
//! Publisher and subscriber implementations retain the endpoint and control
//! streams for the lifetime of the media session.

mod publisher;
mod subscriber;

pub use publisher::Publisher;
pub use subscriber::{Subscriber, SubscriberEvent};

use anyhow::{Context, Result};
use moqcast_core::CreateSessionResponse;
use moqcast_transport::moqt;
use reqwest::Url;
use std::{
    net::{IpAddr, SocketAddr},
    pin::Pin,
};
use wtransport::{
    config::{DnsLookupFuture, DnsResolver, IpBindConfig},
    endpoint::endpoint_side::Client as EndpointClient,
    ClientConfig, Connection, Endpoint,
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

        let endpoint = create_client_endpoint(&media_url, allow_insecure_certificate)?;
        let mut options = wtransport::endpoint::ConnectOptions::builder(media_url.as_str());
        options = options.add_header("wt-available-protocols", "\"moqt-18\"");
        let connection = endpoint
            .connect(options.build())
            .await
            .context("connect WebTransport media session")?;
        // Upstream wtransport 0.7.1 does not expose CONNECT response headers.
        // Send the protocol offer, then validate the peer's SETUP;
        // the peer's wt-protocol selection cannot be checked by this adapter.
        let control_streams = establish_moqt_session(&connection).await?;
        Ok(NativeConnection {
            connection,
            endpoint,
            control_streams,
        })
    }
}

fn create_client_endpoint(
    media_url: &Url,
    allow_insecure_certificate: bool,
) -> Result<Endpoint<EndpointClient>> {
    let host = media_url.host_str().context("media endpoint has no host")?;
    let bind = match host.trim_matches(['[', ']']).parse::<IpAddr>() {
        Ok(IpAddr::V4(_)) => IpBindConfig::InAddrAnyV4,
        Ok(IpAddr::V6(_)) => IpBindConfig::InAddrAnyV6,
        Err(_) => IpBindConfig::InAddrAnyDual,
    };
    client_endpoint_with_fallback(bind, allow_insecure_certificate, Endpoint::client)
}

fn client_endpoint_with_fallback(
    bind: IpBindConfig,
    allow_insecure_certificate: bool,
    mut create: impl FnMut(ClientConfig) -> std::io::Result<Endpoint<EndpointClient>>,
) -> Result<Endpoint<EndpointClient>> {
    match create(client_config(bind, allow_insecure_certificate)) {
        Ok(endpoint) => Ok(endpoint),
        Err(error) if matches!(bind, IpBindConfig::InAddrAnyDual) => {
            // Some embedded kernels do not support IPv6 sockets. Retry only
            // endpoint creation; TLS and WebTransport errors remain errors.
            tracing::debug!(%error, "dual-stack endpoint unavailable; trying IPv4");
            create(client_config(
                IpBindConfig::InAddrAnyV4,
                allow_insecure_certificate,
            ))
            .with_context(|| {
                format!("create IPv4 WebTransport endpoint after dual-stack bind failed: {error}")
            })
        }
        Err(error) => Err(error).context("create WebTransport endpoint"),
    }
}

fn client_config(bind: IpBindConfig, allow_insecure_certificate: bool) -> ClientConfig {
    let builder = ClientConfig::builder().with_bind_config(bind);
    let mut config = if allow_insecure_certificate {
        builder.with_no_cert_validation().build()
    } else {
        builder.with_native_certs().build()
    };
    let mut transport = wtransport::config::QuicTransportConfig::default();
    transport.datagram_send_buffer_size(moqcast_transport::media::LIVE_DATAGRAM_SEND_BUFFER_BYTES);
    config
        .quic_config_mut()
        .transport_config(std::sync::Arc::new(transport));
    if matches!(bind, IpBindConfig::InAddrAnyV4) {
        config.set_dns_resolver(Ipv4DnsResolver);
    }
    config
}

#[derive(Debug)]
struct Ipv4DnsResolver;

impl DnsResolver for Ipv4DnsResolver {
    fn resolve(&self, host: &str) -> Pin<Box<dyn DnsLookupFuture>> {
        let host = host.to_owned();
        Box::pin(async move {
            // Keep the original URL hostname for SNI, certificate validation,
            // and CONNECT authority, but avoid selecting AAAA on an IPv4 socket.
            Ok(tokio::net::lookup_host(host)
                .await?
                .find(SocketAddr::is_ipv4))
        })
    }
}

struct MoqtControlStreams {
    _send: wtransport::stream::SendStream,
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
        monitor: Some(monitor),
    })
}

/// Read exactly one full-vi64 standard control frame, retaining the stream.
pub(super) async fn read_control_message(
    stream: &mut wtransport::stream::RecvStream,
) -> Result<Vec<u8>> {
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
    async fn ipv4_endpoint_does_not_require_ipv6() -> Result<()> {
        let endpoint = create_client_endpoint(&Url::parse("https://127.0.0.1:4443/moq")?, true)?;
        assert!(endpoint.local_addr()?.is_ipv4());
        Ok(())
    }

    #[tokio::test]
    async fn hostname_falls_back_to_ipv4_when_dual_stack_is_unavailable() -> Result<()> {
        tokio::time::timeout(Duration::from_secs(10), async {
            let server = Endpoint::server(
                ServerConfig::builder()
                    .with_bind_address("127.0.0.1:0".parse()?)
                    .with_identity(Identity::self_signed(["localhost"])?)
                    .build(),
            )?;
            let mut attempts = 0;
            let client =
                client_endpoint_with_fallback(IpBindConfig::InAddrAnyDual, true, |config| {
                    attempts += 1;
                    if attempts == 1 {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::Unsupported,
                            "test kernel has no IPv6 support",
                        ));
                    }
                    Endpoint::client(config)
                })?;
            assert_eq!(attempts, 2);
            assert!(client.local_addr()?.is_ipv4());
            let authority = format!("localhost:{}", server.local_addr()?.port());
            let url = format!("https://{authority}/moq?token=test-token");
            let (_connection, _peer) = tokio::try_join!(
                async { Ok::<_, anyhow::Error>(client.connect(url).await?) },
                async {
                    let request = server.accept().await.await?;
                    assert_eq!(request.authority(), authority);
                    assert_eq!(request.path(), "/moq?token=test-token");
                    Ok::<_, anyhow::Error>(request.accept().await?)
                },
            )?;
            Ok::<_, anyhow::Error>(())
        })
        .await?
    }

    #[tokio::test]
    async fn ipv6_literal_does_not_fall_back_to_ipv4() -> Result<()> {
        let mut attempts = 0;
        let result = client_endpoint_with_fallback(IpBindConfig::InAddrAnyV6, true, |_| {
            attempts += 1;
            Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "IPv6 disabled",
            ))
        });
        assert!(result.is_err());
        assert_eq!(attempts, 1);
        Ok(())
    }

    #[tokio::test]
    async fn ipv4_fallback_preserves_certificate_validation() -> Result<()> {
        tokio::time::timeout(Duration::from_secs(10), async {
            let server = Endpoint::server(
                ServerConfig::builder()
                    .with_bind_address("127.0.0.1:0".parse()?)
                    .with_identity(Identity::self_signed(["localhost"])?)
                    .build(),
            )?;
            let mut attempts = 0;
            let client =
                client_endpoint_with_fallback(IpBindConfig::InAddrAnyDual, false, |config| {
                    attempts += 1;
                    if attempts == 1 {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::Unsupported,
                            "test kernel has no IPv6 support",
                        ));
                    }
                    Endpoint::client(config)
                })?;
            let url = format!("https://localhost:{}/moq", server.local_addr()?.port());
            let (result, request) =
                tokio::join!(client.connect(url), async { server.accept().await.await });
            assert!(
                result.is_err(),
                "untrusted self-signed certificate must be rejected"
            );
            assert!(request.is_err(), "TLS must fail before CONNECT is accepted");
            Ok::<_, anyhow::Error>(())
        })
        .await?
    }

    #[tokio::test]
    async fn standard_connect_supports_ipv6_and_dual_stack_hostnames() -> Result<()> {
        if std::net::UdpSocket::bind("[::1]:0").is_err() {
            eprintln!("skipping IPv6 connection test: IPv6 loopback is unavailable");
            return Ok(());
        }
        tokio::time::timeout(Duration::from_secs(10), async {
            for hostname in [false, true] {
                let server = Endpoint::server(
                    ServerConfig::builder()
                        .with_bind_config(IpBindConfig::InAddrAnyDual, 0)
                        .with_identity(Identity::self_signed(["localhost", "::1"])?)
                        .build(),
                )?;
                let authority = if hostname {
                    format!("localhost:{}", server.local_addr()?.port())
                } else {
                    format!("[::1]:{}", server.local_addr()?.port())
                };
                let url = Url::parse(&format!("https://{authority}/moq"))?;
                let endpoint = create_client_endpoint(&url, true)?;
                assert!(endpoint.local_addr()?.is_ipv6());
                let session = session(url.to_string());
                let (_connection, _peer) =
                    tokio::try_join!(NativeConnection::connect(&session, false, true), async {
                        let request = server.accept().await.await?;
                        assert_eq!(request.authority(), authority);
                        let peer = request.accept().await?;
                        let streams = establish_moqt_session(&peer).await?;
                        Ok::<_, anyhow::Error>((peer, streams))
                    },)?;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await?
    }

    #[tokio::test]
    async fn queued_audio_datagrams_evict_old_packets_before_delivery() -> Result<()> {
        tokio::time::timeout(Duration::from_secs(5), async {
            let server = Endpoint::server(
                ServerConfig::builder()
                    .with_bind_address("127.0.0.1:0".parse()?)
                    .with_identity(Identity::self_signed(["localhost", "127.0.0.1"])?)
                    .build(),
            )?;
            let session = session(format!("https://{}/moq", server.local_addr()?));
            let (client, (peer, _control)) =
                tokio::try_join!(NativeConnection::connect(&session, false, true), async {
                    let peer = server.accept().await.await?.accept().await?;
                    let control = establish_moqt_session(&peer).await?;
                    Ok::<_, anyhow::Error>((peer, control))
                })?;
            // No yield on this current-thread runtime: QUIC cannot drain until
            // the entire burst has been queued, just as during a blocked path.
            for sequence in 0..100u8 {
                client.connection.send_datagram([sequence; 200])?;
            }
            let first = peer.receive_datagram().await?;
            assert!(first.as_ref()[0] >= 80, "old audio must be evicted");
            let mut latest = first.as_ref()[0];
            while latest < 99 {
                latest = peer.receive_datagram().await?.as_ref()[0];
            }
            Ok::<_, anyhow::Error>(())
        })
        .await?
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
