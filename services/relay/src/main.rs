use anyhow::Context;
use axum::http::HeaderValue;
use std::{io, sync::Arc, time::Duration};
use tokio::{sync::Semaphore, task::JoinHandle};
use tracing::{debug, error, info, warn};
use wtransport::{
    config::QuicTransportConfig, endpoint::endpoint_side::Server, tls::Sha256DigestFmt, Endpoint,
    ServerConfig,
};

mod config;
mod connection;
mod peer;
mod quic_listener;
mod stats;

use config::{load_or_generate_identity, Args};
use connection::AuthenticatedSession;
use moqcast_base::logging::init_logging;
use moqcast_relay::{handle_moqt_connection, MoqtRelayState, RelayLimits};
use quic_listener::QuicListenerThread;
use stats::start_stats_server;

struct Relay {
    _listener_thread: QuicListenerThread,
    endpoint: Endpoint<Server>,
    _stats_task: JoinHandle<()>,
    state: Arc<MoqtRelayState>,
    media_token_secret: Option<String>,
    max_connections: usize,
    max_handshakes: usize,
    handshake_timeout: Duration,
}

fn main() -> anyhow::Result<()> {
    let runtime = tokio::runtime::Runtime::new().context("failed to initialize Tokio runtime")?;
    runtime.block_on(async {
        let relay = initialize().await?;
        serve(&relay).await
    })
}

async fn initialize() -> anyhow::Result<Relay> {
    init_logging("relay", "moqcast_relay=info")?;

    let args = Args::parse();
    let stats_token = args.stats_token.filter(|token| !token.trim().is_empty());
    if !args.stats_addr.ip().is_loopback() && stats_token.is_none() {
        anyhow::bail!(
            "MOQCAST_RELAY_STATS_TOKEN is required when stats listens on a non-loopback address"
        );
    }
    if let Some(token) = &stats_token {
        let header = HeaderValue::from_str(token)
            .context("MOQCAST_RELAY_STATS_TOKEN must be a valid HTTP header value")?;
        header
            .to_str()
            .context("MOQCAST_RELAY_STATS_TOKEN must be ASCII text")?;
    }
    let web_origin = match args.web_origin.parse::<HeaderValue>() {
        Ok(origin) => Some(origin),
        Err(error) => {
            error!(%error, web_origin = %args.web_origin, "invalid stats CORS origin");
            None
        }
    };

    let identity = load_or_generate_identity(&args.cert_pem, &args.key_pem).await?;
    let certificate = identity
        .certificate_chain()
        .as_slice()
        .first()
        .ok_or_else(|| anyhow::anyhow!("relay identity has no certificate"))?;
    let digest = certificate.hash();

    info!(
        sha256_bytes = ?digest.as_ref(),
        sha256_dotted_hex = %digest.fmt(Sha256DigestFmt::DottedHex),
        "MoqCast relay certificate"
    );

    let mut transport_config = QuicTransportConfig::default();
    transport_config
        .datagram_send_buffer_size(moqcast_transport::media::LIVE_DATAGRAM_SEND_BUFFER_BYTES);
    transport_config.max_concurrent_uni_streams(1024u32.into());
    transport_config.max_concurrent_bidi_streams(256u32.into());
    let config = ServerConfig::builder()
        .with_bind_address(args.addr)
        .with_custom_transport(identity, transport_config)
        .build();
    let (endpoint, listener_thread) = QuicListenerThread::start(config).await?;
    let state = Arc::new(MoqtRelayState::with_limits(RelayLimits {
        max_subscribers: args.max_subscribers,
        max_tracks_per_namespace: args.max_tracks_per_namespace,
        max_fetch_requests_per_subscriber: args.max_fetch_requests_per_subscriber,
        max_tracks: args.max_tracks,
    }));
    let media_token_secret = args.media_token_secret;
    let peers = Arc::new(peer::PeerManager::new(
        endpoint.local_addr()?,
        media_token_secret.clone(),
    ));
    let stats_task = start_stats_server(
        args.stats_addr,
        web_origin,
        stats_token,
        Arc::clone(&state),
        peers,
    )
    .await?;

    info!(
        "MoqCast relay WebTransport server listening on https://{}",
        endpoint.local_addr()?
    );
    info!(
        "MoqCast relay stats server listening on http://{}",
        args.stats_addr
    );

    Ok(Relay {
        _listener_thread: listener_thread,
        endpoint,
        _stats_task: stats_task,
        state,
        media_token_secret,
        max_connections: args.max_connections as usize,
        max_handshakes: args.max_handshakes as usize,
        handshake_timeout: Duration::from_secs(args.handshake_timeout_seconds.into()),
    })
}

async fn serve(relay: &Relay) -> anyhow::Result<()> {
    let endpoint = &relay.endpoint;
    let connections = Arc::new(Semaphore::new(relay.max_connections));
    let handshakes = Arc::new(Semaphore::new(relay.max_handshakes));
    let handshake_timeout = relay.handshake_timeout;
    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);
    let signal_result = loop {
        let incoming_session = tokio::select! {
            biased;
            result = &mut shutdown => break result,
            incoming = endpoint.accept() => incoming,
        };
        // Also count transport connections whose driver is still tearing down
        // after an application handshake timeout.
        if endpoint.open_connections() >= relay.max_connections {
            incoming_session.refuse();
            continue;
        }
        let Ok(connection_permit) = connections.clone().try_acquire_owned() else {
            incoming_session.refuse();
            continue;
        };
        let Ok(handshake_permit) = handshakes.clone().try_acquire_owned() else {
            incoming_session.refuse();
            continue;
        };
        let state = Arc::clone(&relay.state);
        let media_token_secret = relay.media_token_secret.clone();
        tokio::spawn(async move {
            let _connection_permit = connection_permit;
            let established = accept_media_session(
                incoming_session,
                media_token_secret.as_deref(),
                handshake_timeout,
            )
            .await;
            drop(handshake_permit);
            match established {
                Ok((connection, session)) => {
                    info!(remote=%connection.remote_address(), ?session, "accepted draft-18 WebTransport session");
                    if let Err(error) = handle_moqt_connection(
                        connection,
                        state,
                        session.token.namespace,
                        session.token.role,
                    )
                    .await
                    {
                        if is_expected_connection_shutdown(&error) {
                            debug!(%error, "standard connection closed");
                        } else {
                            error!(%error, "connection handler failed");
                        }
                    }
                }
                Err(error) => warn!(%error, "WebTransport handshake failed"),
            }
        });
    };

    endpoint.close(0u32.into(), b"Relay shutting down");
    if tokio::time::timeout(Duration::from_secs(2), endpoint.wait_idle())
        .await
        .is_err()
    {
        warn!("timed out waiting for Relay QUIC connections to close");
    }
    signal_result.context("failed to listen for the Relay shutdown signal")
}

async fn shutdown_signal() -> io::Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut terminate = signal(SignalKind::terminate())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result,
            _ = terminate.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c().await
    }
}

async fn accept_media_session(
    incoming_session: wtransport::endpoint::IncomingSession,
    media_token_secret: Option<&str>,
    timeout: Duration,
) -> anyhow::Result<(wtransport::Connection, AuthenticatedSession)> {
    tokio::time::timeout(timeout, async {
        let request = incoming_session.await?;
        let session = match AuthenticatedSession::parse(request.path(), media_token_secret) {
            Ok(session) => session,
            Err(error) => {
                log_rejected_session(request.path(), &error);
                request.forbidden().await;
                return Err(error);
            }
        };
        if let Err(error) = moqcast_transport::moqt::validate_protocol_offer(
            request
                .headers()
                .get("wt-available-protocols")
                .map(String::as_str),
        ) {
            request.forbidden().await;
            return Err(anyhow::anyhow!(error));
        }
        let connection = request
            .accept_with_headers([("wt-protocol", "\"moqt-18\"")])
            .await?;
        Ok::<_, anyhow::Error>((connection, session))
    })
    .await?
}

fn diagnostic_path(path: &str) -> &str {
    path.split(['?', '#']).next().unwrap_or("")
}

fn log_rejected_session(path: &str, error: &anyhow::Error) {
    warn!(%error, path = diagnostic_path(path), "rejecting WebTransport session");
}

/// A peer closing a WebTransport connection can race with the relay's control
/// stream writer. Those races surface as `stream stopped` or `not connected`
/// even though all session tasks are being torn down normally.
fn is_expected_connection_shutdown(error: &anyhow::Error) -> bool {
    let message = format!("{error:#}").to_ascii_lowercase();
    [
        "moqt control send stopped: stream stopped (code: 0)",
        "moqt control send stopped: not connected",
        "connection closed by peer",
        "connection locally closed",
        "connection timed out",
        "not connected",
    ]
    .iter()
    .any(|needle| message.contains(needle))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{self, Write};
    use std::sync::Mutex;
    use wtransport::Endpoint;

    #[tokio::test]
    async fn webtransport_handshake_without_http3_settings_expires() {
        let identity = wtransport::Identity::self_signed(["localhost"]).unwrap();
        let digest = identity.certificate_chain().as_slice()[0].hash();
        let server = Endpoint::server(
            ServerConfig::builder()
                .with_bind_address("127.0.0.1:0".parse().unwrap())
                .with_identity(identity)
                .build(),
        )
        .unwrap();
        let client_config = wtransport::ClientConfig::builder()
            .with_bind_default()
            .with_server_certificate_hashes([digest])
            .build();
        let mut client =
            wtransport::quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
        client.set_default_client_config(client_config.quic_config().clone());
        let connected = client
            .connect(server.local_addr().unwrap(), "localhost")
            .unwrap();
        let accept = async {
            accept_media_session(server.accept().await, None, Duration::from_millis(100)).await
        };
        let (accepted, connected) = tokio::join!(accept, connected);
        assert!(accepted.unwrap_err().is::<tokio::time::error::Elapsed>());
        let connection = connected.unwrap();
        tokio::time::timeout(Duration::from_secs(2), connection.closed())
            .await
            .unwrap();
    }

    #[test]
    fn diagnostic_paths_exclude_all_query_and_fragment_data() {
        for input in [
            "/moq",
            "/moq?token=secret",
            "/moq?role=subscriber&token=secret",
            "/moq?token=first&token=second",
            "/moq?%74oken=encoded%2Dsecret",
            "/moq?token=&broken=%ZZ",
            "/moq#token=secret",
            "/moq#fragment?token=secret",
        ] {
            assert_eq!(diagnostic_path(input), "/moq");
        }
    }

    struct LogWriter(Arc<Mutex<Vec<u8>>>);

    impl Write for LogWriter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn rejected_session_log_does_not_contain_media_credentials() {
        let namespace = moqcast_core::Namespace {
            tenant_id: "tenant".into(),
            room_id: moqcast_core::RoomId("room".into()),
            publisher_id: moqcast_core::UserId("publisher".into()),
        };
        let token = moqcast_core::dev_media_token(
            uuid::Uuid::new_v4(),
            moqcast_core::SessionRole::Publisher,
            &namespace,
        );
        let encoded_token = token.replace(':', "%3A");
        let path = format!("/moq?role=subscriber&token={encoded_token}#private-fragment");
        let error = AuthenticatedSession::parse(&path, None).unwrap_err();
        let output = Arc::new(Mutex::new(Vec::new()));
        let writer_output = Arc::clone(&output);
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_writer(move || LogWriter(Arc::clone(&writer_output)))
            .finish();
        tracing::subscriber::with_default(subscriber, || log_rejected_session(&path, &error));
        let log = String::from_utf8(output.lock().unwrap().clone()).unwrap();
        assert!(log.contains("rejecting WebTransport session"));
        assert!(log.contains("/moq"));
        assert!(!log.contains(&token));
        assert!(!log.contains(&encoded_token));
        assert!(!log.contains("token="));
        assert!(!log.contains("private-fragment"));
    }

    #[test]
    fn normal_connection_shutdown_is_not_logged_as_error() {
        for message in [
            "MOQT control send stopped: stream stopped (code: 0)",
            "MOQT control send stopped: not connected",
            "connection closed by peer: application close",
        ] {
            assert!(is_expected_connection_shutdown(&anyhow::anyhow!(message)));
        }
        assert!(!is_expected_connection_shutdown(&anyhow::anyhow!(
            "unexpected MOQT control message"
        )));
    }
}
