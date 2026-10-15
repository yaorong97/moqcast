use std::sync::Arc;
use tracing::{error, info, warn};
use wtransport::{config::QuicTransportConfig, tls::Sha256DigestFmt, Endpoint, ServerConfig};

mod config;
mod connection;
mod stats;

use config::{load_or_generate_identity, Args};
use connection::AuthenticatedSession;
use moqcast_base::logging::init_logging;
use moqcast_relay::{handle_standard_connection, RelayLimits, StandardRelayState};
use stats::start_stats_server;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    init_logging("relay", "moqcast_relay=info")?;

    let args = Args::parse();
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
    transport_config.max_concurrent_uni_streams(1024u32.into());
    transport_config.max_concurrent_bidi_streams(256u32.into());
    let config = ServerConfig::builder()
        .with_bind_address(args.addr)
        .with_custom_transport(identity, transport_config)
        .build();
    let endpoint = Endpoint::server(config)?;
    let state = Arc::new(StandardRelayState::with_limits(RelayLimits {
        max_subscribers: args.max_subscribers,
        max_tracks_per_namespace: args.max_tracks_per_namespace,
        max_fetch_requests_per_subscriber: args.max_fetch_requests_per_subscriber,
    }));
    let media_token_secret = args.media_token_secret.clone();
    let stats_token = args.stats_token.filter(|token| !token.trim().is_empty());
    if !args.stats_addr.ip().is_loopback() && stats_token.is_none() {
        anyhow::bail!(
            "MOQCAST_RELAY_STATS_TOKEN is required when stats listens on a non-loopback address"
        );
    }
    let _stats_task = start_stats_server(
        args.stats_addr,
        args.web_origin.clone(),
        stats_token,
        Arc::clone(&state),
    )
    .await?;

    info!(
        "MoqCast relay WebTransport server listening on https://{}",
        args.addr
    );
    info!(
        "MoqCast relay stats server listening on http://{}",
        args.stats_addr
    );

    loop {
        let incoming_session = endpoint.accept().await;
        let state = Arc::clone(&state);
        let media_token_secret = media_token_secret.clone();
        tokio::spawn(async move {
            match incoming_session.await {
                Ok(request) => {
                    let session = match AuthenticatedSession::parse(
                        request.path(),
                        media_token_secret.as_deref(),
                    ) {
                        Ok(session) => session,
                        Err(error) => {
                            log_rejected_session(request.path(), &error);
                            return;
                        }
                    };
                    if let Err(error) = moqcast_transport::moqt::validate_protocol_offer(
                        request
                            .headers()
                            .get("wt-available-protocols")
                            .map(String::as_str),
                    ) {
                        warn!(%error,"rejecting unsupported WebTransport protocol offer");
                        request.forbidden().await;
                        return;
                    }
                    match request
                        .accept_with_headers([("wt-protocol", "\"moqt-18\"")])
                        .await
                    {
                        Ok(connection) => {
                            info!(remote=%connection.remote_address(),?session,"accepted draft-18 WebTransport session");
                            let result = handle_standard_connection(
                                connection,
                                state,
                                session.token.namespace,
                                session.token.role,
                            )
                            .await;
                            if let Err(error) = result {
                                error!(%error, "connection handler failed");
                            }
                        }
                        Err(error) => warn!(%error, "failed to accept WebTransport request"),
                    }
                }
                Err(error) => warn!(%error, "failed incoming WebTransport session"),
            }
        });
    }
}

fn diagnostic_path(path: &str) -> &str {
    path.split(['?', '#']).next().unwrap_or("")
}

fn log_rejected_session(path: &str, error: &anyhow::Error) {
    warn!(%error, path = diagnostic_path(path), "rejecting WebTransport session");
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{self, Write};
    use std::sync::Mutex;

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
}
