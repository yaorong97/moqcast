use moqcast_core::SessionRole;
use std::sync::Arc;
use tracing::{error, info, warn};
use wtransport::{config::QuicTransportConfig, tls::Sha256DigestFmt, Endpoint, ServerConfig};

#[path = "node/config.rs"]
mod config;
#[path = "node/fanout.rs"]
mod fanout;
#[path = "node/moqt_session.rs"]
mod moqt_session;
#[path = "node/publisher.rs"]
mod publisher;
#[path = "node/state.rs"]
mod state;
#[path = "node/stats.rs"]
mod stats;
#[path = "node/subscriber.rs"]
mod subscriber;
#[path = "node/subscriber_queue.rs"]
mod subscriber_queue;

use config::{init_logging, load_or_generate_identity, Args};
use moqt_session::{establish_moqt_session, SessionParams};
use publisher::handle_publisher;
use state::RelayState;
use stats::run_stats_server;
use subscriber::handle_subscriber;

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
    let state = Arc::new(RelayState::default());
    let media_token_secret = args.media_token_secret.clone();
    tokio::spawn(run_stats_server(
        args.stats_addr,
        args.web_origin.clone(),
        Arc::clone(&state),
    ));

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
                    let session = match SessionParams::parse(
                        request.path(),
                        media_token_secret.as_deref(),
                    ) {
                        Ok(session) => session,
                        Err(error) => {
                            warn!(%error, path = request.path(), "rejecting WebTransport session");
                            return;
                        }
                    };
                    match request.accept().await {
                        Ok(connection) => {
                            info!(remote = %connection.remote_address(), ?session, "accepted WebTransport session");
                            if let Err(error) = handle_connection(connection, state, session).await
                            {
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

async fn handle_connection(
    connection: wtransport::Connection,
    state: Arc<RelayState>,
    session: SessionParams,
) -> anyhow::Result<()> {
    // draft-18 requires each peer to keep one unidirectional control stream
    // open for the whole MOQT session.  Complete this before accepting
    // request or object streams so the incoming uni-stream dispatcher knows
    // its first stream is control rather than a subgroup.
    let control_streams = establish_moqt_session(&connection).await?;
    if matches!(session.token.role, SessionRole::Subscriber) {
        return handle_subscriber(connection, state, session.token.namespace, control_streams)
            .await;
    }

    handle_publisher(connection, state, session.token.namespace, control_streams).await
}

#[cfg(test)]
#[path = "node/tests.rs"]
mod tests;
