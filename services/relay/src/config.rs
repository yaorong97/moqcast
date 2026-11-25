use clap::Parser;
use std::{net::SocketAddr, path::PathBuf};
use wtransport::tls::Identity;

#[derive(Debug, Parser)]
#[command(name = "moqcast-relay-node")]
pub(super) struct Args {
    #[arg(long, env = "MOQCAST_RELAY_ADDR", default_value = "127.0.0.1:4443")]
    pub(super) addr: SocketAddr,

    #[arg(
        long,
        env = "MOQCAST_RELAY_STATS_ADDR",
        default_value = "127.0.0.1:4444"
    )]
    pub(super) stats_addr: SocketAddr,

    #[arg(
        long,
        env = "MOQCAST_RELAY_CERT_PEM",
        default_value = ".local/certs/moqcast-relay.cert.pem"
    )]
    pub(super) cert_pem: PathBuf,

    #[arg(
        long,
        env = "MOQCAST_RELAY_KEY_PEM",
        default_value = ".local/certs/moqcast-relay.key.pem"
    )]
    pub(super) key_pem: PathBuf,

    #[arg(
        long,
        env = "MOQCAST_WEB_ORIGIN",
        default_value = "https://127.0.0.1:5173"
    )]
    pub(super) web_origin: String,

    /// Must match `MOQCAST_MEDIA_TOKEN_SECRET` on Signaling. When set, Relay
    /// accepts only signed, non-expired `mct1` tokens.
    #[arg(long, env = "MOQCAST_MEDIA_TOKEN_SECRET")]
    pub(super) media_token_secret: Option<String>,

    /// Optional shared secret required by GET /stats as the
    /// `x-moqcast-stats-token` header. Set this whenever stats listens on a
    /// non-loopback address.
    #[arg(long, env = "MOQCAST_RELAY_STATS_TOKEN")]
    pub(super) stats_token: Option<String>,

    /// Includes unauthenticated, handshaking and idle media connections.
    #[arg(long, env = "MOQCAST_RELAY_MAX_CONNECTIONS", default_value_t = 8192, value_parser = clap::value_parser!(u32).range(1..))]
    pub(super) max_connections: u32,

    #[arg(long, env = "MOQCAST_RELAY_MAX_HANDSHAKES", default_value_t = 128, value_parser = clap::value_parser!(u32).range(1..))]
    pub(super) max_handshakes: u32,

    #[arg(long, env = "MOQCAST_RELAY_HANDSHAKE_TIMEOUT_SECONDS", default_value_t = 15, value_parser = clap::value_parser!(u32).range(1..))]
    pub(super) handshake_timeout_seconds: u32,

    /// Maximum concurrent subscribers accepted by this Relay process.
    #[arg(long, env = "MOQCAST_RELAY_MAX_SUBSCRIBERS", default_value_t = 4_096)]
    pub(super) max_subscribers: usize,

    /// Maximum distinct tracks, aliases and request IDs accepted for one
    /// namespace's PUBLISH session.
    #[arg(
        long,
        env = "MOQCAST_RELAY_MAX_TRACKS_PER_NAMESPACE",
        default_value_t = 32
    )]
    pub(super) max_tracks_per_namespace: usize,

    /// Process-wide cap on distinct tracks held by the relay. When
    /// exceeded, the registry evicts an idle track to make room. The
    /// cache size (`CACHE_BYTES`) and per-track budget are independent.
    /// Mirrors `RelayLimits::default().max_tracks` — duplicated here
    /// because the binary uses the value before the lib is linked.
    #[arg(long, env = "MOQCAST_RELAY_MAX_TRACKS", default_value_t = 256)]
    pub(super) max_tracks: usize,

    /// Maximum distinct FETCH request IDs accepted over one subscription.
    #[arg(
        long,
        env = "MOQCAST_RELAY_MAX_FETCH_REQUESTS_PER_SUBSCRIBER",
        default_value_t = 64
    )]
    pub(super) max_fetch_requests_per_subscriber: usize,
}

impl Args {
    pub(super) fn parse() -> Self {
        <Self as Parser>::parse()
    }
}

pub(super) async fn load_or_generate_identity(
    cert_pem: &PathBuf,
    key_pem: &PathBuf,
) -> anyhow::Result<Identity> {
    if cert_pem.exists() && key_pem.exists() {
        tracing::info!(
            cert = %cert_pem.display(),
            key = %key_pem.display(),
            "loading relay identity"
        );
        return Ok(Identity::load_pemfiles(cert_pem, key_pem).await?);
    }

    if let Some(parent) = cert_pem.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    if let Some(parent) = key_pem.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }

    let identity = Identity::self_signed(["localhost", "127.0.0.1", "::1"])?;
    identity.certificate_chain().store_pemfile(cert_pem).await?;
    identity.private_key().store_secret_pemfile(key_pem).await?;
    tracing::info!(
        cert = %cert_pem.display(),
        key = %key_pem.display(),
        "generated relay self-signed identity"
    );
    Ok(identity)
}
