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
        default_value = "dev-certs/moqcast-relay.cert.pem"
    )]
    pub(super) cert_pem: PathBuf,

    #[arg(
        long,
        env = "MOQCAST_RELAY_KEY_PEM",
        default_value = "dev-certs/moqcast-relay.key.pem"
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
