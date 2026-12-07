use anyhow::Context;
use axum::http::HeaderValue;
use moqcast_base::server_config::{self, LoggingConfig};
use serde::Deserialize;
use std::path::{Path, PathBuf};
use wtransport::tls::Identity;

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct Config {
    pub(super) listen: ListenConfig,
    pub(super) tls: TlsConfig,
    pub(super) auth: AuthConfig,
    pub(super) limits: LimitsConfig,
    pub(super) logging: LoggingConfig,
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct ListenConfig {
    /// QUIC/UDP media listener, bound to all IPv4 interfaces.
    pub(super) media_port: u16,
    /// HTTP stats and forwarding listener, bound to all IPv4 interfaces.
    pub(super) stats_port: u16,
}

impl Default for ListenConfig {
    fn default() -> Self {
        Self {
            media_port: 4443,
            stats_port: 4444,
        }
    }
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct TlsConfig {
    pub(super) cert_pem: PathBuf,
    pub(super) key_pem: PathBuf,
}

impl Default for TlsConfig {
    fn default() -> Self {
        Self {
            cert_pem: ".local/certs/moqcast-relay.cert.pem".into(),
            key_pem: ".local/certs/moqcast-relay.key.pem".into(),
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct AuthConfig {
    /// Must match auth.media_token_secret on the other server.
    pub(super) media_token_secret: Option<String>,
    /// Shared secret sent as the x-moqcast-stats-token header.
    pub(super) stats_token: Option<String>,
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct LimitsConfig {
    /// Includes unauthenticated, handshaking and idle connections.
    pub(super) max_connections: u32,
    pub(super) max_handshakes: u32,
    pub(super) handshake_timeout_seconds: u32,
    /// Maximum concurrent subscribers accepted by this Relay process.
    pub(super) max_subscribers: usize,
    /// Maximum distinct tracks, aliases and request IDs per PUBLISH session.
    pub(super) max_tracks_per_namespace: usize,
    /// Process-wide cap on tracks; mirrors RelayLimits::default().max_tracks.
    pub(super) max_tracks: usize,
    /// Maximum distinct FETCH request IDs per subscription.
    pub(super) max_fetch_requests_per_subscriber: usize,
}

impl Default for LimitsConfig {
    fn default() -> Self {
        Self {
            max_connections: 8192,
            max_handshakes: 128,
            handshake_timeout_seconds: 15,
            max_subscribers: 4096,
            max_tracks_per_namespace: 32,
            max_tracks: 256,
            max_fetch_requests_per_subscriber: 64,
        }
    }
}

impl Config {
    pub(super) fn load(path: &Path) -> anyhow::Result<Self> {
        server_config::load(path, |config: &mut Self, base| {
            anyhow::ensure!(
                config.listen.media_port > 0,
                "listen.media_port must be between 1 and 65535"
            );
            anyhow::ensure!(
                config.listen.stats_port > 0,
                "listen.stats_port must be between 1 and 65535"
            );
            anyhow::ensure!(
                config.limits.max_connections > 0,
                "limits.max_connections must be positive"
            );
            anyhow::ensure!(
                config.limits.max_handshakes > 0,
                "limits.max_handshakes must be positive"
            );
            anyhow::ensure!(
                config.limits.handshake_timeout_seconds > 0,
                "limits.handshake_timeout_seconds must be positive"
            );
            let token = config
                .auth
                .stats_token
                .as_deref()
                .filter(|value| !value.trim().is_empty());
            anyhow::ensure!(token.is_some(), "auth.stats_token is required");
            if let Some(token) = token {
                let header =
                    HeaderValue::from_str(token).context("invalid auth.stats_token header")?;
                header
                    .to_str()
                    .context("auth.stats_token must be ASCII text")?;
            }
            server_config::resolve_path(base, &mut config.tls.cert_pem)?;
            server_config::resolve_path(base, &mut config.tls.key_pem)?;
            config.logging.resolve_paths(base)?;
            config.logging.validate()?;
            Ok(())
        })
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
