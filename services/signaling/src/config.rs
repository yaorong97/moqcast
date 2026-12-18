use anyhow::{ensure, Context};
use axum::http::HeaderValue;
use moqcast_base::server_config::{self, LoggingConfig};
use reqwest::Url;
use serde::Deserialize;
use std::path::{Path, PathBuf};

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct Config {
    pub(crate) listen: ListenConfig,
    pub(crate) relay: RelayConfig,
    pub(crate) auth: AuthConfig,
    pub(crate) video: VideoConfig,
    /// Persists room revision cursors, without active sessions or tracks.
    #[serde(rename = "registry_path")]
    pub(crate) room_revision_path: Option<PathBuf>,
    pub(crate) logging: LoggingConfig,
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct ListenConfig {
    pub(crate) port: u16,
    /// Includes unauthenticated, handshaking and idle connections.
    pub(crate) max_connections: u32,
}

impl Default for ListenConfig {
    fn default() -> Self {
        Self {
            port: 8080,
            max_connections: 8192,
        }
    }
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RelayConfig {
    /// Public Relay HTTPS address advertised to media clients.
    pub(crate) media_endpoint: String,
    pub(crate) certificate_hash: Option<String>,
    /// Advertise a certificate hash; disable when clients use their trust store.
    pub(crate) certificate_hash_enabled: bool,
    // Accept older deployments while certificate discovery replaces the file input.
    #[serde(rename = "cert_pem")]
    _legacy_cert_pem: Option<serde::de::IgnoredAny>,
    /// Relay management origin and stats URL for pressure and management projections.
    pub(crate) stats_url: String,
    /// Shared secret sent as the x-moqcast-stats-token header.
    pub(crate) stats_token: Option<String>,
}

impl Default for RelayConfig {
    fn default() -> Self {
        Self {
            media_endpoint: "https://127.0.0.1:4443/moq".into(),
            certificate_hash: None,
            certificate_hash_enabled: true,
            _legacy_cert_pem: None,
            stats_url: "http://127.0.0.1:4444/stats".into(),
            stats_token: None,
        }
    }
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct AuthConfig {
    /// Must match auth.media_token_secret on the other server.
    pub(crate) media_token_secret: Option<String>,
    pub(crate) media_token_ttl_seconds: u64,
    /// Trusted gateway credential; never expose it to browsers.
    pub(crate) session_creation_secret: Option<String>,
    /// Enables the read-only management API; keep separate from media credentials.
    pub(crate) admin_secret: Option<String>,
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            media_token_secret: None,
            media_token_ttl_seconds: 3600,
            session_creation_secret: None,
            admin_secret: None,
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct VideoConfig {
    /// Optional publisher video limits, independent of Relay bandwidth limits.
    pub(crate) max_width: Option<u32>,
    pub(crate) max_height: Option<u32>,
    pub(crate) max_fps: Option<u32>,
    pub(crate) max_bitrate_bps: Option<u32>,
}

impl Config {
    pub(crate) fn load(path: &Path) -> anyhow::Result<Self> {
        server_config::load(path, |config: &mut Self, base| {
            anyhow::ensure!(
                config.listen.port > 0,
                "listen.port must be between 1 and 65535"
            );
            anyhow::ensure!(
                config.listen.max_connections > 0,
                "listen.max_connections must be positive"
            );
            anyhow::ensure!(
                config.auth.media_token_ttl_seconds > 0,
                "auth.media_token_ttl_seconds must be positive"
            );
            let endpoint = parse_http_url("relay.media_endpoint", &config.relay.media_endpoint)?;
            ensure!(
                endpoint.scheme() == "https" && endpoint.fragment().is_none(),
                "relay.media_endpoint must be an HTTPS URL without a fragment"
            );
            parse_http_url("relay.stats_url", &config.relay.stats_url)?;
            for (name, secret) in [
                ("auth.admin_secret", config.auth.admin_secret.as_deref()),
                (
                    "auth.session_creation_secret",
                    config.auth.session_creation_secret.as_deref(),
                ),
                ("relay.stats_token", config.relay.stats_token.as_deref()),
            ] {
                if let Some(secret) = secret.filter(|value| !value.trim().is_empty()) {
                    parse_secret_header(name, secret)?;
                }
            }
            if let Some(path) = &mut config.room_revision_path {
                server_config::resolve_path(base, path)?;
            }
            config.logging.resolve_paths(base)?;
            config.logging.validate()?;
            Ok(())
        })
    }
}

pub(crate) fn parse_http_url(name: &str, value: &str) -> anyhow::Result<Url> {
    let url = Url::parse(value).with_context(|| format!("invalid URL for {name}"))?;
    ensure!(
        matches!(url.scheme(), "http" | "https") && url.has_host(),
        "{name} must be an absolute HTTP or HTTPS URL"
    );
    Ok(url)
}

pub(crate) fn parse_secret_header(name: &str, secret: &str) -> anyhow::Result<HeaderValue> {
    let mut header = HeaderValue::from_str(secret)
        .with_context(|| format!("{name} must be a valid HTTP header value"))?;
    header
        .to_str()
        .with_context(|| format!("{name} must be ASCII text"))?;
    header.set_sensitive(true);
    Ok(header)
}

pub(crate) fn validate_optional_secret(
    name: &str,
    secret: Option<String>,
) -> anyhow::Result<Option<String>> {
    let secret = secret.filter(|value| !value.trim().is_empty());
    if let Some(value) = &secret {
        parse_secret_header(name, value)?;
    }
    Ok(secret)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn yaml_boolean_is_explicit() {
        let config: Config =
            server_config::parse_yaml("relay:\n  certificate_hash_enabled: false").unwrap();
        assert!(!config.relay.certificate_hash_enabled);
        assert!(
            server_config::parse_yaml::<Config>("relay:\n  certificate_hash_enabled: null")
                .is_err()
        );
    }

    #[test]
    fn legacy_relay_certificate_path_is_accepted() {
        assert!(
            server_config::parse_yaml::<Config>("relay:\n  cert_pem: /legacy/relay.pem").is_ok()
        );
    }

    #[test]
    fn relay_stats_source_requires_an_absolute_http_url() {
        assert!(parse_http_url("relay.stats_url", "http://relay.test/stats").is_ok());
        for invalid in ["/stats", "file:///stats"] {
            let error = parse_http_url("relay.stats_url", invalid).unwrap_err();
            assert!(error.to_string().contains("relay.stats_url"));
        }
    }

    #[test]
    fn secret_header_rejects_values_the_receiver_cannot_read() {
        assert!(parse_secret_header("relay.stats_token", "valid-token").is_ok());
        for invalid in ["token\nvalue", "token-é"] {
            let error = parse_secret_header("relay.stats_token", invalid).unwrap_err();
            assert!(error.to_string().contains("relay.stats_token"));
            assert!(!error.to_string().contains(invalid));
        }
    }
}
