use anyhow::{ensure, Context};
use axum::http::HeaderValue;
use clap::Parser;
use reqwest::Url;
use std::{net::SocketAddr, path::PathBuf};

#[derive(Debug, Parser)]
#[command(name = "moqcast-signaling-server")]
pub(crate) struct Args {
    #[arg(long, env = "MOQCAST_SIGNALING_ADDR", default_value = "127.0.0.1:8080")]
    pub(crate) addr: SocketAddr,

    /// Includes HTTP requests and upgraded WebSocket connections.
    #[arg(long, env = "MOQCAST_SIGNALING_MAX_CONNECTIONS", default_value_t = 8192, value_parser = clap::value_parser!(u32).range(1..))]
    pub(crate) max_connections: u32,

    #[arg(
        long,
        env = "MOQCAST_MEDIA_ENDPOINT",
        default_value = "https://127.0.0.1:4443/moq"
    )]
    pub(crate) media_endpoint: String,

    #[arg(long, env = "MOQCAST_MEDIA_CERTIFICATE_HASH")]
    pub(crate) media_certificate_hash: Option<String>,

    /// Advertise a certificate hash to WebTransport clients. Disable only
    /// when clients validate the Relay certificate using their trust store.
    #[arg(long, env = "MOQCAST_MEDIA_CERTIFICATE_HASH_ENABLED", default_value_t = true, action = clap::ArgAction::Set)]
    pub(crate) media_certificate_hash_enabled: bool,

    #[arg(
        long,
        env = "MOQCAST_MEDIA_CERT_PEM",
        default_value = ".local/certs/moqcast-relay.cert.pem"
    )]
    pub(crate) media_cert_pem: PathBuf,

    #[arg(long, env = "MOQCAST_MEDIA_TOKEN_SECRET")]
    pub(crate) media_token_secret: Option<String>,

    #[arg(long, env = "MOQCAST_MEDIA_TOKEN_TTL_SECONDS", default_value_t = 3600, value_parser = clap::value_parser!(u64).range(1..))]
    pub(crate) media_token_ttl_seconds: u64,

    /// Enables trusted-gateway identity enforcement for POST /v1/session.
    /// The gateway supplies this value as a Bearer token plus the authenticated
    /// tenant and user headers; browsers must never receive this secret.
    #[arg(long, env = "MOQCAST_SESSION_CREATION_SECRET")]
    pub(crate) session_creation_secret: Option<String>,

    /// Enables the read-only management API. This secret is distinct from
    /// media/session credentials and must only be held by administrators.
    #[arg(long, env = "MOQCAST_ADMIN_SECRET")]
    pub(crate) admin_secret: Option<String>,

    #[arg(
        long,
        env = "MOQCAST_RELAY_STATS_URL",
        default_value = "http://127.0.0.1:4444/stats"
    )]
    pub(crate) relay_stats_url: String,

    /// Optional shared secret sent to Relay as `x-moqcast-stats-token`.
    #[arg(long, env = "MOQCAST_RELAY_STATS_TOKEN")]
    pub(crate) relay_stats_token: Option<String>,

    /// Enables Relay queue-pressure control and overrides the shared stats URL.
    /// The management API and pressure controller consume the same cached
    /// snapshots when both are enabled.
    #[arg(long, env = "MOQCAST_RELAY_PRESSURE_URL")]
    pub(crate) relay_pressure_url: Option<String>,

    /// Optional maximum dimensions and encoder rate offered to publisher
    /// sessions. These are control-plane limits, not Relay bandwidth limits.
    #[arg(long, env = "MOQCAST_MAX_VIDEO_WIDTH")]
    pub(crate) max_video_width: Option<u32>,

    #[arg(long, env = "MOQCAST_MAX_VIDEO_HEIGHT")]
    pub(crate) max_video_height: Option<u32>,

    #[arg(long, env = "MOQCAST_MAX_VIDEO_FPS")]
    pub(crate) max_video_fps: Option<u32>,

    #[arg(long, env = "MOQCAST_MAX_VIDEO_BITRATE_BPS")]
    pub(crate) max_video_bitrate_bps: Option<u32>,

    /// Optional JSON snapshot for room revision cursors. Active sessions and
    /// tracks are deliberately not restored after a process restart.
    #[arg(long = "registry-path", env = "MOQCAST_REGISTRY_PATH")]
    pub(crate) room_revision_path: Option<PathBuf>,

    #[arg(
        long,
        env = "MOQCAST_WEB_ORIGIN",
        default_value = "https://127.0.0.1:5173"
    )]
    pub(crate) web_origin: String,

    #[arg(
        long,
        env = "MOQCAST_ADMIN_ORIGIN",
        default_value = "http://127.0.0.1:5174"
    )]
    pub(crate) admin_origin: String,
}

impl Args {
    pub(crate) fn parse() -> Self {
        <Self as Parser>::parse()
    }
}

pub(crate) fn parse_cors_origin(name: &str, origin: &str) -> anyhow::Result<HeaderValue> {
    let origin = HeaderValue::from_str(origin)
        .with_context(|| format!("{name} must be a valid HTTP header value"))?;
    ensure!(
        origin != "*",
        "{name} must specify an origin instead of '*'"
    );
    Ok(origin)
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
    fn trust_store_mode_requires_an_explicit_boolean() {
        let args = <Args as Parser>::try_parse_from([
            "signaling",
            "--media-certificate-hash-enabled",
            "false",
        ])
        .unwrap();
        assert!(!args.media_certificate_hash_enabled);
        let args = <Args as Parser>::try_parse_from([
            "signaling",
            "--media-certificate-hash-enabled",
            "true",
        ])
        .unwrap();
        assert!(args.media_certificate_hash_enabled);
        assert!(<Args as Parser>::try_parse_from([
            "signaling",
            "--media-certificate-hash-enabled"
        ])
        .is_err());
    }

    #[test]
    fn cors_origins_reject_a_wildcard_and_invalid_header_values() {
        assert!(parse_cors_origin("MOQCAST_WEB_ORIGIN", "https://example.test").is_ok());
        for invalid in ["*", "https://example.test\n"] {
            let error = parse_cors_origin("MOQCAST_WEB_ORIGIN", invalid).unwrap_err();
            assert!(error.to_string().contains("MOQCAST_WEB_ORIGIN"));
        }
    }

    #[test]
    fn relay_stats_url_requires_an_absolute_http_url() {
        assert!(parse_http_url("MOQCAST_RELAY_STATS_URL", "http://relay.test/stats").is_ok());
        for invalid in ["/stats", "file:///stats"] {
            let error = parse_http_url("MOQCAST_RELAY_STATS_URL", invalid).unwrap_err();
            assert!(error.to_string().contains("MOQCAST_RELAY_STATS_URL"));
        }
    }

    #[test]
    fn secret_header_rejects_values_the_receiver_cannot_read() {
        assert!(parse_secret_header("MOQCAST_RELAY_STATS_TOKEN", "valid-token").is_ok());
        for invalid in ["token\nvalue", "token-é"] {
            let error = parse_secret_header("MOQCAST_RELAY_STATS_TOKEN", invalid).unwrap_err();
            assert!(error.to_string().contains("MOQCAST_RELAY_STATS_TOKEN"));
            assert!(!error.to_string().contains(invalid));
        }
    }

    #[test]
    fn media_token_ttl_requires_a_positive_value() {
        for (ttl, valid) in [("0", false), ("1", true)] {
            let parsed =
                <Args as Parser>::try_parse_from(["signaling", "--media-token-ttl-seconds", ttl]);
            assert_eq!(parsed.is_ok(), valid);
        }
    }
}
