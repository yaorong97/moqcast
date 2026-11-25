use clap::Parser;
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

    #[arg(long, env = "MOQCAST_MEDIA_TOKEN_TTL_SECONDS", default_value_t = 3600)]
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
}
