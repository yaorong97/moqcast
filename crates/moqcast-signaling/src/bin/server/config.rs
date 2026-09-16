use clap::Parser;
use std::{
    env, fs,
    io::{self, Write},
    net::SocketAddr,
    path::PathBuf,
};
use tracing_subscriber::fmt::writer::MakeWriter;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

#[derive(Debug, Parser)]
#[command(name = "moqcast-signaling-server")]
pub(super) struct Args {
    #[arg(long, env = "MOQCAST_SIGNALING_ADDR", default_value = "127.0.0.1:8080")]
    pub(super) addr: SocketAddr,

    #[arg(
        long,
        env = "MOQCAST_MEDIA_ENDPOINT",
        default_value = "https://127.0.0.1:4443/moq"
    )]
    pub(super) media_endpoint: String,

    #[arg(long, env = "MOQCAST_MEDIA_CERTIFICATE_HASH")]
    pub(super) media_certificate_hash: Option<String>,

    #[arg(
        long,
        env = "MOQCAST_MEDIA_CERT_PEM",
        default_value = "dev-certs/moqcast-relay.cert.pem"
    )]
    pub(super) media_cert_pem: PathBuf,

    #[arg(long, env = "MOQCAST_MEDIA_TOKEN_SECRET")]
    pub(super) media_token_secret: Option<String>,

    #[arg(long, env = "MOQCAST_MEDIA_TOKEN_TTL_SECONDS", default_value_t = 3600)]
    pub(super) media_token_ttl_seconds: u64,

    /// Enables trusted-gateway identity enforcement for POST /v1/session.
    /// The gateway supplies this value as a Bearer token plus the authenticated
    /// tenant and user headers; browsers must never receive this secret.
    #[arg(long, env = "MOQCAST_SESSION_CREATION_SECRET")]
    pub(super) session_creation_secret: Option<String>,

    /// Enables the read-only management API. This secret is distinct from
    /// media/session credentials and must only be held by administrators.
    #[arg(long, env = "MOQCAST_ADMIN_SECRET")]
    pub(super) admin_secret: Option<String>,

    #[arg(
        long,
        env = "MOQCAST_RELAY_STATS_URL",
        default_value = "http://127.0.0.1:4444/stats"
    )]
    pub(super) relay_stats_url: String,

    /// Enables control-plane polling of Relay queue pressure. The poller
    /// consumes the same read-only stats shape as the management API, but it
    /// does not require the admin UI or admin secret to be enabled.
    #[arg(long, env = "MOQCAST_RELAY_PRESSURE_URL")]
    pub(super) relay_pressure_url: Option<String>,

    /// Optional maximum dimensions and encoder rate offered to publisher
    /// sessions. These are control-plane limits, not Relay bandwidth limits.
    #[arg(long, env = "MOQCAST_MAX_VIDEO_WIDTH")]
    pub(super) max_video_width: Option<u32>,

    #[arg(long, env = "MOQCAST_MAX_VIDEO_HEIGHT")]
    pub(super) max_video_height: Option<u32>,

    #[arg(long, env = "MOQCAST_MAX_VIDEO_FPS")]
    pub(super) max_video_fps: Option<u32>,

    #[arg(long, env = "MOQCAST_MAX_VIDEO_BITRATE_BPS")]
    pub(super) max_video_bitrate_bps: Option<u32>,

    /// Optional JSON snapshot for the room and track catalog. Active sessions
    /// are deliberately not restored because their WebSocket connections no
    /// longer exist after a process restart.
    #[arg(long, env = "MOQCAST_REGISTRY_PATH")]
    pub(super) registry_path: Option<PathBuf>,

    #[arg(
        long,
        env = "MOQCAST_WEB_ORIGIN",
        default_value = "https://127.0.0.1:5173"
    )]
    pub(super) web_origin: String,

    #[arg(
        long,
        env = "MOQCAST_ADMIN_ORIGIN",
        default_value = "http://127.0.0.1:5174"
    )]
    pub(super) admin_origin: String,
}

impl Args {
    pub(super) fn parse() -> Self {
        <Self as Parser>::parse()
    }
}

#[derive(Clone)]
struct DailyLogMakeWriter {
    dir: PathBuf,
    service: String,
}

struct DailyLogWriter {
    path: PathBuf,
    file: Option<fs::File>,
}

impl DailyLogMakeWriter {
    fn new(dir: PathBuf, service: &str) -> Self {
        Self {
            dir,
            service: service.to_owned(),
        }
    }
}

impl<'a> MakeWriter<'a> for DailyLogMakeWriter {
    type Writer = DailyLogWriter;

    fn make_writer(&'a self) -> Self::Writer {
        let date = time::OffsetDateTime::now_utc().date();
        let file_name = format!(
            "{}.log.{:04}-{:02}-{:02}",
            self.service,
            date.year(),
            u8::from(date.month()),
            date.day()
        );
        DailyLogWriter {
            path: self.dir.join(file_name),
            file: None,
        }
    }
}

impl DailyLogWriter {
    fn file(&mut self) -> io::Result<&mut fs::File> {
        if self.file.is_none() {
            self.file = Some(
                fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&self.path)?,
            );
        }
        Ok(self.file.as_mut().expect("daily log file is initialized"))
    }
}

impl Write for DailyLogWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.file()?.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file()?.flush()
    }
}

pub(super) fn init_logging(service: &str, default_filter: &str) -> anyhow::Result<()> {
    let env_filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(default_filter));
    let stdout_layer = tracing_subscriber::fmt::layer();

    if let Some(log_dir) = env::var_os("MOQCAST_LOG_DIR") {
        fs::create_dir_all(&log_dir)?;
        let file_writer = DailyLogMakeWriter::new(PathBuf::from(log_dir), service);
        let file_layer = tracing_subscriber::fmt::layer()
            .with_ansi(false)
            .with_writer(file_writer);

        tracing_subscriber::registry()
            .with(env_filter)
            .with(stdout_layer)
            .with(file_layer)
            .init();
    } else {
        tracing_subscriber::registry()
            .with(env_filter)
            .with(stdout_layer)
            .init();
    }

    Ok(())
}
