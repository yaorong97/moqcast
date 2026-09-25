use clap::Parser;
use std::{
    env, fs,
    io::{self, Write},
    net::SocketAddr,
    path::PathBuf,
};
use tracing_subscriber::fmt::writer::MakeWriter;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};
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
