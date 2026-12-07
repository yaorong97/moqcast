use std::{
    env, fs,
    io::{self, Write},
    path::{Path, PathBuf},
};
use tracing_subscriber::fmt::writer::MakeWriter;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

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
        match &mut self.file {
            Some(file) => Ok(file),
            slot @ None => {
                let file = fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&self.path)?;
                Ok(slot.insert(file))
            }
        }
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

/// Initializes stdout logging and optional UTC-daily file logging.
///
/// Set `MOQCAST_LOG_DIR` to also write `{service}.log.YYYY-MM-DD` files.
/// `RUST_LOG` overrides `default_filter` when present.
pub fn init_logging(service: &str, default_filter: &str) -> io::Result<()> {
    let filter = env::var("RUST_LOG")
        .ok()
        .filter(|value| EnvFilter::try_new(value).is_ok())
        .unwrap_or_else(|| default_filter.to_owned());
    let log_dir = env::var_os("MOQCAST_LOG_DIR").map(PathBuf::from);
    init_logging_configured(service, &filter, log_dir.as_deref())
}

/// Initializes logging exclusively from explicit configuration, without environment overrides.
pub fn init_logging_configured(
    service: &str,
    filter: &str,
    log_dir: Option<&Path>,
) -> io::Result<()> {
    let env_filter = EnvFilter::try_new(filter)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
    let stdout_layer = tracing_subscriber::fmt::layer();

    if let Some(log_dir) = log_dir {
        fs::create_dir_all(log_dir)?;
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
