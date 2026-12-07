//! YAML-only startup configuration for the two server processes.

use anyhow::{ensure, Context, Result};
use clap::Parser;
use serde::{de::DeserializeOwned, Deserialize};
use std::{
    fs,
    path::{Path, PathBuf},
};
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(version, about = "Start the server using a YAML configuration file")]
pub struct ServerArgs {
    /// YAML file to load. Relative paths inside it use the file's directory.
    #[arg(short = 'c', long = "config", value_name = "FILE")]
    pub config: PathBuf,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LoggingConfig {
    /// Tracing filter. Omission uses the service's built-in filter.
    pub filter: Option<String>,
    /// Also write daily log files to this directory; null means stdout only.
    pub directory: Option<PathBuf>,
}

impl LoggingConfig {
    pub fn resolve_paths(&mut self, base: &Path) -> Result<()> {
        if let Some(path) = &mut self.directory {
            resolve_path(base, path)?;
        }
        Ok(())
    }

    pub fn validate(&self) -> Result<()> {
        if let Some(filter) = &self.filter {
            EnvFilter::try_new(filter).context("invalid logging.filter")?;
        }
        Ok(())
    }
}

pub fn parse_yaml<T: DeserializeOwned>(input: &str) -> Result<T> {
    serde_yaml_ng::from_str(input).context("invalid YAML configuration")
}

pub fn load<T: DeserializeOwned>(
    path: &Path,
    validate: impl FnOnce(&mut T, &Path) -> Result<()>,
) -> Result<T> {
    let source = fs::read_to_string(path)
        .with_context(|| format!("cannot read configuration {}", path.display()))?;
    let mut config = parse_yaml(&source)
        .with_context(|| format!("cannot parse configuration {}", path.display()))?;
    let absolute = std::path::absolute(path)?;
    let base = absolute
        .parent()
        .context("configuration has no parent directory")?;
    validate(&mut config, base)
        .with_context(|| format!("invalid configuration {}", path.display()))?;
    Ok(config)
}

pub fn resolve_path(base: &Path, path: &mut PathBuf) -> Result<()> {
    ensure!(
        !path.as_os_str().is_empty(),
        "configured path must not be empty"
    );
    if path.is_relative() {
        *path = base.join(&*path);
    }
    Ok(())
}
