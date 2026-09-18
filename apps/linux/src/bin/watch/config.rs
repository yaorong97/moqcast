use anyhow::{bail, Context, Result};
use clap::Parser;
use moqcast_client::{ensure_supported_audio_codec, ensure_supported_video_codec};
use serde::Deserialize;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

const DEFAULT_CONFIG_PATH: &str = "apps/linux/config/watch.toml";

#[derive(Debug, Parser)]
#[command(name = "moqcast-linux-watch")]
pub(crate) struct Args {
    #[arg(long, default_value = DEFAULT_CONFIG_PATH)]
    pub(crate) config: PathBuf,
}

#[derive(Debug, Deserialize)]
pub(crate) struct WatchConfig {
    pub(crate) session: SessionConfig,
    pub(crate) video: VideoWatchConfig,
    #[serde(default)]
    pub(crate) audio: Option<AudioWatchConfig>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct SessionConfig {
    pub(crate) signaling_url: String,
    pub(crate) tenant_id: String,
    pub(crate) room_id: String,
    pub(crate) user_id: String,
    pub(crate) publisher_id: String,
    #[serde(default)]
    pub(crate) insecure: bool,
}

#[derive(Debug, Deserialize)]
pub(crate) struct VideoWatchConfig {
    #[serde(default = "default_video_enabled")]
    pub(crate) enabled: bool,
    #[serde(default = "default_video_track")]
    pub(crate) track: String,
    #[serde(default = "default_video_codec")]
    pub(crate) codec: String,
    #[serde(default = "default_video_width")]
    pub(crate) width: u32,
    #[serde(default = "default_video_height")]
    pub(crate) height: u32,
    #[serde(default = "default_video_fps")]
    pub(crate) fps: u32,
    #[serde(default = "default_video_bitrate_bps")]
    pub(crate) bitrate_bps: u32,
    #[serde(default)]
    pub(crate) decoder_factory: Option<String>,
    #[serde(default)]
    pub(crate) decoder_properties: BTreeMap<String, toml::Value>,
    #[serde(default = "default_video_sink")]
    pub(crate) sink: ElementNodeConfig,
}

#[derive(Debug, Deserialize)]
pub(crate) struct AudioWatchConfig {
    #[serde(default = "default_audio_enabled")]
    pub(crate) enabled: bool,
    #[serde(default = "default_audio_track")]
    pub(crate) track: String,
    #[serde(default = "default_audio_codec")]
    pub(crate) codec: String,
    #[serde(default)]
    pub(crate) decoder_factory: Option<String>,
    #[serde(default)]
    pub(crate) decoder_properties: BTreeMap<String, toml::Value>,
    #[serde(default = "default_audio_sink")]
    pub(crate) sink: ElementNodeConfig,
}

#[derive(Clone, Debug, Deserialize)]
pub(crate) struct ElementNodeConfig {
    pub(crate) factory: String,
    #[serde(default)]
    pub(crate) properties: BTreeMap<String, toml::Value>,
}

fn default_video_enabled() -> bool {
    true
}

fn default_audio_enabled() -> bool {
    true
}

fn default_video_track() -> String {
    "camera/main/video".to_string()
}

fn default_audio_track() -> String {
    "microphone/main/audio".to_string()
}

fn default_video_codec() -> String {
    "vp8".to_string()
}

fn default_video_width() -> u32 {
    1280
}

fn default_video_height() -> u32 {
    720
}

fn default_video_fps() -> u32 {
    30
}

fn default_video_bitrate_bps() -> u32 {
    1_000_000
}

fn default_audio_codec() -> String {
    "opus".to_string()
}

fn default_video_sink() -> ElementNodeConfig {
    ElementNodeConfig {
        factory: "autovideosink".to_string(),
        properties: BTreeMap::new(),
    }
}

fn default_audio_sink() -> ElementNodeConfig {
    ElementNodeConfig {
        factory: "autoaudiosink".to_string(),
        properties: BTreeMap::new(),
    }
}

pub(crate) fn load_config(path: &Path) -> Result<WatchConfig> {
    let raw = fs::read_to_string(path)
        .with_context(|| format!("read watch config {}", path.display()))?;
    let config: WatchConfig =
        toml::from_str(&raw).with_context(|| format!("parse TOML {}", path.display()))?;
    validate_config(&config)?;
    Ok(config)
}

fn validate_config(config: &WatchConfig) -> Result<()> {
    if config.session.publisher_id.trim().is_empty() {
        bail!("session.publisher_id must not be empty");
    }
    if !config.video.enabled {
        bail!("video.enabled must be true");
    }
    if config.video.track.trim().is_empty() {
        bail!("video.track must not be empty");
    }
    ensure_supported_video_codec(&config.video.codec)?;

    if let Some(audio) = config.audio.as_ref().filter(|audio| audio.enabled) {
        if audio.track.trim().is_empty() {
            bail!("audio.track must not be empty");
        }
        ensure_supported_audio_codec(&audio.codec)?;
    }
    Ok(())
}
