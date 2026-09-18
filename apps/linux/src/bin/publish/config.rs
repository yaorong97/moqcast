use anyhow::{anyhow, bail, Context, Result};
use clap::Parser;
use moqcast_client::{
    ensure_supported_audio_codec, ensure_supported_video_codec, VideoDeltaTransportMode,
};
use moqcast_core::MediaRateControlMode;
use serde::Deserialize;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

const DEFAULT_CONFIG_PATH: &str = "apps/linux/config/publish.toml";

#[derive(Debug, Parser)]
#[command(name = "moqcast-linux-publish")]
pub(crate) struct Args {
    #[arg(long, default_value = DEFAULT_CONFIG_PATH)]
    pub(crate) config: PathBuf,
}

#[derive(Debug, Deserialize)]
pub(crate) struct PublishConfig {
    pub(crate) session: SessionConfig,
    #[serde(default)]
    pub(crate) transport: TransportConfig,
    #[serde(default)]
    pub(crate) rate_control: RateControlConfig,
    pub(crate) video: VideoPublishConfig,
    #[serde(default)]
    pub(crate) audio: Option<AudioPublishConfig>,
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct TransportConfig {
    #[serde(default)]
    pub(crate) video_delta_mode: VideoDeltaTransportModeConfig,
}

#[derive(Debug, Deserialize)]
pub(crate) struct RateControlConfig {
    #[serde(default)]
    pub(crate) mode: MediaRateControlMode,
}

impl Default for RateControlConfig {
    fn default() -> Self {
        Self {
            mode: MediaRateControlMode::Shadow,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum VideoDeltaTransportModeConfig {
    #[default]
    StreamFirst,
    DatagramFirst,
}

impl From<VideoDeltaTransportModeConfig> for VideoDeltaTransportMode {
    fn from(value: VideoDeltaTransportModeConfig) -> Self {
        match value {
            VideoDeltaTransportModeConfig::StreamFirst => VideoDeltaTransportMode::StreamFirst,
            VideoDeltaTransportModeConfig::DatagramFirst => VideoDeltaTransportMode::DatagramFirst,
        }
    }
}

#[derive(Debug, Deserialize)]
pub(crate) struct SessionConfig {
    pub(crate) signaling_url: String,
    pub(crate) tenant_id: String,
    pub(crate) room_id: String,
    pub(crate) user_id: String,
    #[serde(default)]
    pub(crate) insecure: bool,
}

#[derive(Debug, Deserialize)]
pub(crate) struct VideoPublishConfig {
    #[serde(default = "default_video_track")]
    pub(crate) track: String,
    pub(crate) source: ElementNodeConfig,
    pub(crate) encoding: VideoEncodingConfig,
}

#[derive(Debug, Deserialize)]
pub(crate) struct AudioPublishConfig {
    #[serde(default = "default_audio_enabled")]
    pub(crate) enabled: bool,
    #[serde(default = "default_audio_track")]
    pub(crate) track: String,
    pub(crate) source: Option<ElementNodeConfig>,
    pub(crate) encoding: Option<AudioEncodingConfig>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct ElementNodeConfig {
    pub(crate) factory: String,
    #[serde(default)]
    pub(crate) properties: BTreeMap<String, toml::Value>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct VideoEncodingConfig {
    pub(crate) codec: String,
    pub(crate) width: u32,
    pub(crate) height: u32,
    pub(crate) fps: u32,
    pub(crate) bitrate_bps: u32,
    #[serde(default)]
    pub(crate) encoder_factory: Option<String>,
    #[serde(default)]
    pub(crate) encoder_properties: BTreeMap<String, toml::Value>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct AudioEncodingConfig {
    pub(crate) codec: String,
    pub(crate) sample_rate: u32,
    pub(crate) channels: u8,
    pub(crate) bitrate_bps: u32,
    pub(crate) frame_duration_ms: u32,
    #[serde(default)]
    pub(crate) encoder_factory: Option<String>,
    #[serde(default)]
    pub(crate) encoder_properties: BTreeMap<String, toml::Value>,
}

fn default_video_track() -> String {
    "camera/main/video".to_string()
}

fn default_audio_track() -> String {
    "microphone/main/audio".to_string()
}

fn default_audio_enabled() -> bool {
    true
}

pub(crate) fn load_config(path: &Path) -> Result<PublishConfig> {
    let raw = fs::read_to_string(path)
        .with_context(|| format!("read publish config {}", path.display()))?;
    let config: PublishConfig =
        toml::from_str(&raw).with_context(|| format!("parse TOML {}", path.display()))?;
    validate_config(&config)?;
    Ok(config)
}

fn validate_config(config: &PublishConfig) -> Result<()> {
    if config.video.track.trim().is_empty() {
        bail!("video.track must not be empty");
    }
    if config.video.encoding.width == 0 || config.video.encoding.height == 0 {
        bail!("video.encoding width and height must be greater than zero");
    }
    if config.video.encoding.fps == 0 {
        bail!("video.encoding.fps must be greater than zero");
    }
    if config.video.encoding.bitrate_bps == 0 {
        bail!("video.encoding.bitrate_bps must be greater than zero");
    }
    ensure_supported_video_codec(&config.video.encoding.codec)?;

    if let Some(audio) = enabled_audio(config)? {
        if audio.track.trim().is_empty() {
            bail!("audio.track must not be empty");
        }
        let encoding = audio
            .encoding
            .as_ref()
            .ok_or_else(|| anyhow!("audio.encoding is required when audio is enabled"))?;
        if encoding.sample_rate == 0 {
            bail!("audio.encoding.sample_rate must be greater than zero");
        }
        if encoding.channels == 0 {
            bail!("audio.encoding.channels must be greater than zero");
        }
        if encoding.frame_duration_ms == 0 {
            bail!("audio.encoding.frame_duration_ms must be greater than zero");
        }
        if encoding.sample_rate > u16::MAX as u32 {
            bail!("audio.encoding.sample_rate must fit into 16 bits for MCA1");
        }
        ensure_supported_audio_codec(&encoding.codec)?;
    }
    Ok(())
}

fn enabled_audio(config: &PublishConfig) -> Result<Option<&AudioPublishConfig>> {
    match config.audio.as_ref() {
        Some(audio) if audio.enabled => {
            if audio.source.is_none() {
                bail!("audio.source is required when audio.enabled=true");
            }
            if audio.encoding.is_none() {
                bail!("audio.encoding is required when audio.enabled=true");
            }
            Ok(Some(audio))
        }
        _ => Ok(None),
    }
}
