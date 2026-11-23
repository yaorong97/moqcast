//! TOML configuration shared by the publish and watch applications.

use anyhow::{anyhow, bail, Context, Result};
use moqcast_client::{
    ensure_supported_audio_codec, ensure_supported_video_codec, VideoDeltaTransportMode,
};
use moqcast_core::MediaRateControlMode;
use serde::{de::DeserializeOwned, Deserialize};
use std::{collections::BTreeMap, fs, path::Path};

#[derive(Debug, Deserialize)]
pub struct SessionConfig {
    pub signaling_url: String,
    pub tenant_id: String,
    pub room_id: String,
    pub user_id: String,
    #[serde(default)]
    pub insecure: bool,
}

impl SessionConfig {
    pub fn client(&self) -> Result<moqcast_client::NativeClient> {
        let signaling_url =
            reqwest::Url::parse(&self.signaling_url).context("invalid session.signaling_url")?;
        let mut config = moqcast_client::NativeClientConfig::new(signaling_url);
        config.allow_insecure_certificate = self.insecure;
        Ok(moqcast_client::NativeClient::new(config))
    }
}

#[derive(Clone, Debug, Deserialize)]
pub struct ElementNodeConfig {
    pub factory: String,
    #[serde(default)]
    pub properties: BTreeMap<String, toml::Value>,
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

/// Decode a file before running the corresponding role validation.
fn load_toml<T: DeserializeOwned>(path: &Path, role: &str) -> Result<T> {
    let raw = fs::read_to_string(path)
        .with_context(|| format!("read {role} config {}", path.display()))?;
    toml::from_str(&raw).with_context(|| format!("parse TOML {}", path.display()))
}

#[derive(Debug, Deserialize)]
pub struct PublishConfig {
    pub session: SessionConfig,
    #[serde(default)]
    pub transport: TransportConfig,
    #[serde(default)]
    pub rate_control: RateControlConfig,
    pub video: VideoPublishConfig,
    #[serde(default)]
    pub audio: Option<AudioPublishConfig>,
}

#[derive(Debug, Default, Deserialize)]
pub struct TransportConfig {
    #[serde(default)]
    pub video_delta_mode: VideoDeltaTransportModeConfig,
}

#[derive(Debug, Deserialize)]
pub struct RateControlConfig {
    #[serde(default)]
    pub mode: MediaRateControlMode,
}

impl Default for RateControlConfig {
    fn default() -> Self {
        Self {
            mode: MediaRateControlMode::Enforced,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VideoDeltaTransportModeConfig {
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
pub struct VideoPublishConfig {
    #[serde(default = "default_video_track")]
    pub track: String,
    pub source: ElementNodeConfig,
    pub encoding: VideoEncodingConfig,
}

#[derive(Debug, Deserialize)]
pub struct AudioPublishConfig {
    #[serde(default = "default_audio_enabled")]
    pub enabled: bool,
    #[serde(default = "default_audio_track")]
    pub track: String,
    pub source: Option<ElementNodeConfig>,
    pub encoding: Option<AudioEncodingConfig>,
}

impl AudioPublishConfig {
    pub fn required_encoding(&self) -> Result<&AudioEncodingConfig> {
        self.encoding
            .as_ref()
            .ok_or_else(|| anyhow!("audio.encoding is required when audio.enabled=true"))
    }
}

#[derive(Debug, Deserialize)]
pub struct VideoEncodingConfig {
    pub codec: String,
    pub width: u32,
    pub height: u32,
    pub fps: u32,
    pub bitrate_bps: u32,
    #[serde(default)]
    pub encoder_factory: Option<String>,
    #[serde(default)]
    pub encoder_properties: BTreeMap<String, toml::Value>,
}

#[derive(Debug, Deserialize)]
pub struct AudioEncodingConfig {
    pub codec: String,
    pub sample_rate: u32,
    pub channels: u8,
    pub bitrate_bps: u32,
    pub frame_duration_ms: u32,
    #[serde(default)]
    pub encoder_factory: Option<String>,
    #[serde(default)]
    pub encoder_properties: BTreeMap<String, toml::Value>,
}

pub fn load_publish_config(path: &Path) -> Result<PublishConfig> {
    let config: PublishConfig = load_toml(path, "publish")?;
    validate_publish_config(&config)?;
    Ok(config)
}

fn validate_publish_config(config: &PublishConfig) -> Result<()> {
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
        let encoding = audio.required_encoding()?;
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

pub fn enabled_audio(config: &PublishConfig) -> Result<Option<&AudioPublishConfig>> {
    match config.audio.as_ref() {
        Some(audio) if audio.enabled => {
            if audio.source.is_none() {
                bail!("audio.source is required when audio.enabled=true");
            }
            audio.required_encoding()?;
            Ok(Some(audio))
        }
        _ => Ok(None),
    }
}

#[derive(Debug, Deserialize)]
pub struct WatchConfig {
    pub session: WatchSessionConfig,
    pub video: VideoWatchConfig,
    #[serde(default)]
    pub audio: Option<AudioWatchConfig>,
}

#[derive(Debug, Deserialize)]
pub struct WatchSessionConfig {
    #[serde(flatten)]
    pub common: SessionConfig,
    pub publisher_id: String,
}

#[derive(Debug, Deserialize)]
pub struct VideoWatchConfig {
    #[serde(default = "default_video_enabled")]
    pub enabled: bool,
    #[serde(default = "default_video_track")]
    pub track: String,
    #[serde(default = "default_video_codec")]
    pub codec: String,
    #[serde(default)]
    pub decoder_factory: Option<String>,
    #[serde(default)]
    pub decoder_properties: BTreeMap<String, toml::Value>,
    #[serde(default = "default_video_sink")]
    pub sink: ElementNodeConfig,
}

#[derive(Debug, Deserialize)]
pub struct AudioWatchConfig {
    #[serde(default = "default_audio_enabled")]
    pub enabled: bool,
    #[serde(default = "default_audio_track")]
    pub track: String,
    #[serde(default = "default_audio_codec")]
    pub codec: String,
    #[serde(default)]
    pub decoder_factory: Option<String>,
    #[serde(default)]
    pub decoder_properties: BTreeMap<String, toml::Value>,
    #[serde(default = "default_audio_sink")]
    pub sink: ElementNodeConfig,
}

fn default_video_enabled() -> bool {
    true
}

fn default_video_codec() -> String {
    "h264".to_string()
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

pub fn load_watch_config(path: &Path) -> Result<WatchConfig> {
    let config: WatchConfig = load_toml(path, "watch")?;
    validate_watch_config(&config)?;
    Ok(config)
}

fn validate_watch_config(config: &WatchConfig) -> Result<()> {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn publish_validation_still_requires_enabled_audio_source_and_valid_encoding() {
        let mut config: PublishConfig =
            toml::from_str(include_str!("../config/publish.toml")).unwrap();
        validate_publish_config(&config).unwrap();
        config.audio.as_mut().unwrap().source = None;
        assert_eq!(
            validate_publish_config(&config).unwrap_err().to_string(),
            "audio.source is required when audio.enabled=true"
        );
        config.audio.as_mut().unwrap().enabled = false;
        validate_publish_config(&config).unwrap();
        config.video.encoding.fps = 0;
        assert_eq!(
            validate_publish_config(&config).unwrap_err().to_string(),
            "video.encoding.fps must be greater than zero"
        );
    }

    #[test]
    fn watch_validation_still_requires_publisher_and_enabled_video() {
        let mut config: WatchConfig = toml::from_str(include_str!("../config/watch.toml")).unwrap();
        validate_watch_config(&config).unwrap();
        config.video.enabled = false;
        assert_eq!(
            validate_watch_config(&config).unwrap_err().to_string(),
            "video.enabled must be true"
        );
        config.video.enabled = true;
        config.session.publisher_id = " ".into();
        assert_eq!(
            validate_watch_config(&config).unwrap_err().to_string(),
            "session.publisher_id must not be empty"
        );
    }
}
