//! GStreamer video and audio encoder discovery and configuration for the publisher.

use anyhow::{anyhow, bail, Context, Result};
use gstreamer as gst;
use gstreamer::prelude::*;
use moqcast_cli::config::{AudioEncodingConfig, VideoEncodingConfig};
use moqcast_cli::gst_elements::{apply_element_properties, element};
use moqcast_client::normalize_codec_name;
use tracing::debug;

pub(crate) fn normalized_video_codec(encoding: &VideoEncodingConfig) -> String {
    normalize_codec_name(&encoding.codec)
}

pub(crate) fn normalized_audio_codec(encoding: &AudioEncodingConfig) -> String {
    normalize_codec_name(&encoding.codec)
}

fn select_default_video_encoder_factory() -> Result<String> {
    // Prefer installed hardware encoders. The config can override this order.
    let candidates = [
        "v4l2h264enc",
        "vaapih264enc",
        "nvh264enc",
        "vtenc_h264",
        "x264enc",
    ];
    candidates
        .iter()
        .find(|factory| gst::ElementFactory::find(factory).is_some())
        .map(|factory| factory.to_string())
        .ok_or_else(|| {
            anyhow!(
                "no installed encoder for h264; checked {}",
                candidates.join(", ")
            )
        })
}

fn default_audio_encoder_factory(codec: &str) -> Result<&'static str> {
    match codec {
        "opus" => Ok("opusenc"),
        other => bail!("no default audio encoder factory for codec '{other}'"),
    }
}

pub(crate) fn build_video_encoder(encoding: &VideoEncodingConfig) -> Result<gst::Element> {
    let factory = match &encoding.encoder_factory {
        Some(factory) => factory.clone(),
        None => select_default_video_encoder_factory()?,
    };
    let encoder = element(&factory, "moqcast_video_encoder")?;
    let selection = if encoding.encoder_factory.is_some() {
        "configured"
    } else if factory == "x264enc" {
        "software fallback"
    } else {
        "hardware preferred"
    };
    debug!("video encoder selected: {factory} ({selection})");

    match factory.as_str() {
        "x264enc" => {
            encoder.set_property("bitrate", encoding.bitrate_bps / 1_000);
            encoder.set_property("key-int-max", encoding.fps);
            encoder.set_property_from_str("tune", "zerolatency");
            encoder.set_property_from_str("speed-preset", "ultrafast");
        }
        "vtenc_h264" | "vtenc_h264_hw" => {
            encoder.set_property("bitrate", (encoding.bitrate_bps / 1_000).max(1));
            encoder.set_property("max-keyframe-interval", encoding.fps as i32);
            encoder.set_property("realtime", true);
        }
        _ => {}
    }

    let no_b_frames = match factory.as_str() {
        "x264enc" | "nvh264enc" => Some(("bframes", "0")),
        "vaapih264enc" => Some(("max-bframes", "0")),
        "vah264enc" => Some(("b-frames", "0")),
        "vtenc_h264" | "vtenc_h264_hw" => Some(("allow-frame-reordering", "false")),
        // Rockchip MPP exposes a profile selector instead of a B-frame count.
        "mpph264enc" => Some(("profile", "baseline")),
        _ => None,
    };
    if let Some((property, value)) = no_b_frames {
        if encoder.find_property(property).is_some() {
            encoder.set_property_from_str(property, value);
        } else {
            debug!("video encoder {factory} does not expose {property}");
        }
    }

    apply_element_properties(&encoder, &encoding.encoder_properties)
        .with_context(|| format!("apply properties to video encoder {}", factory))?;

    if factory == "v4l2h264enc" && encoder.find_property("extra-controls").is_some() {
        // Keep the caller's controls and default the B-frame count when omitted.
        let mut controls = encoder
            .property::<Option<gst::Structure>>("extra-controls")
            .unwrap_or_else(|| gst::Structure::new_empty("controls"));
        if !controls.has_field("video_b_frames") {
            controls.set("video_b_frames", 0_i32);
            encoder.set_property("extra-controls", controls);
        }
    }
    Ok(encoder)
}

pub(crate) fn build_audio_encoder(encoding: &AudioEncodingConfig) -> Result<gst::Element> {
    let codec = normalized_audio_codec(encoding);
    let factory = encoding
        .encoder_factory
        .as_deref()
        .map(str::to_string)
        .unwrap_or(default_audio_encoder_factory(&codec)?.to_string());
    let encoder = element(&factory, "moqcast_audio_encoder")?;

    match codec.as_str() {
        "opus" if factory == "opusenc" => {
            encoder.set_property("bitrate", encoding.bitrate_bps as i32);
            encoder.set_property("perfect-timestamp", true);
            encoder.set_property_from_str("audio-type", "voice");
            encoder.set_property_from_str("frame-size", &encoding.frame_duration_ms.to_string());
        }
        _ => {}
    }

    apply_element_properties(&encoder, &encoding.encoder_properties)
        .with_context(|| format!("apply properties to audio encoder {}", factory))?;
    Ok(encoder)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn x264_encoder_initializes_with_configured_keyframe_interval() {
        gst::init().expect("initialize GStreamer");
        if gst::ElementFactory::find("x264enc").is_none() {
            eprintln!("skipping x264 encoder test: x264enc plugin is not installed");
            return;
        }
        let encoding = VideoEncodingConfig {
            codec: "h264".to_string(),
            width: 1280,
            height: 720,
            fps: 30,
            bitrate_bps: 1_000_000,
            encoder_factory: Some("x264enc".to_string()),
            encoder_properties: BTreeMap::new(),
        };

        let encoder = build_video_encoder(&encoding).expect("initialize x264 encoder");
        assert_eq!(encoder.property::<u32>("key-int-max"), 30);
        assert_eq!(encoder.property::<u32>("bitrate"), 1_000);
        assert_eq!(encoder.property::<u32>("bframes"), 0);
    }

    #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
    #[test]
    #[ignore = "requires the GStreamer applemedia plugin"]
    fn videotoolbox_encoder_initializes_for_realtime_h264() {
        gst::init().expect("initialize GStreamer");
        let path =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("config/publish_macos.toml");
        let mut config = moqcast_cli::config::load_publish_config(&path).unwrap();
        config.video.encoding.encoder_factory = Some("vtenc_h264".into());
        let encoder = build_video_encoder(&config.video.encoding)
            .expect("initialize VideoToolbox encoder properties");
        assert_eq!(encoder.property::<u32>("bitrate"), 1_000);
        assert_eq!(encoder.property::<i32>("max-keyframe-interval"), 30);
        assert!(encoder.property::<bool>("realtime"));
        assert!(!encoder.property::<bool>("allow-frame-reordering"));
    }
}
