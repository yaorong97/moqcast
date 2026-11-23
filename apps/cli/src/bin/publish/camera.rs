//! Built-in camera source. Platform presets select the GStreamer device.

use anyhow::{Context, Result};
use gstreamer as gst;
use gstreamer::prelude::*;
use moqcast_cli::config::{VideoEncodingConfig, VideoPublishConfig};
use moqcast_cli::gst_elements::{build_node_element, element};

/// Expose one raw video output regardless of the camera's capture format.
pub(crate) fn build(config: &VideoPublishConfig) -> Result<gst::Bin> {
    let camera = gst::Bin::with_name("moqcast_camera");
    let source = build_node_element(&config.source, "moqcast_video_source")
        .context("create camera source")?;
    let input = element("capsfilter", "moqcast_camera_input_caps")?;
    input.set_property("caps", input_caps(&config.encoding));
    let decoder = element("decodebin", "moqcast_camera_decoder")?;
    let output = element("capsfilter", "moqcast_camera_output_caps")?;
    output.set_property("caps", gst::Caps::builder("video/x-raw").build());

    camera.add_many([&source, &input, &decoder, &output])?;
    gst::Element::link_many([&source, &input, &decoder]).context("link camera input")?;
    let output_sink = output
        .static_pad("sink")
        .context("camera output sink pad")?;
    let output_sink = output_sink.downgrade();
    decoder.connect_pad_added(move |_, pad| {
        let Some(sink) = output_sink.upgrade() else {
            return;
        };
        if !sink.is_linked() {
            if let Err(error) = pad.link(&sink) {
                tracing::warn!(?error, "failed to link decoded camera video");
            }
        }
    });

    let output_src = output
        .static_pad("src")
        .context("camera output source pad")?;
    camera.add_pad(&gst::GhostPad::with_target(&output_src)?)?;
    Ok(camera)
}

fn input_caps(encoding: &VideoEncodingConfig) -> gst::Caps {
    ["video/x-raw", "image/jpeg"]
        .into_iter()
        .map(|media_type| {
            gst::Structure::builder(media_type)
                .field("width", encoding.width as i32)
                .field("height", encoding.height as i32)
                .field("framerate", gst::Fraction::new(encoding.fps as i32, 1))
                .build()
        })
        .collect()
}
