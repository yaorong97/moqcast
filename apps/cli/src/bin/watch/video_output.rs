//! Builds the watcher's video decoding and output pipeline.

use super::output_pipeline::{appsrc, playout_queue, AppSrcPipeline};
use anyhow::{bail, Result};
use gstreamer as gst;
use gstreamer::prelude::*;
use moqcast_cli::config::VideoWatchConfig;
use moqcast_cli::gst_elements::{apply_element_properties, build_node_element, element};
use moqcast_client::normalize_codec_name;

pub(super) fn build(config: &VideoWatchConfig) -> Result<AppSrcPipeline> {
    let source = appsrc("moqcast_video_source", &video_caps(config))?;
    let queue = playout_queue("moqcast_video_queue")?;
    let decoder = build_video_decoder(config)?;
    let convert = element("videoconvert", "moqcast_video_convert")?;
    let sink = build_node_element(&config.sink, "moqcast_video_sink")?;
    sink.set_property("sync", false);
    let mut downstream = vec![queue];
    if normalized_video_codec(config) == "h264" {
        // Media objects carry Annex-B H.264 access units. Parse the
        // NAL units before handing them to the decoder so SPS/PPS
        // state is tracked across buffers.
        downstream.push(element("h264parse", "moqcast_video_parser")?);
    }
    downstream.extend([decoder, convert, sink]);
    AppSrcPipeline::assemble(source, &downstream)
}

fn normalized_video_codec(config: &VideoWatchConfig) -> String {
    normalize_codec_name(&config.codec)
}

fn build_video_decoder(config: &VideoWatchConfig) -> Result<gst::Element> {
    let codec = normalized_video_codec(config);
    let factory = config
        .decoder_factory
        .as_deref()
        .map(str::to_string)
        .unwrap_or(match codec.as_str() {
            "vp8" => "vp8dec".to_string(),
            "h264" => "avdec_h264".to_string(),
            other => bail!("unsupported video codec '{other}'"),
        });
    let decoder = element(&factory, "moqcast_video_decoder")?;
    apply_element_properties(&decoder, &config.decoder_properties)?;
    Ok(decoder)
}

fn video_caps(config: &VideoWatchConfig) -> gst::Caps {
    match normalized_video_codec(config).as_str() {
        "vp8" => gst::Caps::builder("video/x-vp8").build(),
        // The publisher sends each encoded object as one Annex-B access
        // unit (AUD/SPS/PPS followed by the frame NAL units).  Keep the
        // format explicit so avdec_h264 can accept appsrc caps.
        "h264" => gst::Caps::builder("video/x-h264")
            .field("stream-format", "byte-stream")
            .field("alignment", "au")
            .build(),
        _ => gst::Caps::new_empty(),
    }
}
