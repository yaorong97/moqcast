//! Builds the watcher's video decoding and output pipeline.

use super::output_pipeline::{appsrc, playout_queue, AppSrcPipeline};
use anyhow::Result;
use gstreamer as gst;
use gstreamer::prelude::*;
use moqcast_cli::config::VideoWatchConfig;
use moqcast_cli::gst_elements::{apply_element_properties, build_node_element, element};

pub(super) fn build(config: &VideoWatchConfig) -> Result<AppSrcPipeline> {
    let source = appsrc("moqcast_video_source", &video_caps())?;
    let queue = playout_queue("moqcast_video_queue")?;
    let parser = element("h264parse", "moqcast_video_parser")?;
    let decoder = build_video_decoder(config)?;
    let convert = element("videoconvert", "moqcast_video_convert")?;
    let sink = build_node_element(&config.sink, "moqcast_video_sink")?;
    sink.set_property("sync", false);
    AppSrcPipeline::assemble(source, &[queue, parser, decoder, convert, sink])
}

fn build_video_decoder(config: &VideoWatchConfig) -> Result<gst::Element> {
    let factory = config.decoder_factory.as_deref().unwrap_or("avdec_h264");
    let decoder = element(factory, "moqcast_video_decoder")?;
    apply_element_properties(&decoder, &config.decoder_properties)?;
    Ok(decoder)
}

fn video_caps() -> gst::Caps {
    // Each media object carries one Annex-B access unit.
    gst::Caps::builder("video/x-h264")
        .field("stream-format", "byte-stream")
        .field("alignment", "au")
        .build()
}
