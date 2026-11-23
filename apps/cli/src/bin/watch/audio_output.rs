//! Parses audio packets and builds the watcher's audio output pipeline.

use super::output_pipeline::{appsrc, playout_queue, AppSrcPipeline};
use anyhow::Result;
use gstreamer as gst;
use gstreamer::prelude::*;
use moqcast_cli::config::ElementNodeConfig;
use moqcast_cli::gst_elements::{apply_element_properties, build_node_element, element};
use moqcast_client::{decode_mca1_audio_payload, AudioPayloadConfig};
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct AudioConfig {
    pub(super) sample_rate: u32,
    pub(super) channels: u8,
}

pub(super) struct AudioPayload<'a> {
    pub(super) config: AudioConfig,
    pub(super) packet: &'a [u8],
}

pub(super) fn build(
    config: AudioConfig,
    sink_config: &ElementNodeConfig,
    decoder_factory: Option<&str>,
    decoder_properties: &BTreeMap<String, toml::Value>,
) -> Result<AppSrcPipeline> {
    let caps = gst::Caps::builder("audio/x-opus")
        .field("rate", config.sample_rate as i32)
        .field("channels", config.channels as i32)
        .field("channel-mapping-family", 0_i32)
        .build();
    let source = appsrc("moqcast_audio_source", &caps)?;
    let queue = playout_queue("moqcast_audio_queue")?;
    let parser = element("opusparse", "moqcast_audio_parser")?;
    let decoder = build_audio_decoder(decoder_factory, decoder_properties)?;
    let convert = element("audioconvert", "moqcast_audio_convert")?;
    let resample = element("audioresample", "moqcast_audio_resample")?;
    let sink = build_node_element(sink_config, "moqcast_audio_sink")?;
    sink.set_property("sync", true);
    AppSrcPipeline::assemble(source, &[queue, parser, decoder, convert, resample, sink])
}

fn build_audio_decoder(
    decoder_factory: Option<&str>,
    decoder_properties: &BTreeMap<String, toml::Value>,
) -> Result<gst::Element> {
    let factory = decoder_factory.unwrap_or("opusdec");
    let decoder = element(factory, "moqcast_audio_decoder")?;
    apply_element_properties(&decoder, decoder_properties)?;
    Ok(decoder)
}

pub(super) fn decode_audio_payload(payload: &[u8]) -> Result<AudioPayload<'_>> {
    let decoded = decode_mca1_audio_payload(payload)?;
    Ok(AudioPayload {
        config: audio_config(decoded.config),
        packet: decoded.packet,
    })
}

fn audio_config(config: AudioPayloadConfig) -> AudioConfig {
    AudioConfig {
        sample_rate: config.sample_rate,
        channels: config.channels,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_mca1_audio_payload() {
        let decoded = decode_audio_payload(&[b'M', b'C', b'A', b'1', 0xbb, 0x80, 2, 0, 1, 2])
            .expect("valid MCA1 payload");
        assert_eq!(decoded.config.sample_rate, 48_000);
        assert_eq!(decoded.config.channels, 2);
        assert_eq!(decoded.packet, &[1, 2]);
    }
}
