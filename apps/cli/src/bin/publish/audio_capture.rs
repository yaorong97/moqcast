//! GStreamer audio capture and Opus encoding for the publisher.

use anyhow::{anyhow, Context, Result};
use gstreamer as gst;
use gstreamer::prelude::*;
use gstreamer_app as gst_app;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use tokio::sync::mpsc;

use crate::capture::{
    capture_timestamp_us, spawn_bus_logger, CapturedAudioFrame, AUDIO_CAPTURE_QUEUE_CAPACITY,
};
use crate::encoder::build_audio_encoder;
use moqcast_cli::config::{enabled_audio, PublishConfig};
use moqcast_cli::gst_elements::{build_node_element, element};

pub(crate) struct AudioCapture {
    pipeline: gst::Pipeline,
}

impl AudioCapture {
    pub(crate) fn start(
        config: &PublishConfig,
        sender: mpsc::Sender<CapturedAudioFrame>,
        queued_capture_bytes: Arc<AtomicUsize>,
    ) -> Result<Self> {
        let audio = enabled_audio(config)?
            .ok_or_else(|| anyhow!("audio pipeline requested while audio is disabled"))?;
        let source_cfg = audio
            .source
            .as_ref()
            .ok_or_else(|| anyhow!("audio.source is required when audio is enabled"))?;
        let encoding = audio.required_encoding()?;
        let pipeline = gst::Pipeline::new();
        let source = build_node_element(source_cfg, "moqcast_audio_source")?;
        let convert = element("audioconvert", "moqcast_audio_convert")?;
        let resample = element("audioresample", "moqcast_audio_resample")?;
        let caps = element("capsfilter", "moqcast_audio_caps")?;
        caps.set_property(
            "caps",
            gst::Caps::builder("audio/x-raw")
                .field("rate", encoding.sample_rate as i32)
                .field("channels", encoding.channels as i32)
                .build(),
        );
        let encoder = build_audio_encoder(encoding)?;
        let sink = element("appsink", "moqcast_audio_sink")?
            .downcast::<gst_app::AppSink>()
            .map_err(|_| anyhow!("GStreamer appsink element has an unexpected type"))?;
        sink.set_property("sync", false);
        sink.set_property("max-buffers", AUDIO_CAPTURE_QUEUE_CAPACITY as u32);
        sink.set_property("drop", false);

        pipeline.add_many([
            &source,
            &convert,
            &resample,
            &caps,
            &encoder,
            sink.upcast_ref(),
        ])?;
        gst::Element::link_many([
            &source,
            &convert,
            &resample,
            &caps,
            &encoder,
            sink.upcast_ref(),
        ])?;
        let _bus_logger = spawn_bus_logger(&pipeline, "audio")?;
        sink.set_callbacks(
            gst_app::AppSinkCallbacks::builder()
                .new_sample(move |sink| {
                    let sample = sink.pull_sample().map_err(|_| gst::FlowError::Eos)?;
                    let buffer = sample.buffer().ok_or(gst::FlowError::Error)?;
                    let map = buffer.map_readable().map_err(|_| gst::FlowError::Error)?;
                    let frame_bytes = map.as_slice().len();
                    let frame = CapturedAudioFrame {
                        capture_timestamp_us: capture_timestamp_us(sink, &sample),
                        packet: map.as_slice().to_vec(),
                        duration_us: buffer
                            .duration()
                            .map(|duration| duration.useconds())
                            .filter(|duration| *duration > 0),
                    };
                    queued_capture_bytes.fetch_add(frame_bytes, Ordering::Relaxed);
                    if sender.try_send(frame).is_err() {
                        queued_capture_bytes.fetch_sub(frame_bytes, Ordering::Relaxed);
                    }
                    Ok(gst::FlowSuccess::Ok)
                })
                .build(),
        );
        pipeline
            .set_state(gst::State::Playing)
            .context("start audio capture pipeline")?;
        Ok(Self { pipeline })
    }

    pub(crate) fn shutdown(&mut self) {
        let _ = self.pipeline.set_state(gst::State::Null);
    }
}

impl Drop for AudioCapture {
    fn drop(&mut self) {
        self.shutdown();
    }
}
