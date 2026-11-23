//! Shared assembly, lifecycle, and frame input for the watcher's output pipelines.

use anyhow::{anyhow, Context, Result};
use gstreamer as gst;
use gstreamer::prelude::*;
use gstreamer_app as gst_app;
use moqcast_cli::gst_elements::element;

pub(super) const PLAYOUT_MAX_QUEUE_US: u64 = 80_000;

pub(super) struct AppSrcPipeline {
    pipeline: gst::Pipeline,
    source: gst_app::AppSrc,
}

impl AppSrcPipeline {
    pub(super) fn assemble(source: gst_app::AppSrc, downstream: &[gst::Element]) -> Result<Self> {
        let pipeline = gst::Pipeline::new();
        pipeline.add(source.upcast_ref::<gst::Element>())?;
        for element in downstream {
            pipeline.add(element)?;
        }
        let mut elements = Vec::with_capacity(downstream.len() + 1);
        elements.push(source.upcast_ref::<gst::Element>());
        elements.extend(downstream.iter());
        gst::Element::link_many(elements)?;
        pipeline
            .set_state(gst::State::Playing)
            .context("start GStreamer playout pipeline")?;
        Ok(Self { pipeline, source })
    }

    pub(super) fn push(
        &mut self,
        timestamp_us: u64,
        duration_us: u64,
        payload: &[u8],
        timeline_origin_us: u64,
    ) -> Result<()> {
        let relative_timestamp_us = timestamp_us.saturating_sub(timeline_origin_us);
        let mut buffer =
            gst::Buffer::with_size(payload.len()).context("allocate GStreamer input buffer")?;
        {
            let buffer = buffer
                .get_mut()
                .ok_or_else(|| anyhow!("GStreamer buffer is unexpectedly shared"))?;
            {
                let mut map = buffer
                    .map_writable()
                    .context("map GStreamer input buffer")?;
                map.as_mut_slice().copy_from_slice(payload);
            }
            buffer.set_pts(gst::ClockTime::from_useconds(relative_timestamp_us));
            buffer.set_duration(gst::ClockTime::from_useconds(duration_us));
        }
        self.source
            .push_buffer(buffer)
            .map_err(|error| anyhow!("GStreamer appsrc rejected media frame: {error:?}"))?;
        Ok(())
    }
}

impl Drop for AppSrcPipeline {
    fn drop(&mut self) {
        let _ = self.pipeline.set_state(gst::State::Null);
    }
}

pub(super) fn appsrc(name: &str, caps: &gst::Caps) -> Result<gst_app::AppSrc> {
    let source = element("appsrc", name)?
        .downcast::<gst_app::AppSrc>()
        .map_err(|_| anyhow!("GStreamer appsrc element has an unexpected type"))?;
    source.set_caps(Some(caps));
    source.set_property("is-live", true);
    source.set_property("format", gst::Format::Time);
    source.set_property("block", false);
    Ok(source)
}

pub(super) fn playout_queue(name: &str) -> Result<gst::Element> {
    let queue = element("queue", name)?;
    queue.set_property("max-size-time", PLAYOUT_MAX_QUEUE_US * 1_000);
    queue.set_property_from_str("leaky", "downstream");
    Ok(queue)
}
