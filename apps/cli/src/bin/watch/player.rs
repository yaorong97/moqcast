//! Coordinates live audio and video playout on a shared timestamp origin.

use super::audio_output::{self, decode_audio_payload, AudioConfig};
use super::output_pipeline::{AppSrcPipeline, PLAYOUT_MAX_QUEUE_US};
use super::video_output;
use anyhow::{anyhow, Context, Result};
use gstreamer as gst;
use moqcast_cli::config::{ElementNodeConfig, WatchConfig};
use moqcast_cli::diagnostics::{capture_latency_ms, hex_prefix};
use moqcast_core::MediaObjectHeader;
use std::collections::BTreeMap;
use tracing::debug;

pub(super) struct MediaPlayer {
    video: AppSrcPipeline,
    audio: Option<(AudioConfig, AppSrcPipeline)>,
    audio_sink: Option<ElementNodeConfig>,
    audio_decoder_factory: Option<String>,
    audio_decoder_properties: BTreeMap<String, toml::Value>,
    timeline_origin_us: Option<u64>,
    last_video_timestamp_us: Option<u64>,
    last_audio_timestamp_us: Option<u64>,
    pub(super) av_sync_corrections: u64,
    video_objects: u64,
    audio_objects: u64,
}

impl MediaPlayer {
    pub(super) fn new(config: &WatchConfig) -> Result<Self> {
        gst::init().context("initialize GStreamer")?;
        Ok(Self {
            video: video_output::build(&config.video)?,
            audio: None,
            audio_sink: config.audio.as_ref().map(|audio| audio.sink.clone()),
            audio_decoder_factory: config
                .audio
                .as_ref()
                .and_then(|audio| audio.decoder_factory.clone()),
            audio_decoder_properties: config
                .audio
                .as_ref()
                .map(|audio| audio.decoder_properties.clone())
                .unwrap_or_default(),
            timeline_origin_us: None,
            last_video_timestamp_us: None,
            last_audio_timestamp_us: None,
            av_sync_corrections: 0,
            video_objects: 0,
            audio_objects: 0,
        })
    }

    pub(super) fn push_video(&mut self, header: &MediaObjectHeader, payload: &[u8]) -> Result<()> {
        let received = self.video_objects;
        self.video_objects = received.saturating_add(1);
        debug!(
            sequence = received,
            group = header.group_id,
            object = header.object_id,
            priority = ?header.priority,
            bytes = payload.len(),
            duration_us = ?header.duration_us,
            prefix = %hex_prefix(payload),
            "video object received"
        );
        self.last_video_timestamp_us = Some(header.timing.capture_timestamp_us);
        let origin = *self
            .timeline_origin_us
            .get_or_insert(header.timing.capture_timestamp_us);
        self.video.push(
            header.timing.capture_timestamp_us,
            header.duration_us.unwrap_or(33_333),
            payload,
            origin,
        )
    }

    pub(super) fn push_audio(&mut self, header: &MediaObjectHeader, payload: &[u8]) -> Result<()> {
        let audio = decode_audio_payload(payload)?;
        let received = self.audio_objects;
        self.audio_objects = received.saturating_add(1);
        debug!(
            sequence = received,
            group = header.group_id,
            object = header.object_id,
            bytes = payload.len(),
            duration_us = ?header.duration_us,
            config = format!("{}Hz/{}ch", audio.config.sample_rate, audio.config.channels),
            packet_prefix = %hex_prefix(audio.packet),
            "audio object received"
        );
        let pipeline = match self.audio.as_mut() {
            Some((configured, pipeline)) if *configured == audio.config => pipeline,
            _ => {
                let sink = self
                    .audio_sink
                    .as_ref()
                    .ok_or_else(|| anyhow!("audio sink config is missing"))?;
                let pipeline = audio_output::build(
                    audio.config,
                    sink,
                    self.audio_decoder_factory.as_deref(),
                    &self.audio_decoder_properties,
                )?;
                debug!(
                    "configured audio playout: {} Hz / {} channels",
                    audio.config.sample_rate, audio.config.channels
                );
                &mut self.audio.insert((audio.config, pipeline)).1
            }
        };
        self.last_audio_timestamp_us = Some(header.timing.capture_timestamp_us);
        let origin = *self
            .timeline_origin_us
            .get_or_insert(header.timing.capture_timestamp_us);
        pipeline.push(
            header.timing.capture_timestamp_us,
            header.duration_us.unwrap_or(20_000),
            audio.packet,
            origin,
        )
    }

    pub(super) fn audio_queue_ms(&self) -> Option<u64> {
        self.audio.as_ref().map(|_| PLAYOUT_MAX_QUEUE_US / 1_000)
    }

    pub(super) fn audio_latency_ms(&self) -> Option<u64> {
        self.last_audio_timestamp_us
            .map(capture_latency_ms)
            .map(|latency| latency.saturating_add(PLAYOUT_MAX_QUEUE_US / 1_000))
    }

    pub(super) fn av_sync_skew_ms(&self) -> Option<i64> {
        let video_latency = self.last_video_timestamp_us.map(capture_latency_ms)? as i64;
        let audio_latency = self.audio_latency_ms()? as i64;
        Some(video_latency.saturating_sub(audio_latency))
    }
}
