//! Linux native watch client for the current MoqCast Web MVP.
//!
//! `moqcast-client` owns signaling and WebTransport. This Linux shell uses
//! GStreamer `appsrc` so each MoqCast object remains one encoded frame at the
//! decoder boundary. A TOML config file describes session, subscribed tracks,
//! decoder selection, and playout sinks.

#[cfg(target_os = "linux")]
#[path = "watch/config.rs"]
mod watch_config;
#[cfg(target_os = "linux")]
#[path = "watch/metrics.rs"]
mod watch_metrics;

#[cfg(target_os = "linux")]
mod linux {
    use super::watch_config::*;
    use super::watch_metrics::WatchMetrics;
    use anyhow::{anyhow, bail, Context, Result};
    use clap::Parser;
    use gstreamer as gst;
    use gstreamer::prelude::*;
    use gstreamer_app as gst_app;
    use moqcast_base::shutdown::CtrlCSignal;
    use moqcast_client::{
        decode_mca1_audio_payload, normalize_codec_name, AudioPayloadConfig, NativeAudioProfile,
        NativeClient, NativeClientConfig, NativeMediaJitterBuffer, NativeReconnectPolicy,
        NativeSubscriberSession, NativeSubscriberSessionConfig, NativeVideoProfile,
        ReceivedMediaObject,
    };
    use moqcast_core::{MediaObjectHeader, PayloadKind};
    use std::collections::BTreeMap;
    use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
    use tracing::debug;

    const PLAYOUT_MAX_QUEUE_US: u64 = 80_000;
    const DEBUG_PREFIX_LEN: usize = 12;
    const QOE_REPORT_INTERVAL: Duration = Duration::from_secs(2);
    const KEYFRAME_REQUEST_MIN_INTERVAL: Duration = Duration::from_millis(800);
    const MEDIA_REORDER_WINDOW: usize = 3;
    const SIGNALING_CHECK_INTERVAL: Duration = Duration::from_secs(1);

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    struct AudioConfig {
        sample_rate: u32,
        channels: u8,
    }

    struct AudioPayload<'a> {
        config: AudioConfig,
        packet: &'a [u8],
    }

    #[tokio::main]
    pub async fn run() -> Result<()> {
        moqcast_base::logging::init_logging("linux-watch", "moqcast_linux=info")?;
        let args = Args::parse();
        let config = load_config(&args.config)?;
        let ctrl_c = CtrlCSignal::listen();

        let signaling_url = reqwest::Url::parse(&config.session.signaling_url)
            .context("invalid session.signaling_url")?;
        let mut client_config = NativeClientConfig::new(signaling_url);
        client_config.allow_insecure_certificate = config.session.insecure;
        let client = NativeClient::new(client_config);
        let mut player = MediaPlayer::new(&config)?;
        if !config.video.enabled {
            bail!("video.enabled=false is not supported; the watch client requires a video track");
        }
        debug!(
            "connected to video track {} codec={}; waiting for a keyframe",
            config.video.track,
            normalized_video_codec(&config.video)
        );

        if audio_enabled(&config) {
            let audio_track = audio_track(&config)?;
            debug!(
                "connected to audio track {} codec={}; waiting for audio packets",
                audio_track,
                normalized_audio_codec(audio_config_ref(&config)?)
            );
        }
        let reconnect = NativeReconnectPolicy::default();
        let mut attempt = 0;
        loop {
            let session = tokio::select! {
                signal = ctrl_c.wait() => return signal.map_err(Into::into),
                session = client.start_subscriber_session(subscriber_session_config(&config)) => session,
            };
            match session {
                Ok(mut subscriber_session) => {
                    attempt = 0;
                    debug!(
                        "subscriber WebTransport connected to {}",
                        subscriber_session.endpoint()
                    );
                    let result =
                        run_media(&mut subscriber_session, &mut player, &config, &ctrl_c).await;
                    if result.as_ref().is_ok_and(|shutdown| *shutdown) {
                        // Ctrl+C is a local shutdown. Dropping the session
                        // immediately avoids waiting for the signaling drain
                        // timeout while the media stream is still active.
                        drop(subscriber_session);
                        return Ok(());
                    }
                    let _ = tokio::select! {
                        signal = ctrl_c.wait() => return signal.map_err(Into::into),
                        result = subscriber_session.finish() => result,
                    };
                    match result {
                        Ok(_) => return Ok(()),
                        Err(error) => eprintln!("subscriber connection ended: {error:#}"),
                    }
                }
                Err(error) => eprintln!("subscriber connection failed: {error:#}"),
            }
            let delay = reconnect.delay_for_attempt(attempt);
            attempt = attempt.saturating_add(1);
            eprintln!("retrying subscriber session in {} ms", delay.as_millis());
            tokio::select! {
                signal = ctrl_c.wait() => return signal.map_err(Into::into),
                _ = tokio::time::sleep(delay) => {}
            }
        }
    }

    async fn run_media(
        subscriber_session: &mut NativeSubscriberSession,
        player: &mut MediaPlayer,
        config: &WatchConfig,
        ctrl_c: &CtrlCSignal,
    ) -> Result<bool> {
        let started_at = Instant::now();
        let mut metrics = WatchMetrics {
            // A late subscriber must never try to feed a delta frame into a
            // fresh decoder. This mirrors the Web viewer's initial state.
            waiting_for_keyframe: true,
            ..Default::default()
        };
        let mut video_jitter = NativeMediaJitterBuffer::new(MEDIA_REORDER_WINDOW);
        let mut audio_jitter = NativeMediaJitterBuffer::new(MEDIA_REORDER_WINDOW);
        let mut last_keyframe_request = None;
        let mut qoe_tick = tokio::time::interval(QOE_REPORT_INTERVAL);
        qoe_tick.tick().await;
        loop {
            let object = tokio::select! {
                signal = ctrl_c.wait() => {
                    signal?;
                    return Ok(true);
                },
                object = subscriber_session.next() => object?,
                _ = qoe_tick.tick() => {
                    let video_jitter_stats = video_jitter.stats();
                    let audio_jitter_stats = audio_jitter.stats();
                    let report = metrics.qoe_report(
                        config.video.track.clone(),
                        started_at,
                        player.audio_queue_ms(),
                        player.audio_latency_ms(),
                        player.av_sync_skew_ms(),
                        player.av_sync_corrections,
                        video_jitter_stats.skipped_gaps,
                        audio_jitter_stats.dropped_late_objects,
                    );
                    tokio::select! {
                        signal = ctrl_c.wait() => {
                            signal?;
                            return Ok(true);
                        },
                        result = subscriber_session.send_qoe_report(&report) => result?,
                    }
                    metrics.last_report_at = Some(Instant::now());
                    continue;
                }
                _ = tokio::time::sleep(SIGNALING_CHECK_INTERVAL) => {
                    if subscriber_session.is_signaling_closed() {
                        return Err(anyhow!("signaling socket closed; reconnecting"));
                    }
                    continue;
                }
            };
            let Some(object) = object else {
                break;
            };
            match object {
                ReceivedMediaObject::Video(object)
                    if object.header.payload_kind == PayloadKind::EncodedVideoChunk =>
                {
                    for object in video_jitter.push(object) {
                        metrics.record_receive(&object.header, object.payload.len());
                        if object.header.priority == moqcast_core::ObjectPriority::VideoKeyframe {
                            metrics.waiting_for_keyframe = false;
                        } else if metrics.waiting_for_keyframe {
                            metrics.video_decode_gap_count =
                                metrics.video_decode_gap_count.saturating_add(1);
                            tokio::select! {
                                signal = ctrl_c.wait() => {
                                    signal?;
                                    return Ok(true);
                                },
                                result = maybe_request_keyframe(
                                    subscriber_session,
                                    &config.video.track,
                                    "waiting_for_keyframe",
                                    &mut last_keyframe_request,
                                ) => result?,
                            }
                            continue;
                        }
                        if let Err(error) = player.push_video(&object.header, &object.payload) {
                            metrics.decode_errors = metrics.decode_errors.saturating_add(1);
                            metrics.waiting_for_keyframe = true;
                            eprintln!("video playout rejected object: {error:#}");
                            tokio::select! {
                                signal = ctrl_c.wait() => {
                                    signal?;
                                    return Ok(true);
                                },
                                result = maybe_request_keyframe(
                                    subscriber_session,
                                    &config.video.track,
                                    "video_decode_error",
                                    &mut last_keyframe_request,
                                ) => result?,
                            }
                        } else {
                            metrics.video_frames = metrics.video_frames.saturating_add(1);
                            metrics.first_frame_at.get_or_insert_with(Instant::now);
                        }
                    }
                }
                ReceivedMediaObject::Audio(object)
                    if object.header.payload_kind == PayloadKind::EncodedAudioBatch =>
                {
                    for object in audio_jitter.push(object) {
                        metrics.record_receive(&object.header, object.payload.len());
                        if let Err(error) = player.push_audio(&object.header, &object.payload) {
                            metrics.decode_errors = metrics.decode_errors.saturating_add(1);
                            eprintln!("audio playout rejected object: {error:#}");
                        } else {
                            metrics.audio_frames = metrics.audio_frames.saturating_add(1);
                        }
                    }
                }
                _ => {}
            }
        }
        Err(anyhow!("media connection closed"))
    }

    fn subscriber_session_config(config: &WatchConfig) -> NativeSubscriberSessionConfig {
        NativeSubscriberSessionConfig {
            tenant_id: config.session.tenant_id.clone(),
            room_id: config.session.room_id.clone(),
            user_id: config.session.user_id.clone(),
            publisher_id: config.session.publisher_id.clone(),
            video_profiles: vec![video_profile(config)],
            audio_profiles: audio_profiles(config),
        }
    }

    fn video_profile(config: &WatchConfig) -> NativeVideoProfile {
        // The watch mirrors the Web viewer and only declares the track name
        // and codec to signaling. Width/height/fps/bitrate are sent as 0 so
        // the SDK's `VideoCodecCapability` ceiling check
        // (`0 <= publisher.allowed`) is trivially satisfied against any
        // publisher profile; the live resolution and frame rate are read by
        // the decoder from each object payload, not from the config.
        NativeVideoProfile {
            track: config.video.track.clone(),
            codec: normalized_video_codec(&config.video),
            width: 0,
            height: 0,
            fps: 0,
            bitrate_bps: 0,
        }
    }

    fn audio_profiles(config: &WatchConfig) -> Vec<NativeAudioProfile> {
        config
            .audio
            .as_ref()
            .filter(|audio| audio.enabled)
            .map(|audio| NativeAudioProfile {
                track: audio.track.clone(),
                codec: normalized_audio_codec(audio),
                sample_rate: 48_000,
                channels: 2,
                bitrate_bps: None,
            })
            .into_iter()
            .collect()
    }

    fn capture_latency_ms(capture_timestamp_us: u64) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|now| now.as_micros() as u64)
            .unwrap_or(capture_timestamp_us)
            .saturating_sub(capture_timestamp_us)
            / 1_000
    }

    async fn maybe_request_keyframe(
        subscriber_session: &mut NativeSubscriberSession,
        track: &str,
        reason: &str,
        last_requested: &mut Option<Instant>,
    ) -> Result<()> {
        if last_requested.is_some_and(|at| at.elapsed() < KEYFRAME_REQUEST_MIN_INTERVAL) {
            return Ok(());
        }
        subscriber_session.request_keyframe(track, reason).await?;
        *last_requested = Some(Instant::now());
        debug!("requested publisher keyframe track={track} reason={reason}");
        Ok(())
    }

    struct MediaPlayer {
        video: AppSrcPipeline,
        audio: Option<(AudioConfig, AppSrcPipeline)>,
        audio_sink: Option<ElementNodeConfig>,
        audio_decoder_factory: Option<String>,
        audio_decoder_properties: BTreeMap<String, toml::Value>,
        timeline_origin_us: Option<u64>,
        last_video_timestamp_us: Option<u64>,
        last_audio_timestamp_us: Option<u64>,
        av_sync_corrections: u64,
        video_objects: u64,
        audio_objects: u64,
    }

    impl MediaPlayer {
        fn new(config: &WatchConfig) -> Result<Self> {
            gst::init().context("initialize GStreamer")?;
            Ok(Self {
                video: AppSrcPipeline::video(&config.video)?,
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

        fn push_video(&mut self, header: &MediaObjectHeader, payload: &[u8]) -> Result<()> {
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

        fn push_audio(&mut self, header: &MediaObjectHeader, payload: &[u8]) -> Result<()> {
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
            let needs_reconfigure = match self.audio.as_ref() {
                Some((configured, _)) => *configured != audio.config,
                None => true,
            };
            if needs_reconfigure {
                let sink = self
                    .audio_sink
                    .as_ref()
                    .ok_or_else(|| anyhow!("audio sink config is missing"))?;
                self.audio = Some((
                    audio.config,
                    AppSrcPipeline::audio(
                        audio.config,
                        sink,
                        self.audio_decoder_factory.as_deref(),
                        &self.audio_decoder_properties,
                    )?,
                ));
                debug!(
                    "configured audio playout: {} Hz / {} channels",
                    audio.config.sample_rate, audio.config.channels
                );
            }
            self.last_audio_timestamp_us = Some(header.timing.capture_timestamp_us);
            let (_, pipeline) = self.audio.as_mut().expect("audio pipeline is initialized");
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

        fn audio_queue_ms(&self) -> Option<u64> {
            self.audio.as_ref().map(|_| PLAYOUT_MAX_QUEUE_US / 1_000)
        }

        fn audio_latency_ms(&self) -> Option<u64> {
            self.last_audio_timestamp_us
                .map(capture_latency_ms)
                .map(|latency| latency.saturating_add(PLAYOUT_MAX_QUEUE_US / 1_000))
        }

        fn av_sync_skew_ms(&self) -> Option<i64> {
            let video_latency = self.last_video_timestamp_us.map(capture_latency_ms)? as i64;
            let audio_latency = self.audio_latency_ms()? as i64;
            Some(video_latency.saturating_sub(audio_latency))
        }
    }

    struct AppSrcPipeline {
        pipeline: gst::Pipeline,
        source: gst_app::AppSrc,
    }

    impl AppSrcPipeline {
        fn video(config: &VideoWatchConfig) -> Result<Self> {
            let source = appsrc("moqcast_video_source", &video_caps(config))?;
            let queue = element("queue", "moqcast_video_queue")?;
            queue.set_property("max-size-time", PLAYOUT_MAX_QUEUE_US * 1_000);
            queue.set_property_from_str("leaky", "downstream");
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
            Self::assemble(source, &downstream)
        }

        fn audio(
            config: AudioConfig,
            sink_config: &ElementNodeConfig,
            decoder_factory: Option<&str>,
            decoder_properties: &BTreeMap<String, toml::Value>,
        ) -> Result<Self> {
            let caps = gst::Caps::builder("audio/x-opus")
                .field("rate", config.sample_rate as i32)
                .field("channels", config.channels as i32)
                .field("channel-mapping-family", 0_i32)
                .build();
            let source = appsrc("moqcast_audio_source", &caps)?;
            let queue = element("queue", "moqcast_audio_queue")?;
            queue.set_property("max-size-time", PLAYOUT_MAX_QUEUE_US * 1_000);
            queue.set_property_from_str("leaky", "downstream");
            let parser = element("opusparse", "moqcast_audio_parser")?;
            let decoder = build_audio_decoder(decoder_factory, decoder_properties)?;
            let convert = element("audioconvert", "moqcast_audio_convert")?;
            let resample = element("audioresample", "moqcast_audio_resample")?;
            let sink = build_node_element(sink_config, "moqcast_audio_sink")?;
            sink.set_property("sync", true);
            Self::assemble(source, &[queue, parser, decoder, convert, resample, sink])
        }

        fn assemble(source: gst_app::AppSrc, downstream: &[gst::Element]) -> Result<Self> {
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
                .context("start GStreamer playback pipeline")?;
            Ok(Self { pipeline, source })
        }

        fn push(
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

    fn audio_enabled(config: &WatchConfig) -> bool {
        matches!(config.audio.as_ref(), Some(audio) if audio.enabled)
    }

    fn audio_track(config: &WatchConfig) -> Result<&str> {
        config
            .audio
            .as_ref()
            .filter(|audio| audio.enabled)
            .map(|audio| audio.track.as_str())
            .ok_or_else(|| anyhow!("audio is not enabled"))
    }

    fn audio_config_ref(config: &WatchConfig) -> Result<&AudioWatchConfig> {
        config
            .audio
            .as_ref()
            .filter(|audio| audio.enabled)
            .ok_or_else(|| anyhow!("audio is not enabled"))
    }

    fn normalized_video_codec(config: &VideoWatchConfig) -> String {
        normalize_codec_name(&config.codec)
    }

    fn normalized_audio_codec(config: &AudioWatchConfig) -> String {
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

    fn build_audio_decoder(
        decoder_factory: Option<&str>,
        decoder_properties: &BTreeMap<String, toml::Value>,
    ) -> Result<gst::Element> {
        let factory = decoder_factory.unwrap_or("opusdec");
        let decoder = element(factory, "moqcast_audio_decoder")?;
        apply_element_properties(&decoder, decoder_properties)?;
        Ok(decoder)
    }

    fn build_node_element(config: &ElementNodeConfig, name: &str) -> Result<gst::Element> {
        let element = element(&config.factory, name)?;
        apply_element_properties(&element, &config.properties)?;
        Ok(element)
    }

    fn apply_element_properties(
        element: &gst::Element,
        properties: &BTreeMap<String, toml::Value>,
    ) -> Result<()> {
        for (key, value) in properties {
            let rendered = property_value_as_string(value)?;
            element.set_property_from_str(key, &rendered);
        }
        Ok(())
    }

    fn property_value_as_string(value: &toml::Value) -> Result<String> {
        match value {
            toml::Value::String(value) => Ok(value.clone()),
            toml::Value::Integer(value) => Ok(value.to_string()),
            toml::Value::Float(value) => Ok(value.to_string()),
            toml::Value::Boolean(value) => Ok(value.to_string()),
            toml::Value::Datetime(value) => Ok(value.to_string()),
            toml::Value::Array(_) | toml::Value::Table(_) => {
                bail!("nested arrays/tables are not supported in GStreamer property maps")
            }
        }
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

    fn hex_prefix(bytes: &[u8]) -> String {
        bytes
            .iter()
            .take(DEBUG_PREFIX_LEN)
            .map(|byte| format!("{byte:02x}"))
            .collect::<Vec<_>>()
            .join(" ")
    }

    fn appsrc(name: &str, caps: &gst::Caps) -> Result<gst_app::AppSrc> {
        let source = element("appsrc", name)?
            .downcast::<gst_app::AppSrc>()
            .map_err(|_| anyhow!("GStreamer appsrc element has an unexpected type"))?;
        source.set_caps(Some(caps));
        source.set_property("is-live", true);
        source.set_property("format", gst::Format::Time);
        source.set_property("block", false);
        Ok(source)
    }

    fn element(factory: &str, name: &str) -> Result<gst::Element> {
        gst::ElementFactory::make(factory)
            .name(name)
            .build()
            .with_context(|| format!("create GStreamer {factory} element"))
    }

    fn decode_audio_payload(payload: &[u8]) -> Result<AudioPayload<'_>> {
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
}

#[cfg(target_os = "linux")]
fn main() -> anyhow::Result<()> {
    linux::run()
}

#[cfg(not(target_os = "linux"))]
fn main() -> anyhow::Result<()> {
    anyhow::bail!("moqcast-linux-watch can only be built and run on Linux")
}
