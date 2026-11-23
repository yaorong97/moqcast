//! Native watch client for the current MoqCast Web MVP.
//!
//! `moqcast-client` owns signaling and WebTransport. This native shell uses
//! GStreamer `appsrc` so each MoqCast object remains one encoded frame at the
//! decoder boundary. A TOML config file describes session, subscribed tracks,
//! decoder selection, and playout sinks.

#[cfg(any(
    target_os = "linux",
    all(target_os = "macos", target_arch = "aarch64"),
    test
))]
#[derive(Debug, clap::Parser)]
#[command(name = "moqcast-watch")]
struct Args {
    #[arg(long, default_value = moqcast_cli::platform::DEFAULT_WATCH_CONFIG)]
    config: std::path::PathBuf,
}

#[cfg(any(target_os = "linux", all(target_os = "macos", target_arch = "aarch64")))]
#[path = "watch/audio_output.rs"]
mod audio_output;

#[cfg(any(target_os = "linux", all(target_os = "macos", target_arch = "aarch64")))]
#[path = "watch/output_pipeline.rs"]
mod output_pipeline;

#[cfg(any(target_os = "linux", all(target_os = "macos", target_arch = "aarch64")))]
#[path = "watch/player.rs"]
mod player;

#[cfg(any(target_os = "linux", all(target_os = "macos", target_arch = "aarch64")))]
#[path = "watch/video_output.rs"]
mod video_output;

#[cfg(any(target_os = "linux", all(target_os = "macos", target_arch = "aarch64")))]
#[path = "watch/metrics.rs"]
mod watch_metrics;

#[cfg(any(target_os = "linux", all(target_os = "macos", target_arch = "aarch64")))]
mod app {
    use super::player::MediaPlayer;
    use super::watch_metrics::{MetricsSink, WatchMetrics};
    use super::Args;
    use anyhow::{anyhow, bail, Context, Result};
    use moqcast_base::shutdown::CtrlCSignal;
    use moqcast_cli::config::{load_watch_config, AudioWatchConfig, WatchConfig};
    use moqcast_client::{
        normalize_codec_name, NativeAudioProfile, NativeMediaJitterBuffer, NativeReconnectPolicy,
        NativeSubscriberSession, NativeSubscriberSessionConfig, NativeVideoProfile,
        ReceivedMediaObject,
    };
    use moqcast_core::PayloadKind;
    use std::time::{Duration, Instant};
    use tracing::debug;

    const QOE_REPORT_INTERVAL: Duration = Duration::from_secs(2);
    const KEYFRAME_REQUEST_MIN_INTERVAL: Duration = Duration::from_millis(800);
    const MEDIA_REORDER_WINDOW: usize = 3;
    const SIGNALING_CHECK_INTERVAL: Duration = Duration::from_secs(1);

    pub fn run(args: Args) -> Result<()> {
        let runtime =
            tokio::runtime::Runtime::new().context("failed to initialize Tokio runtime")?;
        runtime.block_on(watch(args))
    }

    async fn watch(args: Args) -> Result<()> {
        moqcast_base::logging::init_logging("watch", "moqcast_cli=info,moqcast_watch=info")?;
        let config = load_watch_config(&args.config)?;
        let ctrl_c = CtrlCSignal::listen();

        let client = config.session.common.client()?;
        let mut player = MediaPlayer::new(&config)?;
        if !config.video.enabled {
            bail!("video.enabled=false is not supported; the watch client requires a video track");
        }
        debug!(
            "connected to video track {} codec={}; waiting for a keyframe",
            config.video.track,
            normalize_codec_name(&config.video.codec)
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
        let mut metrics_sink = MetricsSink::from_env()?;
        let mut video_jitter = NativeMediaJitterBuffer::new_video(MEDIA_REORDER_WINDOW);
        let mut audio_jitter = NativeMediaJitterBuffer::new(MEDIA_REORDER_WINDOW);
        let mut last_keyframe_request = None;
        let mut qoe_tick = tokio::time::interval(QOE_REPORT_INTERVAL);
        qoe_tick.tick().await;
        let mut signaling_tick = tokio::time::interval(SIGNALING_CHECK_INTERVAL);
        let mut jitter_tick = tokio::time::interval(Duration::from_millis(10));
        loop {
            let object = tokio::select! {
                signal = ctrl_c.wait() => {
                    signal?;
                    return Ok(true);
                },
                object = subscriber_session.next() => object?,
                _ = jitter_tick.tick() => {
                    video_jitter.poll(Instant::now());
                    if video_jitter.waiting_for_keyframe() {
                        metrics.waiting_for_keyframe = true;
                        maybe_request_keyframe(subscriber_session, &config.video.track,
                            "video_dependency_gap", &mut last_keyframe_request).await?;
                    }
                    for object in audio_jitter.poll(Instant::now()) {
                        metrics.record_receive(&object.header, object.payload.len());
                        if let Err(error) = player.push_audio(&object.header, &object.payload) {
                            metrics.decode_errors = metrics.decode_errors.saturating_add(1);
                            eprintln!("audio playout rejected object: {error:#}");
                        } else { metrics.audio_frames = metrics.audio_frames.saturating_add(1); }
                    }
                    continue;
                }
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
                    metrics_sink.record_window(started_at, &report);
                    tokio::select! {
                        signal = ctrl_c.wait() => {
                            signal?;
                            return Ok(true);
                        },
                        result = subscriber_session.send_qoe_report(&report) => result?,
                    }
                    continue;
                }
                _ = signaling_tick.tick() => {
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
                    // Record on arrival, before the reorder buffer: samples
                    // taken after it cannot tell a missing object from one
                    // still held back waiting for its predecessor.
                    metrics_sink.record_object(
                        started_at,
                        "video",
                        &config.video.track,
                        &object.header,
                        object.payload.len(),
                    );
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
                    metrics_sink.record_object(
                        started_at,
                        "audio",
                        config
                            .audio
                            .as_ref()
                            .map(|a| a.track.as_str())
                            .unwrap_or("audio"),
                        &object.header,
                        object.payload.len(),
                    );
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
                other => {
                    // An object that matched neither arm is dropped without
                    // reaching a decoder. Sample it as `*-unmatched` instead of
                    // discarding it silently, so a kind/priority mismatch shows
                    // up in the metrics stream.
                    let (kind, track, header, len) = match &other {
                        ReceivedMediaObject::Video(object) => (
                            "video-unmatched",
                            config.video.track.as_str(),
                            &object.header,
                            object.payload.len(),
                        ),
                        ReceivedMediaObject::Audio(object) => (
                            "audio-unmatched",
                            config
                                .audio
                                .as_ref()
                                .map(|audio| audio.track.as_str())
                                .unwrap_or("audio"),
                            &object.header,
                            object.payload.len(),
                        ),
                    };
                    metrics_sink.record_object(started_at, kind, track, header, len);
                }
            }
        }
        Err(anyhow!("media connection closed"))
    }

    fn subscriber_session_config(config: &WatchConfig) -> NativeSubscriberSessionConfig {
        NativeSubscriberSessionConfig {
            tenant_id: config.session.common.tenant_id.clone(),
            room_id: config.session.common.room_id.clone(),
            user_id: config.session.common.user_id.clone(),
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
            codec: normalize_codec_name(&config.video.codec),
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

    fn normalized_audio_codec(config: &AudioWatchConfig) -> String {
        normalize_codec_name(&config.codec)
    }
}

#[cfg(any(target_os = "linux", all(target_os = "macos", target_arch = "aarch64")))]
fn main() -> anyhow::Result<()> {
    use clap::Parser;
    let args = Args::parse();
    moqcast_cli::platform::run(move || app::run(args))
}

#[cfg(not(any(target_os = "linux", all(target_os = "macos", target_arch = "aarch64"))))]
fn main() -> anyhow::Result<()> {
    anyhow::bail!("moqcast-watch supports Linux and macOS ARM64 only")
}

#[cfg(test)]
mod cli_tests {
    use super::Args;
    use clap::Parser;
    use std::path::Path;

    #[test]
    fn config_path_keeps_default_and_accepts_override() {
        let args = Args::try_parse_from(["moqcast-watch"]).unwrap();
        assert_eq!(
            args.config,
            Path::new(moqcast_cli::platform::DEFAULT_WATCH_CONFIG)
        );
        let args =
            Args::try_parse_from(["moqcast-watch", "--config", "custom-watch.toml"]).unwrap();
        assert_eq!(args.config, Path::new("custom-watch.toml"));
    }
}
