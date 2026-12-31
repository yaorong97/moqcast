//! Native camera publisher for the current MoqCast Web MVP.
//!
//! GStreamer owns capture and encoding. A TOML config file describes session,
//! track names, source nodes, encoder selection, and media parameters so the
//! Native shell can swap platform-specific source and encoder nodes without
//! rewriting the publishing loop.

#[cfg(any(
    target_os = "linux",
    all(target_os = "macos", target_arch = "aarch64"),
    test
))]
#[derive(Debug, clap::Parser)]
#[command(name = "moqcast-publish")]
struct Args {
    #[arg(long, default_value = moqcast_cli::platform::DEFAULT_PUBLISH_CONFIG)]
    config: std::path::PathBuf,
}

#[cfg(any(target_os = "linux", all(target_os = "macos", target_arch = "aarch64")))]
#[path = "publish/audio_capture.rs"]
mod audio_capture;

#[cfg(any(target_os = "linux", all(target_os = "macos", target_arch = "aarch64")))]
#[path = "publish/camera.rs"]
mod camera;

#[cfg(any(target_os = "linux", all(target_os = "macos", target_arch = "aarch64")))]
#[path = "publish/capture.rs"]
mod capture;

#[cfg(any(target_os = "linux", all(target_os = "macos", target_arch = "aarch64")))]
#[path = "publish/encoder.rs"]
mod encoder;

#[cfg(any(target_os = "linux", all(target_os = "macos", target_arch = "aarch64")))]
#[path = "publish/sender.rs"]
mod sender;

#[cfg(any(target_os = "linux", all(target_os = "macos", target_arch = "aarch64")))]
#[path = "publish/video_adaptation.rs"]
mod video_adaptation;

#[cfg(any(target_os = "linux", all(target_os = "macos", target_arch = "aarch64")))]
#[path = "publish/video_capture.rs"]
mod video_capture;

#[cfg(any(target_os = "linux", all(target_os = "macos", target_arch = "aarch64")))]
mod app {
    use anyhow::{anyhow, Context, Result};
    use gstreamer as gst;
    use gstreamer::prelude::*;
    use moqcast_base::shutdown::CtrlCSignal;
    use moqcast_cli::config::{
        enabled_audio, load_publish_config, AudioEncodingConfig, PublishConfig,
    };
    use moqcast_client::{
        NativeAudioProfile, NativePublisherSession, NativePublisherSessionConfig,
        NativeReconnectPolicy, NativeSenderControllerConfig, NativeVideoProfile,
    };
    use moqcast_core::MediaRatePolicy;
    use std::sync::{atomic::AtomicUsize, Arc};
    use std::time::Duration;
    use tokio::sync::mpsc;
    use tracing::debug;

    use super::audio_capture::AudioCapture;
    use super::camera;
    use super::capture::{
        CapturedAudioFrame, CapturedVideoFrame, AUDIO_CAPTURE_QUEUE_CAPACITY,
        VIDEO_CAPTURE_QUEUE_CAPACITY,
    };
    use super::encoder::{normalized_audio_codec, normalized_video_codec};
    use super::sender::PublishSender;
    use super::video_capture::VideoCapture;
    use super::Args;

    const TELEMETRY_REPORT_INTERVAL: Duration = Duration::from_secs(10);

    pub fn run(args: Args) -> Result<()> {
        let runtime =
            tokio::runtime::Runtime::new().context("failed to initialize Tokio runtime")?;
        runtime.block_on(publish(args))
    }

    async fn publish(args: Args) -> Result<()> {
        moqcast_base::logging::init_logging("publish", "moqcast_cli=info,moqcast_publish=info")?;
        let config = load_publish_config(&args.config)?;
        let ctrl_c = CtrlCSignal::listen();

        let client = config.session.client()?;
        gst::init().context("initialize GStreamer")?;
        let camera = camera::build(&config.video)?;

        let (video_sender, video_receiver) = mpsc::channel(VIDEO_CAPTURE_QUEUE_CAPACITY);
        let (audio_sender, audio_receiver) = mpsc::channel(AUDIO_CAPTURE_QUEUE_CAPACITY);
        let queued_capture_bytes = Arc::new(AtomicUsize::new(0));
        let mut video_capture = VideoCapture::start(
            camera.upcast(),
            &config.video.encoding,
            video_sender,
            Arc::clone(&queued_capture_bytes),
        )?;
        let mut audio_capture = if audio_enabled(&config) {
            Some(AudioCapture::start(
                &config,
                audio_sender,
                Arc::clone(&queued_capture_bytes),
            )?)
        } else {
            None
        };

        debug!(
            "publishing video source={} codec={} {}x{}@{}fps bitrate={}bps rate_control={}{}",
            config.video.source.factory,
            normalized_video_codec(&config.video.encoding),
            config.video.encoding.width,
            config.video.encoding.height,
            config.video.encoding.fps,
            config.video.encoding.bitrate_bps,
            config.rate_control.mode.as_str(),
            if audio_enabled(&config) {
                format!(
                    " + audio {} {}Hz/{}ch",
                    normalized_audio_codec(audio_encoding(&config)?),
                    audio_encoding(&config)?.sample_rate,
                    audio_encoding(&config)?.channels
                )
            } else {
                String::new()
            }
        );
        let mut video_receiver = video_receiver;
        let mut audio_receiver = audio_receiver;
        let reconnect = NativeReconnectPolicy::default();
        let mut attempt = 0;
        let result = loop {
            let session = tokio::select! {
                signal = ctrl_c.wait() => break signal.map_err(Into::into),
                session = client.start_publisher_session(publisher_session_config(&config)?) => session,
            };
            match session {
                Ok(mut publisher_session) => {
                    attempt = 0;
                    let mut rate_policy =
                        MediaRatePolicy::for_nominal_bitrate(config.video.encoding.bitrate_bps);
                    // Match Web's enforced weak-uplink budget while keeping
                    // the configured encoder bitrate as the Native ceiling.
                    rate_policy.min_bitrate_bps = 100_000.min(rate_policy.max_bitrate_bps);
                    rate_policy.transport_reserve_bps = 96_000;
                    rate_policy.healthy_samples_before_increase = 3;
                    rate_policy.increase_factor = 1.5;
                    publisher_session.set_media_rate_policy(rate_policy);
                    publisher_session.set_media_rate_control_mode(config.rate_control.mode);
                    let bitrate =
                        video_capture.begin_session(publisher_session.congestion_policy());
                    publisher_session.set_current_video_bitrate_bps(bitrate);
                    debug!(
                        "publisher session connected publisher_id={}; endpoint={}; viewers can subscribe to {}",
                        publisher_session.publisher_id(),
                        publisher_session.endpoint(),
                        config.video.track,
                    );
                    let session_result = send_capture(
                        &mut video_receiver,
                        &mut audio_receiver,
                        &mut publisher_session,
                        &mut video_capture,
                        &config,
                        Arc::clone(&queued_capture_bytes),
                        &ctrl_c,
                    )
                    .await;
                    if session_result.as_ref().is_ok_and(|shutdown| *shutdown) {
                        // Ctrl+C is an explicit local shutdown. Stop the
                        // capture threads before dropping the WebTransport
                        // session instead of waiting for every pending FIN
                        // and signaling close handshake to complete.
                        video_capture.shutdown();
                        if let Some(capture) = audio_capture.as_mut() {
                            capture.shutdown();
                        }
                        drop(publisher_session);
                        break Ok(());
                    }
                    let finish_result = tokio::select! {
                        signal = ctrl_c.wait() => break signal.map_err(Into::into),
                        result = publisher_session.finish() => result,
                    };
                    match session_result {
                        Ok(_) => break finish_result,
                        Err(error) => eprintln!("publisher connection ended: {error:#}"),
                    }
                }
                Err(error) => eprintln!("publisher connection failed: {error:#}"),
            }
            let delay = reconnect.delay_for_attempt(attempt);
            attempt = attempt.saturating_add(1);
            eprintln!("retrying publisher session in {} ms", delay.as_millis());
            tokio::select! {
                signal = ctrl_c.wait() => break signal.map_err(Into::into),
                _ = tokio::time::sleep(delay) => {}
            }
        };

        video_capture.shutdown();
        if let Some(capture) = audio_capture.as_mut() {
            capture.shutdown();
        }
        result
    }

    async fn send_capture(
        video_samples: &mut mpsc::Receiver<CapturedVideoFrame>,
        audio_samples: &mut mpsc::Receiver<CapturedAudioFrame>,
        publisher_session: &mut NativePublisherSession,
        video_capture: &mut VideoCapture,
        config: &PublishConfig,
        queued_capture_bytes: Arc<AtomicUsize>,
        ctrl_c: &CtrlCSignal,
    ) -> Result<bool> {
        let mut sender = PublishSender::new(config, queued_capture_bytes)?;
        let mut telemetry_tick = tokio::time::interval(TELEMETRY_REPORT_INTERVAL);
        telemetry_tick.tick().await;

        loop {
            tokio::select! {
                signal = ctrl_c.wait() => {
                    signal?;
                    return Ok(true);
                }
                event = publisher_session.next_control_event() => {
                    sender.handle_control_event(event?, publisher_session, video_capture)?;
                }
                frame = video_samples.recv() => {
                    let queued_objects = video_samples.len().saturating_add(audio_samples.len());
                    if sender
                        .handle_video_frame(
                            frame,
                            queued_objects,
                            publisher_session,
                            video_capture,
                            ctrl_c,
                        )
                        .await?
                    {
                        return Ok(true);
                    }
                }
                frame = audio_samples.recv() => {
                    let queued_objects = video_samples.len().saturating_add(audio_samples.len());
                    if sender
                        .handle_audio_frame(
                            frame,
                            queued_objects,
                            publisher_session,
                            video_capture,
                            ctrl_c,
                        )
                        .await?
                    {
                        return Ok(true);
                    }
                }
                _ = telemetry_tick.tick() => {
                    if sender.report_telemetry(publisher_session, ctrl_c).await? {
                        return Ok(true);
                    }
                }
            }
        }
    }

    fn publisher_session_config(config: &PublishConfig) -> Result<NativePublisherSessionConfig> {
        Ok(NativePublisherSessionConfig {
            tenant_id: config.session.tenant_id.clone(),
            room_id: config.session.room_id.clone(),
            user_id: config.session.user_id.clone(),
            video_profiles: vec![video_profile(config)],
            audio_profiles: audio_profiles(config)?,
            sender_controller: NativeSenderControllerConfig {
                video_delta_transport_mode: config.transport.video_delta_mode.into(),
            },
        })
    }

    fn video_profile(config: &PublishConfig) -> NativeVideoProfile {
        NativeVideoProfile {
            track: config.video.track.clone(),
            codec: normalized_video_codec(&config.video.encoding),
            width: config.video.encoding.width,
            height: config.video.encoding.height,
            fps: config.video.encoding.fps,
            bitrate_bps: config.video.encoding.bitrate_bps,
        }
    }

    fn audio_profiles(config: &PublishConfig) -> Result<Vec<NativeAudioProfile>> {
        let Some(audio) = enabled_audio(config)? else {
            return Ok(Vec::new());
        };
        let encoding = audio.required_encoding()?;
        Ok(vec![NativeAudioProfile {
            track: audio.track.clone(),
            codec: normalized_audio_codec(encoding),
            sample_rate: encoding.sample_rate,
            channels: encoding.channels,
            bitrate_bps: Some(encoding.bitrate_bps),
        }])
    }

    fn audio_enabled(config: &PublishConfig) -> bool {
        matches!(config.audio.as_ref(), Some(audio) if audio.enabled)
    }

    fn audio_encoding(config: &PublishConfig) -> Result<&AudioEncodingConfig> {
        enabled_audio(config)?
            .and_then(|audio| audio.encoding.as_ref())
            .ok_or_else(|| anyhow!("audio encoding is not configured"))
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use std::thread;
        use std::time::Instant;

        #[test]
        #[ignore = "requires GStreamer runtime plugins: videotestsrc, x264enc, h264parse"]
        fn synthetic_capture_emits_annex_b_keyframes() {
            gst::init().expect("initialize GStreamer");
            let path =
                std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("config/publish_macos.toml");
            let mut config = load_publish_config(&path).unwrap();
            config.video.source.factory = "videotestsrc".into();
            config
                .video
                .source
                .properties
                .insert("is-live".into(), true.into());
            config.video.encoding.width = 320;
            config.video.encoding.height = 240;
            let (sender, mut receiver) = mpsc::channel(4);
            let camera = camera::build(&config.video).expect("build synthetic camera");
            let mut capture = VideoCapture::start(
                camera.upcast(),
                &config.video.encoding,
                sender,
                Arc::new(AtomicUsize::new(0)),
            )
            .expect("start synthetic H.264 capture");
            let deadline = Instant::now() + Duration::from_secs(10);
            let keyframe = loop {
                if let Ok(CapturedVideoFrame {
                    payload,
                    is_keyframe: true,
                    ..
                }) = receiver.try_recv()
                {
                    break payload;
                }
                assert!(
                    Instant::now() < deadline,
                    "no keyframe from synthetic capture"
                );
                thread::sleep(Duration::from_millis(10));
            };
            capture.shutdown();
            assert!(
                keyframe.starts_with(&[0, 0, 0, 1]) || keyframe.starts_with(&[0, 0, 1]),
                "expected Annex-B start code, got {:?}",
                &keyframe[..keyframe.len().min(8)]
            );
            // h264parse must repeat SPS/PPS with keyframes for late subscribers.
            assert!(
                keyframe
                    .windows(4)
                    .any(|w| w[..3] == [0, 0, 1] && w[3] & 0x1f == 7),
                "missing SPS"
            );
            assert!(
                keyframe
                    .windows(4)
                    .any(|w| w[..3] == [0, 0, 1] && w[3] & 0x1f == 8),
                "missing PPS"
            );
        }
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
    anyhow::bail!("moqcast-publish supports Linux and macOS ARM64 only")
}

#[cfg(test)]
mod cli_tests {
    use super::Args;
    use clap::Parser;
    use std::path::Path;

    #[test]
    fn config_path_keeps_default_and_accepts_override() {
        let args = Args::try_parse_from(["moqcast-publish"]).unwrap();
        assert_eq!(
            args.config,
            Path::new(moqcast_cli::platform::DEFAULT_PUBLISH_CONFIG)
        );
        let args =
            Args::try_parse_from(["moqcast-publish", "--config", "custom-publish.toml"]).unwrap();
        assert_eq!(args.config, Path::new("custom-publish.toml"));
    }
}
