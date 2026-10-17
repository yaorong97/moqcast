//! Publisher session setup, track announcements, and lifecycle.

use anyhow::Result;
use moqcast_core::{
    CreateSessionResponse, MediaCongestionDecision, MediaCongestionPolicy, MediaCongestionState,
    MediaRateControlMode, MediaRateEstimate, MediaRatePolicy, SessionRole, TrackName,
};
use moqcast_transport::media::MediaObject;
use std::time::Duration;

use super::{NativeClient, SessionRequest};
use crate::{
    native_client_capabilities, parse_publisher_control_event, track_catalog_entries,
    video_profile_is_allowed, NativeAudioProfile, NativePendingMedia, NativePublishOutcome,
    NativePublisherControlEvent, NativePublisherTelemetryReport, NativeSenderController,
    NativeSenderControllerConfig, NativeTransportFeedback, NativeVideoProfile, Publisher,
    SignalingSocket, TrackCatalogEntry,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativePublisherSessionConfig {
    pub tenant_id: String,
    pub room_id: String,
    pub user_id: String,
    pub video_profiles: Vec<NativeVideoProfile>,
    pub audio_profiles: Vec<NativeAudioProfile>,
    pub sender_controller: NativeSenderControllerConfig,
}

pub struct NativePublisherSession {
    session: CreateSessionResponse,
    tracks: Vec<TrackCatalogEntry>,
    publisher: Publisher,
    signaling: SignalingSocket,
    tracks_published: bool,
}

impl NativeClient {
    pub async fn start_publisher_session(
        &self,
        config: NativePublisherSessionConfig,
    ) -> Result<NativePublisherSession> {
        let session = self
            .create_session(SessionRequest {
                role: SessionRole::Publisher,
                tenant_id: config.tenant_id,
                room_id: config.room_id,
                user_id: config.user_id,
                target_publisher_id: None,
                capabilities: native_client_capabilities(
                    &config.video_profiles,
                    &config.audio_profiles,
                ),
            })
            .await?;
        let sender_controller = NativeSenderController::with_policy(
            config.sender_controller,
            session.congestion_policy,
        );
        for profile in &config.video_profiles {
            if !video_profile_is_allowed(&session, &profile.codec_capability()) {
                anyhow::bail!(
                    "signaling server does not allow configured video profile {} {}x{}@{}fps {}bps",
                    profile.codec,
                    profile.width,
                    profile.height,
                    profile.fps,
                    profile.bitrate_bps,
                );
            }
        }
        let (mut publisher, signaling) = tokio::try_join!(
            self.connect_publisher_with_controller(&session, sender_controller),
            self.connect_signaling(&session),
        )?;
        let nominal_bitrate_bps = config
            .video_profiles
            .iter()
            .map(|profile| profile.bitrate_bps)
            .max()
            .unwrap_or(1);
        publisher.set_media_rate_policy(MediaRatePolicy::for_nominal_bitrate(nominal_bitrate_bps));
        let tracks = track_catalog_entries(
            &session.namespace,
            &config.video_profiles,
            &config.audio_profiles,
        );
        signaling.announce_tracks(&tracks, true).await?;
        // The signaling I/O task is owned by `SignalingSocket`
        // (started inside `SignalingSocket::connect`); it replies
        // to Ping frames and forwards Text frames through the
        // channel that `next_control_event` / `drain_signaling_once`
        // consume. No explicit reader task is required here.
        Ok(NativePublisherSession {
            session,
            tracks,
            publisher,
            signaling,
            tracks_published: true,
        })
    }
}

impl NativePublisherSession {
    pub fn session(&self) -> &CreateSessionResponse {
        &self.session
    }

    pub fn publisher_id(&self) -> &str {
        &self.session.namespace.publisher_id.0
    }

    pub fn endpoint(&self) -> &str {
        &self.session.endpoint
    }

    /// Returns `true` if the signaling WebSocket has been
    /// observed to be closed. Polling this from the FFI's media
    /// send path lets the Android publisher detect an inbound
    /// overflow (round-8 disconnect) or a peer RST while media
    /// keep flowing over the (independent) MOQT connection. The
    /// Kotlin side can then stop the encoder and trigger a
    /// reconnect.
    pub fn is_signaling_closed(&self) -> bool {
        self.signaling.is_closed()
    }

    pub async fn drain_signaling_once(&mut self) -> Result<Option<String>> {
        self.signaling.next_text().await
    }

    /// Non-blocking counterpart to `drain_signaling_once`.
    /// Returns the head of the inbound buffer, or `None` if
    /// the buffer is empty. Never parks. Used by the Android
    /// publisher FFI, which is called from a synchronized
    /// Kotlin call site and must not block waiting for a Text
    /// frame that may never arrive.
    pub async fn try_drain_signaling_once(&mut self) -> Result<Option<String>> {
        self.signaling.try_next_text().await
    }

    pub async fn next_control_event(&mut self) -> Result<Option<NativePublisherControlEvent>> {
        loop {
            let Some(text) = self.signaling.next_text().await? else {
                return Ok(None);
            };
            if let Some(event) = parse_publisher_control_event(&text)? {
                return Ok(Some(event));
            }
        }
    }

    pub async fn send(&mut self, object: &MediaObject) -> Result<()> {
        self.send_with_outcome(object).await.map(|_| ())
    }

    pub async fn send_with_outcome(
        &mut self,
        object: &MediaObject,
    ) -> Result<NativePublishOutcome> {
        self.publisher.send_with_outcome(object).await
    }

    pub fn congestion_decision(&self) -> MediaCongestionDecision {
        self.publisher.congestion_decision()
    }

    pub fn congestion_decision_for_state(
        &self,
        state: MediaCongestionState,
    ) -> MediaCongestionDecision {
        self.publisher.congestion_decision_for_state(state)
    }

    pub fn congestion_policy(&self) -> MediaCongestionPolicy {
        self.publisher.congestion_policy()
    }

    /// Returns the latest shared media rate recommendation, sampled as part of
    /// object publication. Shells decide whether to only record it (`shadow`)
    /// or apply it to an encoder (`enforced`).
    pub fn media_rate_estimate(&self) -> Option<&MediaRateEstimate> {
        self.publisher.media_rate_estimate()
    }

    pub fn set_current_video_bitrate_bps(&mut self, bitrate_bps: u32) {
        self.publisher.set_current_video_bitrate_bps(bitrate_bps);
    }

    pub fn set_pending_media(&mut self, pending: NativePendingMedia) {
        self.publisher.set_pending_media(pending);
    }

    pub fn pending_media(&self) -> NativePendingMedia {
        self.publisher.pending_media()
    }

    pub fn set_transport_feedback(&mut self, feedback: NativeTransportFeedback) {
        self.publisher.set_transport_feedback(feedback);
    }

    /// Local equivalent of the Web sender's `requireFreshVideoKeyframe`:
    /// sheds the in-flight subgroup for the given track and arms the
    /// dependency gate so the next video delta waits for a keyframe. The
    /// platform shell must then send a force-key-unit event to its
    /// encoder, just as the Web shell asks `VideoEncoder` for a new keyframe.
    /// Returns `true` when the SDK performed the shed; the shell must
    /// still ask its encoder for a fresh IDR.
    pub fn request_local_keyframe(&mut self, track: &str) -> bool {
        self.publisher
            .request_local_keyframe(&TrackName(track.to_string()))
    }

    /// Severe-congestion self-recovery path. Reserved for the SDK's own
    /// write-stall detection; platform shells should prefer
    /// `request_local_keyframe` so the two events stay observable in logs
    /// and metrics.
    pub fn promote_severe_after_writer_stall(&mut self) -> bool {
        self.publisher.promote_severe_after_writer_stall()
    }

    pub fn set_media_rate_control_mode(&mut self, mode: MediaRateControlMode) {
        self.publisher.set_media_rate_control_mode(mode);
    }

    pub fn set_media_rate_policy(&mut self, policy: MediaRatePolicy) {
        self.publisher.set_media_rate_policy(policy);
    }

    pub async fn finish(mut self) -> Result<()> {
        let publish_result = self.publisher.finish().await;
        let unannounce_result = self.unannounce_tracks().await;
        let close_result = self.signaling.close_and_drain(Duration::from_secs(2)).await;
        publish_result?;
        unannounce_result?;
        close_result
    }

    pub async fn send_telemetry(&mut self, report: &NativePublisherTelemetryReport) -> Result<()> {
        let session_id = self.session.session_id.to_string();
        let publisher_id = self.publisher_id().to_string();
        self.signaling
            .send_publisher_telemetry(report, &session_id, &publisher_id)
            .await
    }

    async fn unannounce_tracks(&mut self) -> Result<()> {
        if !self.tracks_published {
            return Ok(());
        }
        self.signaling.announce_tracks(&self.tracks, false).await?;
        self.tracks_published = false;
        Ok(())
    }
}
