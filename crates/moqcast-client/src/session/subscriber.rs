//! Subscriber session setup, audio/video reception, and lifecycle.

use anyhow::Result;
use moqcast_core::{CreateSessionResponse, SessionRole};
use moqcast_transport::media::MediaObject;
use std::time::Duration;

use super::{NativeClient, SessionRequest};
use crate::{
    native_client_capabilities, parse_native_signaling_event, NativeAudioProfile,
    NativeSignalingEvent, NativeSubscriberQoeReport, NativeVideoProfile, SignalingSocket,
    Subscriber,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeSubscriberSessionConfig {
    pub tenant_id: String,
    pub room_id: String,
    pub user_id: String,
    pub publisher_id: String,
    pub video_profiles: Vec<NativeVideoProfile>,
    pub audio_profiles: Vec<NativeAudioProfile>,
}

pub struct NativeSubscriberSession {
    session: CreateSessionResponse,
    video: Subscriber,
    audio_alias: Option<u64>,
    signaling: SignalingSocket,
}

#[derive(Debug)]
pub enum ReceivedMediaObject {
    Video(MediaObject),
    Audio(MediaObject),
}

impl NativeClient {
    pub async fn start_subscriber_session(
        &self,
        config: NativeSubscriberSessionConfig,
    ) -> Result<NativeSubscriberSession> {
        let session = self
            .create_session(SessionRequest {
                role: SessionRole::Subscriber,
                tenant_id: config.tenant_id,
                room_id: config.room_id,
                user_id: config.user_id,
                target_publisher_id: Some(config.publisher_id),
                capabilities: native_client_capabilities(
                    &config.video_profiles,
                    &config.audio_profiles,
                ),
            })
            .await?;
        let video_profile = config
            .video_profiles
            .first()
            .ok_or_else(|| anyhow::anyhow!("subscriber session requires a video profile"))?;
        // Note: the local `video_profile_is_allowed` gate is intentionally
        // skipped here. The signaling server already filtered the request's
        // `video_codecs` through `max_video_profile` and returned the
        // survivors as `allowed_video_profiles`; re-checking on the client
        // side just re-validates the SDK's own request and can never fail
        // when the request itself was accepted. Mirrors the Web viewer
        // (`BrowserSubscriber.subscribeTrack`), which performs no such check.
        let (mut video, signaling) = tokio::try_join!(
            self.connect_subscriber(&session, &video_profile.track),
            self.connect_signaling(&session),
        )?;
        let audio_alias = match config.audio_profiles.first() {
            Some(profile) => Some(video.subscribe_track(&profile.track).await?),
            None => None,
        };
        Ok(NativeSubscriberSession {
            session,
            video,
            audio_alias,
            signaling,
        })
    }
}

impl NativeSubscriberSession {
    pub fn session(&self) -> &CreateSessionResponse {
        &self.session
    }

    pub fn publisher_id(&self) -> &str {
        &self.session.namespace.publisher_id.0
    }

    pub fn endpoint(&self) -> &str {
        &self.session.endpoint
    }

    pub fn has_audio(&self) -> bool {
        self.audio_alias.is_some()
    }

    /// Returns `true` if the signaling WebSocket has been
    /// observed to be closed. Polling this in the shell's
    /// `tokio::select!` alongside `next()` lets the shell
    /// detect a signaling-only failure (e.g. overflow
    /// disconnect) even while media continues to flow.
    pub fn is_signaling_closed(&self) -> bool {
        self.signaling.is_closed()
    }

    /// Returns a future that resolves the first time the
    /// signaling I/O task observes a terminal state (wire
    /// error, overflow disconnect, peer close, or foreground
    /// drop). Used by the Android subscriber FFI to race
    /// `next()` against signaling death: if media is idle and
    /// signaling closes mid-call, the future resolves and the
    /// FFI returns `-1` instead of parking forever. The future
    /// is single-use; each call returns a fresh future. If
    /// the I/O task has already exited at the time of the
    /// call, the future resolves immediately.
    pub fn signaling_closed(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        self.signaling.signaling_closed()
    }

    pub async fn next(&mut self) -> Result<Option<ReceivedMediaObject>> {
        let audio_alias = self.audio_alias;
        Ok(self.video.next_with_alias().await.map(|(alias, object)| {
            if Some(alias) == audio_alias {
                ReceivedMediaObject::Audio(MediaObject::from_object(
                    moqcast_core::TrackName("audio".into()),
                    object,
                ))
            } else {
                ReceivedMediaObject::Video(MediaObject::from_object(
                    moqcast_core::TrackName("video".into()),
                    object,
                ))
            }
        }))
    }

    pub async fn send_qoe_report(&mut self, report: &NativeSubscriberQoeReport) -> Result<()> {
        let session_id = self.session.session_id.to_string();
        let publisher_id = self.publisher_id().to_string();
        self.signaling
            .send_qoe_report(report, &session_id, &publisher_id)
            .await
    }

    pub async fn request_keyframe(&mut self, track: &str, reason: &str) -> Result<()> {
        let publisher_id = self.publisher_id().to_string();
        let requested_by = self.session.session_id.to_string();
        self.signaling
            .request_keyframe(&publisher_id, track, reason, &requested_by)
            .await
    }

    pub async fn next_signaling_event(&mut self) -> Result<Option<NativeSignalingEvent>> {
        loop {
            let Some(text) = self.signaling.next_text().await? else {
                return Ok(None);
            };
            if let Some(event) = parse_native_signaling_event(&text)? {
                return Ok(Some(event));
            }
        }
    }

    pub async fn finish(self) -> Result<()> {
        self.signaling.close_and_drain(Duration::from_secs(2)).await
    }
}
