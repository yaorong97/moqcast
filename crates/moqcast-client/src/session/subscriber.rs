//! Subscriber session setup, audio/video reception, and lifecycle.

use anyhow::Result;
use moqcast_core::{CreateSessionResponse, SessionRole};
use moqcast_transport::media::MediaObject;

use super::{NativeClient, SessionRequest};
use crate::{
    native_client_capabilities, parse_native_signaling_event, video_profile_is_allowed,
    NativeAudioProfile, NativeSignalingEvent, NativeSubscriberQoeReport, NativeVideoProfile,
    SignalingSocket, Subscriber,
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
    audio: Option<Subscriber>,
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
        if !video_profile_is_allowed(&session, &video_profile.codec_capability()) {
            anyhow::bail!(
                "signaling server does not allow requested video profile {} {}x{}@{}fps {}bps",
                video_profile.codec,
                video_profile.width,
                video_profile.height,
                video_profile.fps,
                video_profile.bitrate_bps,
            );
        }
        let video = self
            .connect_subscriber(&session, &video_profile.track)
            .await?;
        let audio = match config.audio_profiles.first() {
            Some(profile) => Some(self.connect_subscriber(&session, &profile.track).await?),
            None => None,
        };
        let signaling = self.connect_signaling(&session).await?;
        Ok(NativeSubscriberSession {
            session,
            video,
            audio,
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
        self.audio.is_some()
    }

    pub async fn next(&mut self) -> Result<Option<ReceivedMediaObject>> {
        match self.audio.as_mut() {
            Some(audio) => {
                tokio::select! {
                    object = self.video.next() => Ok(object.map(|o| ReceivedMediaObject::Video(MediaObject::from_object(moqcast_core::TrackName("video".into()),o)))),
                    object = audio.next() => Ok(object.map(|o| ReceivedMediaObject::Audio(MediaObject::from_object(moqcast_core::TrackName("audio".into()),o)))),
                }
            }
            None => Ok(self.video.next().await.map(|o| {
                ReceivedMediaObject::Video(MediaObject::from_object(
                    moqcast_core::TrackName("video".into()),
                    o,
                ))
            })),
        }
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
        self.signaling.close().await
    }
}
