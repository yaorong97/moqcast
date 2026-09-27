//! Native client session creation and publisher/subscriber lifecycles.

use anyhow::{Context, Result};
use moqcast_core::{
    ClientCapabilities, CreateSessionRequest, CreateSessionResponse, MediaCongestionDecision,
    MediaCongestionPolicy, MediaCongestionState, MediaRateControlMode, MediaRateEstimate,
    MediaRatePolicy, RoomId, SessionRole, UserId,
};
use moqcast_transport::MediaObject;
use reqwest::Url;
use wtransport::{ClientConfig, Endpoint};

use crate::transport::{establish_moqt_session, NativeConnection};
use crate::{
    native_client_capabilities, parse_native_signaling_event, parse_publisher_control_event,
    track_catalog_entries, video_profile_is_allowed, KeyframeRequestEvent, NativeAudioProfile,
    NativePendingMedia, NativePublishOutcome, NativePublisherControlEvent,
    NativePublisherTelemetryReport, NativeSenderController, NativeSenderControllerConfig,
    NativeSignalingEvent, NativeSubscriberQoeReport, NativeTransportFeedback, NativeVideoProfile,
    Publisher, PublisherTelemetryReportEvent, SignalingSocket, Subscriber,
    SubscriberQoeReportEvent, TrackCatalogEntry,
};
pub struct SessionRequest {
    pub role: SessionRole,
    pub tenant_id: String,
    pub room_id: String,
    pub user_id: String,
    pub target_publisher_id: Option<String>,
    pub capabilities: ClientCapabilities,
}

impl SessionRequest {
    pub fn into_wire(self) -> CreateSessionRequest {
        CreateSessionRequest {
            schema_version: moqcast_core::PROTOCOL_SCHEMA_VERSION,
            role: self.role,
            tenant_id: self.tenant_id,
            room_id: RoomId(self.room_id),
            user_id: UserId(self.user_id),
            target_publisher_id: self.target_publisher_id.map(UserId),
            capabilities: self.capabilities,
        }
    }
}

#[derive(Debug, Clone)]
pub struct NativeClientConfig {
    pub signaling_url: Url,
    /// Only use for the local Relay self-signed certificate.
    pub allow_insecure_certificate: bool,
}

impl NativeClientConfig {
    pub fn new(signaling_url: Url) -> Self {
        Self {
            signaling_url,
            allow_insecure_certificate: false,
        }
    }
}

pub struct NativeClient {
    http: reqwest::Client,
    config: NativeClientConfig,
}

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
    pub fn new(config: NativeClientConfig) -> Self {
        Self {
            http: reqwest::Client::new(),
            config,
        }
    }

    pub async fn create_session(&self, request: SessionRequest) -> Result<CreateSessionResponse> {
        let endpoint = self
            .config
            .signaling_url
            .join("v1/session")
            .context("invalid signaling URL")?;
        self.http
            .post(endpoint)
            .json(&request.into_wire())
            .send()
            .await
            .context("create signaling session request failed")?
            .error_for_status()
            .context("signaling rejected session request")?
            .json()
            .await
            .context("invalid signaling session response")
    }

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
        let mut publisher = self
            .connect_publisher_with_controller(&session, sender_controller)
            .await?;
        let nominal_bitrate_bps = config
            .video_profiles
            .iter()
            .map(|profile| profile.bitrate_bps)
            .max()
            .unwrap_or(1);
        publisher.set_media_rate_policy(MediaRatePolicy::for_nominal_bitrate(nominal_bitrate_bps));
        let mut signaling = self.connect_signaling(&session).await?;
        let tracks = track_catalog_entries(
            &session.namespace,
            &config.video_profiles,
            &config.audio_profiles,
        );
        signaling.announce_tracks(&tracks, true).await?;
        Ok(NativePublisherSession {
            session,
            tracks,
            publisher,
            signaling,
            tracks_published: true,
        })
    }

    pub async fn connect_publisher(&self, session: &CreateSessionResponse) -> Result<Publisher> {
        self.connect_publisher_with_controller(
            session,
            NativeSenderController::with_policy(
                NativeSenderControllerConfig::default(),
                session.congestion_policy,
            ),
        )
        .await
    }

    pub async fn connect_publisher_with_controller(
        &self,
        session: &CreateSessionResponse,
        controller: NativeSenderController,
    ) -> Result<Publisher> {
        ensure_supported_media_protocol(session)?;
        self.connect(session, false)
            .await?
            .into_publisher(session.namespace.clone(), controller)
            .await
    }

    /// Connects to the room event channel for track catalog and control events.
    pub async fn connect_signaling(
        &self,
        session: &CreateSessionResponse,
    ) -> Result<SignalingSocket> {
        ensure_supported_media_protocol(session)?;
        let mut url = self
            .config
            .signaling_url
            .join("v1/ws")
            .context("invalid signaling URL")?;
        match url.scheme() {
            "http" => url
                .set_scheme("ws")
                .map_err(|_| anyhow::anyhow!("set websocket scheme"))?,
            "https" => url
                .set_scheme("wss")
                .map_err(|_| anyhow::anyhow!("set secure websocket scheme"))?,
            _ => anyhow::bail!("signaling URL must use http or https"),
        }
        {
            let mut query = url.query_pairs_mut();
            query.append_pair("session_id", &session.session_id.to_string());
            query.append_pair("ticket", &session.signaling_ticket);
        }
        let (socket, _) = tokio_tungstenite::connect_async(url.as_str())
            .await
            .context("connect signaling websocket")?;
        Ok(SignalingSocket { socket })
    }

    pub async fn connect_subscriber(
        &self,
        session: &CreateSessionResponse,
        track: &str,
    ) -> Result<Subscriber> {
        ensure_supported_media_protocol(session)?;
        self.connect(session, true)
            .await?
            .into_subscriber(session.namespace.clone(), track)
            .await
    }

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

    pub async fn close_session(&self, session: &CreateSessionResponse) -> Result<()> {
        let endpoint = self
            .config
            .signaling_url
            .join(&format!("v1/session/{}", session.session_id))
            .context("invalid signaling URL")?;
        self.http
            .delete(endpoint)
            .bearer_auth(&session.token)
            .send()
            .await
            .context("close signaling session request failed")?
            .error_for_status()
            .context("signaling rejected session close")?;
        Ok(())
    }

    async fn connect(
        &self,
        session: &CreateSessionResponse,
        subscriber: bool,
    ) -> Result<NativeConnection> {
        let mut media_url = Url::parse(&session.endpoint).context("invalid media endpoint")?;
        {
            let mut query = media_url.query_pairs_mut();
            query.append_pair("token", &session.token);
            if subscriber {
                query.append_pair("role", "subscriber");
            }
        }

        let config = if self.config.allow_insecure_certificate {
            ClientConfig::builder()
                .with_bind_default()
                .with_no_cert_validation()
                .build()
        } else {
            ClientConfig::builder()
                .with_bind_default()
                .with_native_certs()
                .build()
        };
        let endpoint = Endpoint::client(config).context("create WebTransport endpoint")?;
        let connection = endpoint
            .connect(media_url.as_str())
            .await
            .context("connect WebTransport media session")?;
        let control_streams = establish_moqt_session(&connection).await?;
        Ok(NativeConnection {
            connection,
            endpoint,
            control_streams,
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

    pub async fn drain_signaling_once(&mut self) -> Result<Option<String>> {
        self.signaling.next_text().await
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

    pub fn set_media_rate_control_mode(&mut self, mode: MediaRateControlMode) {
        self.publisher.set_media_rate_control_mode(mode);
    }

    pub fn set_media_rate_policy(&mut self, policy: MediaRatePolicy) {
        self.publisher.set_media_rate_policy(policy);
    }

    pub async fn finish(mut self) -> Result<()> {
        let publish_result = self.publisher.finish().await;
        let unannounce_result = self.unannounce_tracks().await;
        let close_result = self.signaling.close().await;
        publish_result?;
        unannounce_result?;
        close_result
    }

    pub async fn send_telemetry(&mut self, report: &NativePublisherTelemetryReport) -> Result<()> {
        let session_id = self.session.session_id.to_string();
        let publisher_id = self.publisher_id().to_string();
        self.signaling
            .send_json(&PublisherTelemetryReportEvent {
                event_type: "publisher.telemetry.report",
                session_id: &session_id,
                publisher_id: &publisher_id,
                report,
            })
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
                    object = self.video.next() => Ok(object.map(ReceivedMediaObject::Video)),
                    object = audio.next() => Ok(object.map(ReceivedMediaObject::Audio)),
                }
            }
            None => Ok(self.video.next().await.map(ReceivedMediaObject::Video)),
        }
    }

    pub async fn send_qoe_report(&mut self, report: &NativeSubscriberQoeReport) -> Result<()> {
        let session_id = self.session.session_id.to_string();
        let publisher_id = self.publisher_id().to_string();
        self.signaling
            .send_json(&SubscriberQoeReportEvent {
                event_type: "subscriber.qoe.report",
                session_id: &session_id,
                publisher_id: &publisher_id,
                report,
            })
            .await
    }

    pub async fn request_keyframe(&mut self, track: &str, reason: &str) -> Result<()> {
        let publisher_id = self.publisher_id().to_string();
        let requested_by = self.session.session_id.to_string();
        self.signaling
            .send_json(&KeyframeRequestEvent {
                event_type: "video.keyframe.request",
                publisher_id: &publisher_id,
                track,
                reason,
                requested_by: &requested_by,
            })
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

pub(crate) fn ensure_supported_media_protocol(session: &CreateSessionResponse) -> Result<()> {
    let _ = session;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use moqcast_core::{
        ClientCapabilities, CreateSessionResponse, MediaCongestionPolicy, Namespace, RoomId,
        SessionRole, UserId, CURRENT_MEDIA_PROTOCOL, ENCODED_FRAME_OBJECT_FORMAT,
    };

    #[test]
    fn subscriber_request_preserves_target_publisher() {
        let request = SessionRequest {
            role: SessionRole::Subscriber,
            tenant_id: "demo".to_string(),
            room_id: "room".to_string(),
            user_id: "viewer".to_string(),
            target_publisher_id: Some("camera-01".to_string()),
            capabilities: ClientCapabilities {
                transports: vec!["webtransport".to_string()],
                moq_draft: "draft-18".to_string(),
                object_formats: vec![ENCODED_FRAME_OBJECT_FORMAT.to_string()],
                media_protocols: vec![CURRENT_MEDIA_PROTOCOL],
                video_codecs: Vec::new(),
                audio_codecs: Vec::new(),
                tracks: Vec::new(),
            },
        }
        .into_wire();
        assert_eq!(
            request.target_publisher_id,
            Some(UserId("camera-01".to_string()))
        );
    }

    #[test]
    fn subscriber_session_config_builds_wire_request() {
        let config = NativeSubscriberSessionConfig {
            tenant_id: "demo".to_string(),
            room_id: "room".to_string(),
            user_id: "viewer".to_string(),
            publisher_id: "camera-01".to_string(),
            video_profiles: vec![NativeVideoProfile {
                track: "camera/main/video".to_string(),
                codec: "VP8".to_string(),
                width: 1280,
                height: 720,
                fps: 30,
                bitrate_bps: 1_000_000,
            }],
            audio_profiles: vec![NativeAudioProfile {
                track: "microphone/main/audio".to_string(),
                codec: "Opus".to_string(),
                sample_rate: 48_000,
                channels: 2,
                bitrate_bps: None,
            }],
        };

        let request = SessionRequest {
            role: SessionRole::Subscriber,
            tenant_id: config.tenant_id,
            room_id: config.room_id,
            user_id: config.user_id,
            target_publisher_id: Some(config.publisher_id),
            capabilities: native_client_capabilities(
                &config.video_profiles,
                &config.audio_profiles,
            ),
        }
        .into_wire();

        assert_eq!(
            request.target_publisher_id,
            Some(UserId("camera-01".into()))
        );
        assert_eq!(
            request.capabilities.tracks,
            vec![
                moqcast_core::TrackName("camera/main/video".to_string()),
                moqcast_core::TrackName("microphone/main/audio".to_string())
            ]
        );
        assert_eq!(request.capabilities.video_codecs[0].codec, "vp8");
        assert_eq!(request.capabilities.audio_codecs[0].codec, "opus");
    }

    #[test]
    fn moqt_selection_is_accepted_before_connecting() {
        let session = CreateSessionResponse {
            schema_version: moqcast_core::PROTOCOL_SCHEMA_VERSION,
            session_id: "00000000-0000-0000-0000-000000000000"
                .parse()
                .expect("valid UUID"),
            endpoint: "https://relay.example.test/moq".to_string(),
            namespace: Namespace {
                tenant_id: "demo".to_string(),
                room_id: RoomId("room".to_string()),
                publisher_id: UserId("publisher".to_string()),
            },
            token: "mcdev.role=publisher;tenant=demo;room=room;publisher=publisher;session=x"
                .to_string(),
            signaling_ticket: "ticket".to_string(),
            media_certificate_hash: None,
            congestion_policy: MediaCongestionPolicy::default(),
            selected: moqcast_core::SelectedCapabilities {
                transport: "webtransport".to_string(),
                moq_draft: "draft-18".to_string(),
                object_format: ENCODED_FRAME_OBJECT_FORMAT.to_string(),
                media_protocol: moqcast_core::MediaProtocolVersion::Moqt,
                video_codec: None,
                audio_codec: None,
                allowed_video_profiles: Vec::new(),
            },
        };

        assert!(ensure_supported_media_protocol(&session).is_ok());
    }
}
