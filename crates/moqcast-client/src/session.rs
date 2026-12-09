//! Native client configuration, HTTP session requests, and connection coordination.

mod publisher;
mod subscriber;

pub use publisher::{NativePublisherSession, NativePublisherSessionConfig};
pub use subscriber::{NativeSubscriberSession, NativeSubscriberSessionConfig, ReceivedMediaObject};

use anyhow::{Context, Result};
use moqcast_core::{
    ClientCapabilities, CreateSessionRequest, CreateSessionResponse, RoomId, SessionRole, UserId,
};

use reqwest::Url;

use crate::transport::NativeConnection;
use crate::{
    NativeSenderController, NativeSenderControllerConfig, Publisher, SignalingSocket, Subscriber,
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

impl NativeClient {
    pub fn new(config: NativeClientConfig) -> Self {
        Self {
            http: reqwest::Client::new(),
            config,
        }
    }

    fn ensure_supported_protocol(&self, session: &CreateSessionResponse) -> Result<()> {
        ensure_supported_media_protocol(session)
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
        self.ensure_supported_protocol(session)?;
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
        self.ensure_supported_protocol(session)?;
        SignalingSocket::connect(&self.config.signaling_url, session).await
    }

    pub async fn connect_subscriber(
        &self,
        session: &CreateSessionResponse,
        track: &str,
    ) -> Result<Subscriber> {
        self.ensure_supported_protocol(session)?;
        self.connect(session, true)
            .await?
            .into_subscriber(session.namespace.clone(), track, true)
            .await
    }

    /// Subscribe only to new live objects. Use this for transparent forwarding:
    /// a subscription fill snapshot does not carry the original subgroup FIN/RESET
    /// and cannot safely be republished as if it were a live subgroup stream.
    pub async fn connect_live_subscriber(
        &self,
        session: &CreateSessionResponse,
        track: &str,
    ) -> Result<Subscriber> {
        self.ensure_supported_protocol(session)?;
        self.connect(session, true)
            .await?
            .into_subscriber(session.namespace.clone(), track, false)
            .await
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
        NativeConnection::connect(session, subscriber, self.config.allow_insecure_certificate).await
    }
}

pub(crate) fn ensure_supported_media_protocol(session: &CreateSessionResponse) -> Result<()> {
    anyhow::ensure!(
        session.selected.transport == "webtransport" && session.selected.moq_draft == "draft-23",
        "unsupported MOQT draft or transport"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{native_client_capabilities, NativeAudioProfile, NativeVideoProfile};
    use moqcast_core::{
        ClientCapabilities, CreateSessionResponse, MediaCongestionPolicy, Namespace, RoomId,
        SessionRole, UserId, CURRENT_MEDIA_PROTOCOL, OPAQUE_OBJECT_FORMAT,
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
                moq_draft: "draft-23".to_string(),
                object_formats: vec![OPAQUE_OBJECT_FORMAT.to_string()],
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
                codec: "H264".to_string(),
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
        assert_eq!(request.capabilities.video_codecs[0].codec, "h264");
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
                moq_draft: "draft-23".to_string(),
                object_format: OPAQUE_OBJECT_FORMAT.to_string(),
                media_protocol: moqcast_core::MediaProtocolVersion::Moqt,
                video_codec: None,
                audio_codec: None,
                allowed_video_profiles: Vec::new(),
            },
        };

        assert!(ensure_supported_media_protocol(&session).is_ok());
        let client = NativeClient::new(NativeClientConfig::new(
            "https://relay.example.test".parse().unwrap(),
        ));
        let mut opaque_session = session.clone();
        opaque_session.selected.object_format = "opaque-test".into();
        assert!(ensure_supported_media_protocol(&opaque_session).is_ok());
        assert!(client.ensure_supported_protocol(&opaque_session).is_ok());

        let mut unsupported = session.clone();
        unsupported.selected.moq_draft = "draft-16".into();
        let error = ensure_supported_media_protocol(&unsupported).unwrap_err();
        assert!(error.to_string().contains("unsupported MOQT draft"));
    }
}
