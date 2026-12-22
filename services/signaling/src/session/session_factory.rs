use moqcast_core::{
    dev_media_token, sign_media_token, CreateSessionRequest, CreateSessionResponse,
    MediaCongestionPolicy, MediaProtocolVersion, MediaTokenClaims, MediaTokenError, Namespace,
    SelectedCapabilities, VideoCodecCapability, CURRENT_MEDIA_PROTOCOL, MOQ_DRAFT_VERSION,
    OPAQUE_OBJECT_FORMAT, PROTOCOL_SCHEMA_VERSION,
};
use std::time::{SystemTime, UNIX_EPOCH};
use uuid::Uuid;

pub(crate) struct SessionFactory {
    pub(crate) media_endpoint: String,
    pub(crate) token_secret: Option<String>,
    pub(crate) token_ttl_seconds: u64,
    /// Optional control-plane ceiling applied to every publisher capability.
    /// Omitted fields leave that dimension unrestricted.
    pub(crate) max_video_profile: VideoProfilePolicy,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct VideoProfilePolicy {
    pub(crate) max_width: Option<u32>,
    pub(crate) max_height: Option<u32>,
    pub(crate) max_fps: Option<u32>,
    pub(crate) max_bitrate_bps: Option<u32>,
}

impl VideoProfilePolicy {
    fn allows(&self, profile: &VideoCodecCapability) -> bool {
        self.max_width.is_none_or(|value| profile.width <= value)
            && self.max_height.is_none_or(|value| profile.height <= value)
            && self.max_fps.is_none_or(|value| profile.fps <= value)
            && self
                .max_bitrate_bps
                .is_none_or(|value| profile.bitrate_bps <= value)
    }
}

impl SessionFactory {
    pub(super) fn create_session(
        &self,
        request: &CreateSessionRequest,
        media_certificate_hash: Option<[u8; 32]>,
    ) -> Result<CreateSessionResponse, MediaTokenError> {
        let session_id = Uuid::new_v4();
        let namespace = Namespace {
            tenant_id: request.tenant_id.clone(),
            room_id: request.room_id.clone(),
            publisher_id: request
                .target_publisher_id
                .as_ref()
                .unwrap_or(&request.user_id)
                .clone(),
        };
        let token = self.create_token(session_id, request.role, &namespace)?;

        let allowed_video_profiles = request
            .capabilities
            .video_codecs
            .iter()
            .filter(|profile| self.max_video_profile.allows(profile))
            .cloned()
            .collect::<Vec<_>>();

        Ok(CreateSessionResponse {
            schema_version: PROTOCOL_SCHEMA_VERSION,
            session_id,
            endpoint: self.media_endpoint.clone(),
            namespace,
            token,
            signaling_ticket: Uuid::new_v4().simple().to_string(),
            media_certificate_hash: media_certificate_hash.map(|hash| hash.to_vec()),
            congestion_policy: MediaCongestionPolicy::default(),
            selected: SelectedCapabilities {
                transport: "webtransport".to_string(),
                moq_draft: MOQ_DRAFT_VERSION.to_string(),
                object_format: OPAQUE_OBJECT_FORMAT.to_string(),
                media_protocol: select_media_protocol(&request.capabilities.media_protocols),
                video_codec: allowed_video_profiles
                    .first()
                    .map(|codec| codec.codec.clone()),
                audio_codec: request
                    .capabilities
                    .audio_codecs
                    .first()
                    .map(|codec| codec.codec.clone()),
                allowed_video_profiles,
            },
        })
    }

    fn create_token(
        &self,
        session_id: Uuid,
        role: moqcast_core::SessionRole,
        namespace: &Namespace,
    ) -> Result<String, MediaTokenError> {
        let Some(secret) = self
            .token_secret
            .as_deref()
            .filter(|secret| !secret.trim().is_empty())
        else {
            return Ok(dev_media_token(session_id, role, namespace));
        };
        let claims = MediaTokenClaims {
            session_id,
            role,
            tenant_id: namespace.tenant_id.clone(),
            room_id: namespace.room_id.0.clone(),
            publisher_id: namespace.publisher_id.0.clone(),
            exp: now_unix_seconds() + self.token_ttl_seconds.max(60),
        };
        sign_media_token(&claims, secret)
    }
}

fn select_media_protocol(supported: &[MediaProtocolVersion]) -> MediaProtocolVersion {
    supported
        .iter()
        .copied()
        .find(|protocol| *protocol == CURRENT_MEDIA_PROTOCOL)
        .unwrap_or(CURRENT_MEDIA_PROTOCOL)
}

fn now_unix_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::valid_session_request;
    use moqcast_core::{verify_media_token, SessionRole, UserId};

    fn factory() -> SessionFactory {
        SessionFactory {
            media_endpoint: "https://relay.example.test/moq".into(),
            token_secret: None,
            token_ttl_seconds: 3600,
            max_video_profile: VideoProfilePolicy::default(),
        }
    }

    #[test]
    fn session_tokens_preserve_identity_signing_configuration_and_ttl() {
        for secret in [None, Some("configured-media-secret")] {
            for role in [SessionRole::Publisher, SessionRole::Subscriber] {
                for (ttl, expected_ttl) in [(1, 60), (120, 120)] {
                    let mut factory = factory();
                    factory.token_secret = secret.map(str::to_owned);
                    factory.token_ttl_seconds = ttl;
                    let mut request = valid_session_request();
                    request.role = role;
                    if role == SessionRole::Subscriber {
                        request.target_publisher_id = Some(UserId("target-publisher".into()));
                    }
                    let expected_publisher = request
                        .target_publisher_id
                        .as_ref()
                        .unwrap_or(&request.user_id)
                        .0
                        .clone();
                    let before = now_unix_seconds();
                    let response = factory
                        .create_session(&request, None)
                        .expect("create session");
                    let after = now_unix_seconds();
                    let claims =
                        verify_media_token(&response.token, secret).expect("verify issued token");
                    assert_eq!(claims.session_id, response.session_id);
                    assert_eq!(claims.role, role);
                    assert_eq!(claims.tenant_id, request.tenant_id);
                    assert_eq!(claims.room_id, request.room_id.0);
                    assert_eq!(claims.publisher_id, expected_publisher);
                    assert_eq!(claims.namespace(), response.namespace);
                    if secret.is_some() {
                        assert!(
                            (before + expected_ttl..=after + expected_ttl).contains(&claims.exp)
                        );
                    } else {
                        assert_eq!(claims.exp, u64::MAX);
                    }
                }
            }
        }
    }

    #[test]
    fn session_response_contains_only_allowed_video_profiles() {
        let mut factory = factory();
        factory.max_video_profile = VideoProfilePolicy {
            max_width: Some(1280),
            max_height: Some(720),
            max_fps: Some(24),
            max_bitrate_bps: Some(800_000),
        };
        let mut request = valid_session_request();
        let allowed = VideoCodecCapability {
            codec: "vp8".into(),
            width: 1280,
            height: 720,
            fps: 24,
            bitrate_bps: 700_000,
        };
        // Each rejected profile exceeds only one limit, so one working
        // dimension cannot hide a missing check in another dimension.
        let rejected = [
            VideoCodecCapability {
                width: 1920,
                ..allowed.clone()
            },
            VideoCodecCapability {
                height: 1080,
                ..allowed.clone()
            },
            VideoCodecCapability {
                fps: 30,
                ..allowed.clone()
            },
            VideoCodecCapability {
                bitrate_bps: 1_000_000,
                ..allowed.clone()
            },
        ];
        request.capabilities.video_codecs =
            rejected.iter().cloned().chain([allowed.clone()]).collect();
        let response = factory
            .create_session(&request, None)
            .expect("create session response");

        assert_eq!(
            response.selected.allowed_video_profiles,
            vec![allowed.clone()]
        );
        assert_eq!(response.selected.video_codec.as_deref(), Some("vp8"));
        assert!(response.selected.allows_video_profile(&allowed));
        for profile in rejected {
            assert!(!response.selected.allows_video_profile(&profile));
        }
    }
}
