//! Minimal signaling domain service for the Web MVP.

use moqcast_core::{
    dev_media_token, sign_media_token, CreateSessionRequest, CreateSessionResponse,
    MediaCongestionPolicy, MediaProtocolVersion, MediaTokenClaims, MediaTokenError, Namespace,
    SelectedCapabilities, VideoCodecCapability, CURRENT_MEDIA_PROTOCOL,
    ENCODED_FRAME_OBJECT_FORMAT, MOQ_DRAFT_VERSION, PROTOCOL_SCHEMA_VERSION,
};
use rustls_pemfile::Item;
use sha2::{Digest, Sha256};
use std::time::{SystemTime, UNIX_EPOCH};
use std::{fs, io::Cursor, path::PathBuf};
use uuid::Uuid;

pub struct SessionService {
    pub media_endpoint: String,
    pub media_certificate_hash: Option<Vec<u8>>,
    pub media_cert_pem: Option<PathBuf>,
    pub token_secret: Option<String>,
    pub token_ttl_seconds: u64,
    /// Optional control-plane ceiling applied to every publisher capability.
    /// Omitted fields leave that dimension unrestricted.
    pub max_video_profile: VideoProfilePolicy,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VideoProfilePolicy {
    pub max_width: Option<u32>,
    pub max_height: Option<u32>,
    pub max_fps: Option<u32>,
    pub max_bitrate_bps: Option<u32>,
}

impl VideoProfilePolicy {
    fn allows(&self, profile: &VideoCodecCapability) -> bool {
        self.max_width.map_or(true, |value| profile.width <= value)
            && self
                .max_height
                .map_or(true, |value| profile.height <= value)
            && self.max_fps.map_or(true, |value| profile.fps <= value)
            && self
                .max_bitrate_bps
                .map_or(true, |value| profile.bitrate_bps <= value)
    }
}

impl SessionService {
    pub fn create_session(&self, request: CreateSessionRequest) -> CreateSessionResponse {
        let session_id = Uuid::new_v4();
        let namespace = Namespace {
            tenant_id: request.tenant_id,
            room_id: request.room_id,
            publisher_id: request.target_publisher_id.unwrap_or(request.user_id),
        };
        let token = self
            .create_token(session_id, request.role, &namespace)
            .unwrap_or_else(|_| dev_media_token(session_id, request.role, &namespace));

        let allowed_video_profiles = request
            .capabilities
            .video_codecs
            .iter()
            .filter(|profile| self.max_video_profile.allows(profile))
            .cloned()
            .collect::<Vec<_>>();

        CreateSessionResponse {
            schema_version: PROTOCOL_SCHEMA_VERSION,
            session_id,
            endpoint: self.media_endpoint.clone(),
            namespace,
            token,
            media_certificate_hash: self
                .media_certificate_hash
                .clone()
                .or_else(|| self.load_media_certificate_hash()),
            congestion_policy: MediaCongestionPolicy::default(),
            selected: SelectedCapabilities {
                transport: "webtransport".to_string(),
                moq_draft: MOQ_DRAFT_VERSION.to_string(),
                object_format: ENCODED_FRAME_OBJECT_FORMAT.to_string(),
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
        }
    }

    fn load_media_certificate_hash(&self) -> Option<Vec<u8>> {
        let cert_pem = self.media_cert_pem.as_ref()?;
        let bytes = fs::read(cert_pem).ok()?;
        let mut reader = Cursor::new(bytes);
        let cert = loop {
            match rustls_pemfile::read_one(&mut reader).ok()? {
                Some(Item::X509Certificate(cert)) => break cert,
                Some(_) => continue,
                None => return None,
            }
        };
        Some(Sha256::digest(cert.as_ref()).to_vec())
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
    use moqcast_core::{dev_media_token, verify_media_token, RoomId, SessionRole, UserId};

    fn claims() -> MediaTokenClaims {
        MediaTokenClaims {
            session_id: Uuid::new_v4(),
            role: SessionRole::Publisher,
            tenant_id: "demo".to_string(),
            room_id: "live_123".to_string(),
            publisher_id: "web_pub".to_string(),
            exp: now_unix_seconds() + 60,
        }
    }

    #[test]
    fn signed_media_token_round_trips() {
        let claims = claims();
        let token = sign_media_token(&claims, "secret").expect("sign token");
        let verified = verify_media_token(&token, Some("secret")).expect("verify token");

        assert_eq!(verified, claims);
    }

    #[test]
    fn signed_media_token_rejects_wrong_secret() {
        let token = sign_media_token(&claims(), "secret").expect("sign token");
        let error = verify_media_token(&token, Some("other")).expect_err("reject token");

        assert_eq!(error, MediaTokenError::InvalidSignature);
    }

    #[test]
    fn unsigned_dev_token_round_trips_without_secret() {
        let namespace = Namespace {
            tenant_id: "demo".to_string(),
            room_id: RoomId("live_123".to_string()),
            publisher_id: UserId("web_pub".to_string()),
        };
        let session_id = Uuid::new_v4();
        let token = dev_media_token(session_id, SessionRole::Subscriber, &namespace);
        let verified = verify_media_token(&token, None).expect("verify dev token");

        assert_eq!(verified.session_id, session_id);
        assert_eq!(verified.role, SessionRole::Subscriber);
        assert_eq!(verified.room_id, "live_123");
    }

    #[test]
    fn video_profile_policy_filters_session_capabilities() {
        let policy = VideoProfilePolicy {
            max_fps: Some(24),
            max_bitrate_bps: Some(800_000),
            ..VideoProfilePolicy::default()
        };
        let profiles = vec![
            VideoCodecCapability {
                codec: "vp8".to_string(),
                width: 1280,
                height: 720,
                fps: 30,
                bitrate_bps: 1_000_000,
            },
            VideoCodecCapability {
                codec: "vp8".to_string(),
                width: 1280,
                height: 720,
                fps: 24,
                bitrate_bps: 700_000,
            },
        ];
        assert_eq!(
            profiles
                .iter()
                .filter(|profile| policy.allows(profile))
                .cloned()
                .collect::<Vec<_>>(),
            vec![profiles[1].clone()]
        );
    }

    #[test]
    fn session_response_contains_only_allowed_video_profiles() {
        let service = SessionService {
            media_endpoint: "https://relay.example.test/moq".to_string(),
            media_certificate_hash: None,
            media_cert_pem: None,
            token_secret: None,
            token_ttl_seconds: 3600,
            max_video_profile: VideoProfilePolicy {
                max_fps: Some(24),
                max_bitrate_bps: Some(800_000),
                ..VideoProfilePolicy::default()
            },
        };
        let response = service.create_session(CreateSessionRequest {
            schema_version: PROTOCOL_SCHEMA_VERSION,
            role: SessionRole::Publisher,
            tenant_id: "demo".to_string(),
            room_id: RoomId("live_123".to_string()),
            user_id: UserId("web_pub".to_string()),
            target_publisher_id: None,
            capabilities: moqcast_core::ClientCapabilities {
                transports: vec!["webtransport".to_string()],
                moq_draft: MOQ_DRAFT_VERSION.to_string(),
                object_formats: vec![ENCODED_FRAME_OBJECT_FORMAT.to_string()],
                media_protocols: vec![CURRENT_MEDIA_PROTOCOL],
                video_codecs: vec![
                    VideoCodecCapability {
                        codec: "vp8".to_string(),
                        width: 1280,
                        height: 720,
                        fps: 30,
                        bitrate_bps: 1_000_000,
                    },
                    VideoCodecCapability {
                        codec: "vp8".to_string(),
                        width: 1280,
                        height: 720,
                        fps: 24,
                        bitrate_bps: 700_000,
                    },
                ],
                audio_codecs: Vec::new(),
                tracks: Vec::new(),
            },
        });

        assert_eq!(response.selected.allowed_video_profiles.len(), 1);
        assert_eq!(response.selected.video_codec.as_deref(), Some("vp8"));
        assert!(response
            .selected
            .allows_video_profile(&VideoCodecCapability {
                codec: "vp8".to_string(),
                width: 1280,
                height: 720,
                fps: 24,
                bitrate_bps: 700_000,
            }));
    }
}
