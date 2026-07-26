//! Minimal signaling domain service for the Web MVP.

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use hmac::{Hmac, Mac};
use moqcast_core::{
    CreateSessionRequest, CreateSessionResponse, Namespace, SelectedCapabilities, MOQ_DRAFT_VERSION,
};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::time::{SystemTime, UNIX_EPOCH};
use thiserror::Error;
use uuid::Uuid;

type HmacSha256 = Hmac<Sha256>;

pub struct SessionService {
    pub media_endpoint: String,
    pub media_certificate_hash: Option<Vec<u8>>,
    pub token_secret: Option<String>,
    pub token_ttl_seconds: u64,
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
            .unwrap_or_else(|_| unsigned_dev_token(session_id, request.role, &namespace));

        CreateSessionResponse {
            session_id,
            endpoint: self.media_endpoint.clone(),
            namespace,
            token,
            media_certificate_hash: self.media_certificate_hash.clone(),
            selected: SelectedCapabilities {
                transport: "webtransport".to_string(),
                moq_draft: MOQ_DRAFT_VERSION.to_string(),
                object_format: "encoded-frame".to_string(),
                video_codec: request
                    .capabilities
                    .video_codecs
                    .first()
                    .map(|codec| codec.codec.clone()),
                audio_codec: request
                    .capabilities
                    .audio_codecs
                    .first()
                    .map(|codec| codec.codec.clone()),
            },
        }
    }

    fn create_token(
        &self,
        session_id: Uuid,
        role: moqcast_core::SessionRole,
        namespace: &Namespace,
    ) -> Result<String, TokenError> {
        let Some(secret) = self
            .token_secret
            .as_deref()
            .filter(|secret| !secret.trim().is_empty())
        else {
            return Ok(unsigned_dev_token(session_id, role, namespace));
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MediaTokenClaims {
    pub session_id: Uuid,
    pub role: moqcast_core::SessionRole,
    pub tenant_id: String,
    pub room_id: String,
    pub publisher_id: String,
    pub exp: u64,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum TokenError {
    #[error("invalid token")]
    Invalid,
    #[error("invalid token signature")]
    InvalidSignature,
    #[error("expired token")]
    Expired,
    #[error("token serialization failed")]
    Serialization,
}

pub fn sign_media_token(claims: &MediaTokenClaims, secret: &str) -> Result<String, TokenError> {
    let payload = serde_json::to_vec(claims).map_err(|_| TokenError::Serialization)?;
    let payload = URL_SAFE_NO_PAD.encode(payload);
    let signature = sign_payload(payload.as_bytes(), secret.as_bytes());
    Ok(format!(
        "mct1.{payload}.{}",
        URL_SAFE_NO_PAD.encode(signature)
    ))
}

pub fn verify_media_token(
    token: &str,
    secret: Option<&str>,
) -> Result<MediaTokenClaims, TokenError> {
    if let Some(secret) = secret.filter(|secret| !secret.trim().is_empty()) {
        verify_signed_token(token, secret)
    } else {
        parse_unsigned_dev_token(token)
    }
}

fn verify_signed_token(token: &str, secret: &str) -> Result<MediaTokenClaims, TokenError> {
    let body = token.strip_prefix("mct1.").ok_or(TokenError::Invalid)?;
    let (payload, signature) = body.split_once('.').ok_or(TokenError::Invalid)?;
    let expected = sign_payload(payload.as_bytes(), secret.as_bytes());
    let actual = URL_SAFE_NO_PAD
        .decode(signature.as_bytes())
        .map_err(|_| TokenError::Invalid)?;
    if expected.as_slice() != actual.as_slice() {
        return Err(TokenError::InvalidSignature);
    }
    let payload = URL_SAFE_NO_PAD
        .decode(payload.as_bytes())
        .map_err(|_| TokenError::Invalid)?;
    let claims =
        serde_json::from_slice::<MediaTokenClaims>(&payload).map_err(|_| TokenError::Invalid)?;
    if claims.exp <= now_unix_seconds() {
        return Err(TokenError::Expired);
    }
    Ok(claims)
}

fn unsigned_dev_token(
    session_id: Uuid,
    role: moqcast_core::SessionRole,
    namespace: &Namespace,
) -> String {
    format!(
        "mcdev.role={};tenant={};room={};publisher={};session={}",
        role_name(role),
        namespace.tenant_id,
        namespace.room_id.0,
        namespace.publisher_id.0,
        session_id
    )
}

fn parse_unsigned_dev_token(token: &str) -> Result<MediaTokenClaims, TokenError> {
    let body = token.strip_prefix("mcdev.").ok_or(TokenError::Invalid)?;
    let fields = body
        .split(';')
        .filter_map(|part| {
            let (key, value) = part.split_once('=')?;
            Some((key, value))
        })
        .collect::<std::collections::HashMap<_, _>>();
    let role = match fields.get("role").copied() {
        Some("publisher") => moqcast_core::SessionRole::Publisher,
        Some("subscriber") => moqcast_core::SessionRole::Subscriber,
        _ => return Err(TokenError::Invalid),
    };
    let session_id = fields
        .get("session")
        .and_then(|value| Uuid::parse_str(value).ok())
        .ok_or(TokenError::Invalid)?;
    let tenant_id = fields.get("tenant").ok_or(TokenError::Invalid)?.to_string();
    let room_id = fields.get("room").ok_or(TokenError::Invalid)?.to_string();
    let publisher_id = fields
        .get("publisher")
        .ok_or(TokenError::Invalid)?
        .to_string();
    if tenant_id.is_empty() || room_id.is_empty() || publisher_id.is_empty() {
        return Err(TokenError::Invalid);
    }
    Ok(MediaTokenClaims {
        session_id,
        role,
        tenant_id,
        room_id,
        publisher_id,
        exp: u64::MAX,
    })
}

fn sign_payload(payload: &[u8], secret: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(secret).expect("HMAC accepts any key length");
    mac.update(payload);
    mac.finalize().into_bytes().to_vec()
}

fn now_unix_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn role_name(role: moqcast_core::SessionRole) -> &'static str {
    match role {
        moqcast_core::SessionRole::Publisher => "publisher",
        moqcast_core::SessionRole::Subscriber => "subscriber",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use moqcast_core::{RoomId, SessionRole, UserId};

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

        assert_eq!(error, TokenError::InvalidSignature);
    }

    #[test]
    fn unsigned_dev_token_round_trips_without_secret() {
        let namespace = Namespace {
            tenant_id: "demo".to_string(),
            room_id: RoomId("live_123".to_string()),
            publisher_id: UserId("web_pub".to_string()),
        };
        let session_id = Uuid::new_v4();
        let token = unsigned_dev_token(session_id, SessionRole::Subscriber, &namespace);
        let verified = verify_media_token(&token, None).expect("verify dev token");

        assert_eq!(verified.session_id, session_id);
        assert_eq!(verified.role, SessionRole::Subscriber);
        assert_eq!(verified.room_id, "live_123");
    }
}
