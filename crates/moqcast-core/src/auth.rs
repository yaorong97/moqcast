use crate::{is_valid_namespace_component, Namespace, RoomId, UserId};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use hmac::{Hmac, Mac};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::time::{SystemTime, UNIX_EPOCH};
use thiserror::Error;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SessionRole {
    Publisher,
    Subscriber,
}

type HmacSha256 = Hmac<Sha256>;

/// Claims shared by Signaling (issuer) and Relay (verifier).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MediaTokenClaims {
    pub session_id: Uuid,
    pub role: SessionRole,
    pub tenant_id: String,
    pub room_id: String,
    pub publisher_id: String,
    pub exp: u64,
}

impl MediaTokenClaims {
    pub fn namespace(&self) -> Namespace {
        Namespace {
            tenant_id: self.tenant_id.clone(),
            room_id: RoomId(self.room_id.clone()),
            publisher_id: UserId(self.publisher_id.clone()),
        }
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum MediaTokenError {
    #[error("invalid token")]
    Invalid,
    #[error("invalid token signature")]
    InvalidSignature,
    #[error("expired token")]
    Expired,
    #[error("token serialization failed")]
    Serialization,
}

pub fn sign_media_token(
    claims: &MediaTokenClaims,
    secret: &str,
) -> Result<String, MediaTokenError> {
    let payload = serde_json::to_vec(claims).map_err(|_| MediaTokenError::Serialization)?;
    let payload = URL_SAFE_NO_PAD.encode(payload);
    let signature = sign_token_payload(payload.as_bytes(), secret.as_bytes());
    Ok(format!(
        "mct1.{payload}.{}",
        URL_SAFE_NO_PAD.encode(signature)
    ))
}

/// Verifies a production `mct1` HMAC token when `secret` is configured. In
/// local development without a secret it accepts only the explicit `mcdev`
/// token format, never unsigned production tokens.
pub fn verify_media_token(
    token: &str,
    secret: Option<&str>,
) -> Result<MediaTokenClaims, MediaTokenError> {
    match secret.filter(|secret| !secret.trim().is_empty()) {
        Some(secret) => verify_signed_media_token(token, secret),
        None => parse_dev_media_token(token),
    }
}

pub fn dev_media_token(session_id: Uuid, role: SessionRole, namespace: &Namespace) -> String {
    format!(
        "mcdev.role={};tenant={};room={};publisher={};session={}",
        match role {
            SessionRole::Publisher => "publisher",
            SessionRole::Subscriber => "subscriber",
        },
        namespace.tenant_id,
        namespace.room_id.0,
        namespace.publisher_id.0,
        session_id
    )
}

fn verify_signed_media_token(
    token: &str,
    secret: &str,
) -> Result<MediaTokenClaims, MediaTokenError> {
    let body = token
        .strip_prefix("mct1.")
        .ok_or(MediaTokenError::Invalid)?;
    let (payload, signature) = body.split_once('.').ok_or(MediaTokenError::Invalid)?;
    let actual = URL_SAFE_NO_PAD
        .decode(signature.as_bytes())
        .map_err(|_| MediaTokenError::Invalid)?;
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts any key length");
    mac.update(payload.as_bytes());
    if mac.verify_slice(&actual).is_err() {
        return Err(MediaTokenError::InvalidSignature);
    }
    let payload = URL_SAFE_NO_PAD
        .decode(payload.as_bytes())
        .map_err(|_| MediaTokenError::Invalid)?;
    let claims = serde_json::from_slice::<MediaTokenClaims>(&payload)
        .map_err(|_| MediaTokenError::Invalid)?;
    if !claims_have_valid_namespace(&claims) {
        return Err(MediaTokenError::Invalid);
    }
    if claims.exp <= unix_seconds() {
        return Err(MediaTokenError::Expired);
    }
    Ok(claims)
}

fn parse_dev_media_token(token: &str) -> Result<MediaTokenClaims, MediaTokenError> {
    let body = token
        .strip_prefix("mcdev.")
        .ok_or(MediaTokenError::Invalid)?;
    let fields = body
        .split(';')
        .filter_map(|part| part.split_once('='))
        .collect::<std::collections::HashMap<_, _>>();
    let role = match fields.get("role").copied() {
        Some("publisher") => SessionRole::Publisher,
        Some("subscriber") => SessionRole::Subscriber,
        _ => return Err(MediaTokenError::Invalid),
    };
    let session_id = fields
        .get("session")
        .and_then(|value| Uuid::parse_str(value).ok())
        .ok_or(MediaTokenError::Invalid)?;
    let tenant_id = fields
        .get("tenant")
        .ok_or(MediaTokenError::Invalid)?
        .to_string();
    let room_id = fields
        .get("room")
        .ok_or(MediaTokenError::Invalid)?
        .to_string();
    let publisher_id = fields
        .get("publisher")
        .ok_or(MediaTokenError::Invalid)?
        .to_string();
    if !is_valid_namespace_component(&tenant_id)
        || !is_valid_namespace_component(&room_id)
        || !is_valid_namespace_component(&publisher_id)
    {
        return Err(MediaTokenError::Invalid);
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

fn claims_have_valid_namespace(claims: &MediaTokenClaims) -> bool {
    is_valid_namespace_component(&claims.tenant_id)
        && is_valid_namespace_component(&claims.room_id)
        && is_valid_namespace_component(&claims.publisher_id)
}

fn sign_token_payload(payload: &[u8], secret: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(secret).expect("HMAC accepts any key length");
    mac.update(payload);
    mac.finalize().into_bytes().to_vec()
}

fn unix_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}
