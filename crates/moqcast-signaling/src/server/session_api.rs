use super::{
    auth::{
        apply_trusted_identity, bearer_token, claims_match_session_record,
        trusted_identity_for_session_creation, verified_session_claims,
    },
    lifecycle::finalize_session_record,
    state::AppState,
};
use axum::{
    extract::{Path, State},
    http::{
        header::{CACHE_CONTROL, PRAGMA},
        HeaderMap, StatusCode,
    },
    Json,
};
use moqcast_core::{
    is_valid_namespace_component, CreateSessionRequest, CreateSessionResponse,
    CURRENT_MEDIA_PROTOCOL, ENCODED_FRAME_OBJECT_FORMAT, MOQ_DRAFT_VERSION,
};
use rustls_pemfile::Item;
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::Cursor,
    path::PathBuf,
    time::{Duration, Instant},
};
use uuid::Uuid;

const MAX_CAPABILITY_LIST: usize = 32;
pub(super) const MAX_VIDEO_WIDTH: u32 = 16_384;
const MAX_VIDEO_HEIGHT: u32 = 16_384;
const MAX_VIDEO_FPS: u32 = 240;
const MAX_VIDEO_BITRATE_BPS: u32 = 200_000_000;

fn parse_certificate_hash(input: &str) -> anyhow::Result<Vec<u8>> {
    let trimmed = input.trim();

    if trimmed.starts_with('[') {
        let bytes = trimmed
            .trim_matches(|value| value == '[' || value == ']')
            .split(',')
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(|value| {
                value
                    .parse::<u8>()
                    .map_err(|error| anyhow::anyhow!("invalid certificate hash byte: {error}"))
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        ensure_sha256_hash(&bytes)?;
        return Ok(bytes);
    }

    if trimmed.contains(',') {
        let bytes = trimmed
            .split(',')
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(|value| {
                value
                    .parse::<u8>()
                    .map_err(|error| anyhow::anyhow!("invalid certificate hash byte: {error}"))
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        ensure_sha256_hash(&bytes)?;
        return Ok(bytes);
    }

    let hex = trimmed
        .chars()
        .filter(|value| value.is_ascii_hexdigit())
        .collect::<String>();
    if hex.len() != 64 {
        anyhow::bail!("certificate hash must be 32 bytes or 64 hex characters");
    }

    let mut bytes = Vec::with_capacity(32);
    for index in (0..hex.len()).step_by(2) {
        bytes.push(u8::from_str_radix(&hex[index..index + 2], 16)?);
    }
    ensure_sha256_hash(&bytes)?;
    Ok(bytes)
}

fn ensure_sha256_hash(bytes: &[u8]) -> anyhow::Result<()> {
    if bytes.len() != 32 {
        anyhow::bail!("certificate hash must be 32 bytes");
    }
    Ok(())
}

pub(super) async fn load_media_certificate_hash(
    configured_hash: Option<&str>,
    cert_pem: &PathBuf,
) -> anyhow::Result<Option<Vec<u8>>> {
    if let Some(value) = configured_hash.filter(|value| !value.trim().is_empty()) {
        return Ok(Some(parse_certificate_hash(value)?));
    }
    if !cert_pem.exists() {
        return Ok(None);
    }

    let bytes = fs::read(cert_pem)?;
    let mut reader = Cursor::new(bytes);
    let cert = loop {
        match rustls_pemfile::read_one(&mut reader)? {
            Some(Item::X509Certificate(cert)) => break cert,
            Some(_) => continue,
            None => anyhow::bail!("no certificate found in {}", cert_pem.display()),
        }
    };
    let digest = Sha256::digest(cert.as_ref());
    Ok(Some(digest.to_vec()))
}

pub(super) async fn create_session(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(mut request): Json<CreateSessionRequest>,
) -> Result<
    (
        [(&'static str, &'static str); 2],
        Json<CreateSessionResponse>,
    ),
    StatusCode,
> {
    if let Some(identity) = trusted_identity_for_session_creation(&state, &headers)? {
        apply_trusted_identity(&mut request, identity);
    }
    validate_session_request(&request)?;
    let response = state.session_service.create_session(request.clone());
    let expires_at = Instant::now()
        .checked_add(Duration::from_secs(state.session_service.token_ttl_seconds))
        .unwrap_or_else(Instant::now);
    let _ = state
        .sessions
        .lock()
        .map(|mut sessions| sessions.insert(&request, &response, expires_at));
    Ok((
        [
            (CACHE_CONTROL.as_str(), "no-store"),
            (PRAGMA.as_str(), "no-cache"),
        ],
        Json(response),
    ))
}

pub(super) fn validate_session_request(request: &CreateSessionRequest) -> Result<(), StatusCode> {
    if request.schema_version != moqcast_core::PROTOCOL_SCHEMA_VERSION {
        return Err(StatusCode::BAD_REQUEST);
    }
    validate_identifier(&request.tenant_id)?;
    validate_identifier(&request.room_id.0)?;
    validate_identifier(&request.user_id.0)?;
    if let Some(publisher_id) = request.target_publisher_id.as_ref() {
        validate_identifier(&publisher_id.0)?;
    }
    let capabilities = &request.capabilities;
    if capabilities.transports.len() > MAX_CAPABILITY_LIST
        || capabilities.object_formats.len() > MAX_CAPABILITY_LIST
        || capabilities.media_protocols.len() > MAX_CAPABILITY_LIST
        || capabilities.video_codecs.len() > MAX_CAPABILITY_LIST
        || capabilities.audio_codecs.len() > MAX_CAPABILITY_LIST
        || capabilities.tracks.len() > MAX_CAPABILITY_LIST
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    if capabilities.moq_draft != MOQ_DRAFT_VERSION
        || !capabilities
            .transports
            .iter()
            .any(|value| value == "webtransport")
        || !capabilities
            .object_formats
            .iter()
            .any(|value| value == ENCODED_FRAME_OBJECT_FORMAT)
        || (!capabilities.media_protocols.is_empty()
            && !capabilities
                .media_protocols
                .contains(&CURRENT_MEDIA_PROTOCOL))
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    for profile in &capabilities.video_codecs {
        if profile.codec.trim().is_empty()
            || profile.width == 0
            || profile.height == 0
            || profile.fps == 0
            || profile.bitrate_bps == 0
            || profile.width > MAX_VIDEO_WIDTH
            || profile.height > MAX_VIDEO_HEIGHT
            || profile.fps > MAX_VIDEO_FPS
            || profile.bitrate_bps > MAX_VIDEO_BITRATE_BPS
        {
            return Err(StatusCode::BAD_REQUEST);
        }
    }
    for codec in &capabilities.audio_codecs {
        if codec.codec.trim().is_empty()
            || codec.sample_rate == 0
            || codec.sample_rate > 192_000
            || codec.channels == 0
            || codec.channels > 16
        {
            return Err(StatusCode::BAD_REQUEST);
        }
    }
    Ok(())
}

fn validate_identifier(value: &str) -> Result<(), StatusCode> {
    if !is_valid_namespace_component(value) {
        return Err(StatusCode::BAD_REQUEST);
    }
    Ok(())
}

pub(super) async fn delete_session(
    State(state): State<AppState>,
    Path(session_id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<&'static str, StatusCode> {
    let token = bearer_token(&headers).ok_or(StatusCode::UNAUTHORIZED)?;
    let claims =
        verified_session_claims(&state, session_id, token).ok_or(StatusCode::UNAUTHORIZED)?;
    if let Some(record) = state
        .sessions
        .lock()
        .ok()
        .and_then(|sessions| sessions.get(&session_id))
    {
        if !claims_match_session_record(&claims, &record) {
            return Err(StatusCode::UNAUTHORIZED);
        }
        finalize_session_record(&state, &record);
    }
    Ok("ok")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::valid_session_request;
    use axum::http::StatusCode;

    #[test]
    fn session_request_validation_accepts_supported_client_capabilities() {
        assert_eq!(validate_session_request(&valid_session_request()), Ok(()));
    }

    #[test]
    fn session_request_validation_rejects_invalid_identity_and_capabilities() {
        let mut request = valid_session_request();
        request.tenant_id = "bad\nidentity".to_string();
        assert_eq!(
            validate_session_request(&request),
            Err(StatusCode::BAD_REQUEST)
        );

        for invalid in ["bad/identity", "bad;identity", "bad=identity", "身份"] {
            let mut request = valid_session_request();
            request.room_id = moqcast_core::RoomId(invalid.to_string());
            assert_eq!(
                validate_session_request(&request),
                Err(StatusCode::BAD_REQUEST)
            );
        }

        let mut request = valid_session_request();
        request.capabilities.video_codecs[0].width = MAX_VIDEO_WIDTH + 1;
        assert_eq!(
            validate_session_request(&request),
            Err(StatusCode::BAD_REQUEST)
        );

        let mut request = valid_session_request();
        request.capabilities.transports = vec!["webrtc".to_string()];
        assert_eq!(
            validate_session_request(&request),
            Err(StatusCode::BAD_REQUEST)
        );
    }

    #[test]
    fn session_request_accepts_the_only_supported_media_protocol() {
        let mut request = valid_session_request();
        request.capabilities.media_protocols = vec![moqcast_core::MediaProtocolVersion::Moqt];
        assert_eq!(validate_session_request(&request), Ok(()));

        // Omission remains the documented backwards-compatible behavior.
        request.capabilities.media_protocols.clear();
        assert_eq!(validate_session_request(&request), Ok(()));
    }
}
