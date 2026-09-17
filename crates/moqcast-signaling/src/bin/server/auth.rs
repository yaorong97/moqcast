use super::{session_registry::SessionRecord, state::AppState};
use axum::http::{header::AUTHORIZATION, HeaderMap, StatusCode};
use moqcast_core::{verify_media_token, CreateSessionRequest, MediaTokenClaims, SessionRole};
use uuid::Uuid;

#[derive(Clone)]
pub(super) struct SessionCreationAuth {
    pub(super) secret: String,
}

pub(super) struct TrustedIdentity {
    pub(super) tenant_id: String,
    pub(super) room_id: String,
    pub(super) user_id: String,
    pub(super) publisher_id: String,
}

pub(super) fn apply_trusted_identity(
    request: &mut CreateSessionRequest,
    identity: TrustedIdentity,
) {
    request.tenant_id = identity.tenant_id;
    request.room_id = moqcast_core::RoomId(identity.room_id);
    request.user_id = moqcast_core::UserId(identity.user_id.clone());
    request.target_publisher_id = match request.role {
        SessionRole::Publisher => None,
        SessionRole::Subscriber => Some(moqcast_core::UserId(identity.publisher_id)),
    };
}

pub(super) fn trusted_identity_for_session_creation(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<Option<TrustedIdentity>, StatusCode> {
    let Some(auth) = state.session_creation_auth.as_ref() else {
        return Ok(None);
    };
    if bearer_token(headers) != Some(auth.secret.as_str()) {
        return Err(StatusCode::UNAUTHORIZED);
    }
    let tenant_id = trusted_identity_header(headers, "x-moqcast-tenant-id")?;
    let room_id = trusted_identity_header(headers, "x-moqcast-room-id")?;
    let user_id = trusted_identity_header(headers, "x-moqcast-user-id")?;
    let publisher_id = trusted_identity_header(headers, "x-moqcast-publisher-id")?;
    Ok(Some(TrustedIdentity {
        tenant_id,
        room_id,
        user_id,
        publisher_id,
    }))
}

pub(super) fn trusted_identity_header(
    headers: &HeaderMap,
    name: &'static str,
) -> Result<String, StatusCode> {
    let value = headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or(StatusCode::UNAUTHORIZED)?;
    if value.len() > 256 || value.chars().any(char::is_control) {
        return Err(StatusCode::BAD_REQUEST);
    }
    Ok(value.to_string())
}

pub(super) fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(AUTHORIZATION)?
        .to_str()
        .ok()?
        .strip_prefix("Bearer ")
        .filter(|token| !token.is_empty())
}

pub(super) fn authorized_session(
    state: &AppState,
    session_id: Uuid,
    token: &str,
) -> Option<SessionRecord> {
    let claims = verified_session_claims(state, session_id, token)?;
    let record = state.sessions.lock().ok()?.get(&session_id)?;
    claims_match_session_record(&claims, &record).then_some(record)
}

pub(super) fn verified_session_claims(
    state: &AppState,
    session_id: Uuid,
    token: &str,
) -> Option<MediaTokenClaims> {
    let claims = verify_media_token(token, state.session_service.token_secret.as_deref()).ok()?;
    (claims.session_id == session_id).then_some(claims)
}

pub(super) fn claims_match_session_record(
    claims: &MediaTokenClaims,
    record: &SessionRecord,
) -> bool {
    claims.role == record.role
        && claims.tenant_id == record.room.tenant_id
        && claims.room_id == record.room.room_id
        && claims.publisher_id == record.publisher_id
}
