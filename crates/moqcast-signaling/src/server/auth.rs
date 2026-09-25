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
#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::{session_record, valid_session_request};
    use axum::http::HeaderValue;

    #[test]
    fn media_token_claims_must_match_the_server_side_session_identity() {
        let session_id = Uuid::new_v4();
        let record = session_record(session_id, SessionRole::Publisher, "publisher-1");
        let claims = MediaTokenClaims {
            session_id,
            role: SessionRole::Publisher,
            tenant_id: "demo".to_string(),
            room_id: "live_123".to_string(),
            publisher_id: "publisher-1".to_string(),
            exp: u64::MAX,
        };

        assert!(claims_match_session_record(&claims, &record));
        let mismatched_publisher = MediaTokenClaims {
            publisher_id: "publisher-2".to_string(),
            ..claims
        };
        assert!(!claims_match_session_record(&mismatched_publisher, &record));
    }

    #[test]
    fn trusted_identity_headers_are_required_and_validated() {
        let headers = HeaderMap::new();
        assert_eq!(
            trusted_identity_header(&headers, "x-moqcast-tenant-id"),
            Err(StatusCode::UNAUTHORIZED)
        );

        let mut headers = HeaderMap::new();
        headers.insert("x-moqcast-tenant-id", HeaderValue::from_static("demo"));
        headers.insert("x-moqcast-room-id", HeaderValue::from_static("live_123"));
        headers.insert("x-moqcast-user-id", HeaderValue::from_static("user_456"));
        headers.insert(
            "x-moqcast-publisher-id",
            HeaderValue::from_static("publisher_789"),
        );
        assert_eq!(
            trusted_identity_header(&headers, "x-moqcast-user-id").unwrap(),
            "user_456"
        );
    }

    #[test]
    fn trusted_identity_overrides_client_supplied_session_identity() {
        let mut request = CreateSessionRequest {
            schema_version: moqcast_core::PROTOCOL_SCHEMA_VERSION,
            role: SessionRole::Subscriber,
            tenant_id: "attacker-tenant".to_string(),
            room_id: moqcast_core::RoomId("attacker-room".to_string()),
            user_id: moqcast_core::UserId("attacker-user".to_string()),
            target_publisher_id: None,
            capabilities: moqcast_core::ClientCapabilities {
                transports: Vec::new(),
                moq_draft: String::new(),
                object_formats: Vec::new(),
                media_protocols: Vec::new(),
                video_codecs: Vec::new(),
                audio_codecs: Vec::new(),
                tracks: Vec::new(),
            },
        };
        apply_trusted_identity(
            &mut request,
            TrustedIdentity {
                tenant_id: "tenant-a".to_string(),
                room_id: "room-a".to_string(),
                user_id: "user-a".to_string(),
                publisher_id: "publisher-a".to_string(),
            },
        );

        assert_eq!(request.tenant_id, "tenant-a");
        assert_eq!(request.room_id.0, "room-a");
        assert_eq!(request.user_id.0, "user-a");
        assert_eq!(request.target_publisher_id.unwrap().0, "publisher-a");
    }

    #[test]
    fn trusted_identity_forces_publishers_to_their_own_namespace() {
        let mut request = valid_session_request();
        request.target_publisher_id = Some(moqcast_core::UserId("other-publisher".to_string()));
        apply_trusted_identity(
            &mut request,
            TrustedIdentity {
                tenant_id: "tenant-a".to_string(),
                room_id: "room-a".to_string(),
                user_id: "user-a".to_string(),
                publisher_id: "ignored-for-publisher".to_string(),
            },
        );

        assert!(request.target_publisher_id.is_none());
    }
}
