use crate::{
    relay::certificate_hash::RelayCertificateHash,
    session::auth::SessionCreationAuthConfig,
    session::auth::{
        apply_trusted_identity, bearer_token, claims_match_session_record,
        trusted_identity_for_session_creation, verified_session_claims,
    },
    session::session_cleanup::SessionCleanup,
    session::session_registry::SessionRegistry,
    session::session_service::SessionService,
};
use axum::{
    extract::{Extension, Path},
    http::{
        header::{CACHE_CONTROL, PRAGMA},
        HeaderMap, StatusCode,
    },
    Json,
};
use moqcast_core::{
    is_valid_namespace_component, CreateSessionRequest, CreateSessionResponse, SessionRole,
    CURRENT_MEDIA_PROTOCOL, MOQ_DRAFT_VERSION, OPAQUE_OBJECT_FORMAT,
};
use std::{
    sync::{Arc, RwLock},
    time::{Duration, Instant},
};
use uuid::Uuid;

const MAX_CAPABILITY_LIST: usize = 32;
pub(crate) const MAX_VIDEO_WIDTH: u32 = 16_384;
const MAX_VIDEO_HEIGHT: u32 = 16_384;
const MAX_VIDEO_FPS: u32 = 240;
const MAX_VIDEO_BITRATE_BPS: u32 = 200_000_000;

pub(crate) struct SessionApi {
    session_service: Arc<SessionService>,
    media_certificate_hash: RelayCertificateHash,
    sessions: Arc<RwLock<SessionRegistry>>,
    session_creation_auth: Option<SessionCreationAuthConfig>,
    admin_secret: Option<String>,
    session_cleanup: Arc<SessionCleanup>,
}

impl SessionApi {
    pub(crate) fn new(
        session_service: Arc<SessionService>,
        media_certificate_hash: RelayCertificateHash,
        sessions: Arc<RwLock<SessionRegistry>>,
        session_creation_auth: Option<SessionCreationAuthConfig>,
        admin_secret: Option<String>,
        session_cleanup: Arc<SessionCleanup>,
    ) -> Self {
        Self {
            session_service,
            media_certificate_hash,
            sessions,
            session_creation_auth,
            admin_secret,
            session_cleanup,
        }
    }
}

pub(crate) async fn create_session(
    Extension(api): Extension<Arc<SessionApi>>,
    headers: HeaderMap,
    Json(mut request): Json<CreateSessionRequest>,
) -> Result<
    (
        [(&'static str, &'static str); 2],
        Json<CreateSessionResponse>,
    ),
    StatusCode,
> {
    if let Some(identity) =
        trusted_identity_for_session_creation(api.session_creation_auth.as_ref(), &headers)?
    {
        apply_trusted_identity(&mut request, identity);
    }
    validate_session_request(&request)?;
    let media_certificate_hash = api
        .media_certificate_hash
        .current()
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let mut sessions = api
        .sessions
        .write()
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    sessions.admit(&request, Instant::now())?;
    let response = api
        .session_service
        .create_session(request.clone(), media_certificate_hash)
        .map_err(|error| {
            tracing::error!(%error, "could not sign session media token");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    let expires_at = Instant::now()
        .checked_add(Duration::from_secs(api.session_service.token_ttl_seconds))
        .unwrap_or_else(Instant::now);
    sessions.insert(&request, &response, expires_at);
    Ok((
        [
            (CACHE_CONTROL.as_str(), "no-store"),
            (PRAGMA.as_str(), "no-cache"),
        ],
        Json(response),
    ))
}

pub(crate) fn validate_session_request(request: &CreateSessionRequest) -> Result<(), StatusCode> {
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
            .any(|value| value == OPAQUE_OBJECT_FORMAT)
        || (!capabilities.media_protocols.is_empty()
            && !capabilities
                .media_protocols
                .contains(&CURRENT_MEDIA_PROTOCOL))
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    for profile in &capabilities.video_codecs {
        if profile.codec.trim().is_empty()
            || profile.width > MAX_VIDEO_WIDTH
            || profile.height > MAX_VIDEO_HEIGHT
            || profile.fps > MAX_VIDEO_FPS
            || profile.bitrate_bps > MAX_VIDEO_BITRATE_BPS
        {
            return Err(StatusCode::BAD_REQUEST);
        }
        // A publisher declares the encoder it is about to run, so every
        // dimension has to be concrete. A subscriber only names the track and
        // codec; the live resolution and frame rate come from each object
        // payload, so it sends zeros to say "no decode ceiling" — see the CLI
        // watch `video_profile`. Subscriber profiles never reach
        // `allows_video_profile`, which only publishers call.
        if request.role == SessionRole::Publisher
            && (profile.width == 0
                || profile.height == 0
                || profile.fps == 0
                || profile.bitrate_bps == 0)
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

pub(crate) async fn delete_session(
    Extension(api): Extension<Arc<SessionApi>>,
    Path(session_id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<&'static str, StatusCode> {
    let token = bearer_token(&headers).ok_or(StatusCode::UNAUTHORIZED)?;
    // The admin shared secret is a control-plane identity that
    // can clean up sessions whose publisher-issued HMAC token
    // has expired (the publisher cannot refresh the token: the
    // API exposes no /renew). Janitor passes (`drain_expired`,
    // `drain_idle`) deliberately skip live connections, so
    // without this override a long-running publisher with an
    // expired token would never be removed from the registry
    // and its catalog tracks would persist indefinitely.
    let admin_override = api
        .admin_secret
        .as_deref()
        .is_some_and(|secret| secret == token);
    let claims = if admin_override {
        None
    } else {
        Some(
            verified_session_claims(&api.session_service, session_id, token)
                .ok_or(StatusCode::UNAUTHORIZED)?,
        )
    };
    if let Some(record) = api
        .sessions
        .read()
        .ok()
        .and_then(|sessions| sessions.get_raw(&session_id))
    {
        if !admin_override
            && !claims
                .as_ref()
                .is_some_and(|claims| claims_match_session_record(claims, &record))
        {
            return Err(StatusCode::UNAUTHORIZED);
        }
        api.session_cleanup.cleanup_session_record(&record);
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
    fn video_dimensions_may_be_zero_only_for_subscribers() {
        // The CLI watch mirrors the Web viewer and sends a zero decode ceiling.
        let mut request = valid_session_request();
        request.role = SessionRole::Subscriber;
        request.target_publisher_id = Some(moqcast_core::UserId("publisher-1".to_string()));
        request.capabilities.video_codecs[0].width = 0;
        request.capabilities.video_codecs[0].height = 0;
        request.capabilities.video_codecs[0].fps = 0;
        request.capabilities.video_codecs[0].bitrate_bps = 0;
        assert_eq!(validate_session_request(&request), Ok(()));

        // A publisher has to name the encoder it will run.
        let mut request = valid_session_request();
        request.capabilities.video_codecs[0].fps = 0;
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
