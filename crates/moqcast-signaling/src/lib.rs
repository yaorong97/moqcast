//! Minimal signaling domain service for the Web MVP.

use moqcast_core::{
    CreateSessionRequest, CreateSessionResponse, Namespace, SelectedCapabilities, MOQ_DRAFT_VERSION,
};
use uuid::Uuid;

pub struct SessionService {
    pub media_endpoint: String,
    pub media_certificate_hash: Option<Vec<u8>>,
}

impl SessionService {
    pub fn create_session(&self, request: CreateSessionRequest) -> CreateSessionResponse {
        let namespace = Namespace {
            tenant_id: request.tenant_id,
            room_id: request.room_id,
            publisher_id: request.user_id,
        };

        CreateSessionResponse {
            session_id: Uuid::new_v4(),
            endpoint: self.media_endpoint.clone(),
            namespace,
            token: "dev-token".to_string(),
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
}
