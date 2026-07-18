//! Minimal signaling domain service for the Web MVP.

use moqcast_core::{
    CreateSessionRequest, CreateSessionResponse, Namespace, SelectedCapabilities, SessionRole,
    TrackCatalogEntry, TrackKind, TrackName, MOQ_DRAFT_VERSION,
};
use std::collections::HashMap;
use tokio::sync::{broadcast, RwLock};
use uuid::Uuid;

#[derive(Debug, Clone, serde::Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum SignalingEvent {
    #[serde(rename = "room.snapshot")]
    RoomSnapshot { tracks: Vec<TrackCatalogEntry> },
    #[serde(rename = "track.published")]
    TrackPublished { track: TrackCatalogEntry },
}

pub struct SessionService {
    pub media_endpoint: String,
    pub media_certificate_hash: Option<Vec<u8>>,
    catalog: RwLock<HashMap<String, TrackCatalogEntry>>,
    events: broadcast::Sender<SignalingEvent>,
}

impl SessionService {
    pub fn new(media_endpoint: String, media_certificate_hash: Option<Vec<u8>>) -> Self {
        let (events, _) = broadcast::channel(128);
        Self {
            media_endpoint,
            media_certificate_hash,
            catalog: RwLock::new(HashMap::new()),
            events,
        }
    }

    pub async fn create_session(&self, request: CreateSessionRequest) -> CreateSessionResponse {
        let role = request.role;
        let selected_video_codec = request
            .capabilities
            .video_codecs
            .first()
            .map(|codec| codec.codec.clone());
        let selected_audio_codec = request
            .capabilities
            .audio_codecs
            .first()
            .map(|codec| codec.codec.clone());
        let namespace = Namespace {
            tenant_id: request.tenant_id,
            room_id: request.room_id,
            publisher_id: request.user_id,
        };
        let session_id = Uuid::new_v4();

        if role == SessionRole::Publisher {
            self.register_publisher_tracks(
                namespace.clone(),
                request.capabilities.tracks,
                selected_video_codec.clone(),
                selected_audio_codec.clone(),
            )
            .await;
        }

        CreateSessionResponse {
            session_id,
            endpoint: self.media_endpoint.clone(),
            namespace: namespace.clone(),
            token: issue_dev_token(role, &namespace, session_id),
            media_certificate_hash: self.media_certificate_hash.clone(),
            selected: SelectedCapabilities {
                transport: "webtransport".to_string(),
                moq_draft: MOQ_DRAFT_VERSION.to_string(),
                object_format: "encoded-frame".to_string(),
                video_codec: selected_video_codec,
                audio_codec: selected_audio_codec,
            },
        }
    }

    pub async fn snapshot_event(&self) -> SignalingEvent {
        SignalingEvent::RoomSnapshot {
            tracks: self.snapshot_tracks().await,
        }
    }

    pub async fn snapshot_tracks(&self) -> Vec<TrackCatalogEntry> {
        let mut tracks = self
            .catalog
            .read()
            .await
            .values()
            .cloned()
            .collect::<Vec<_>>();
        tracks.sort_by(|left, right| {
            left.namespace
                .as_moq_path()
                .cmp(&right.namespace.as_moq_path())
                .then_with(|| left.track.0.cmp(&right.track.0))
        });
        tracks
    }

    pub fn subscribe_events(&self) -> broadcast::Receiver<SignalingEvent> {
        self.events.subscribe()
    }

    async fn register_publisher_tracks(
        &self,
        namespace: Namespace,
        tracks: Vec<TrackName>,
        selected_video_codec: Option<String>,
        selected_audio_codec: Option<String>,
    ) {
        let video_capability = selected_video_codec.unwrap_or_else(|| "vp8".to_string());
        let audio_capability = selected_audio_codec.unwrap_or_else(|| "opus".to_string());

        for track in tracks {
            let entry = TrackCatalogEntry {
                namespace: namespace.clone(),
                kind: infer_track_kind(&track),
                codec: if infer_track_kind(&track) == TrackKind::Audio {
                    audio_capability.clone()
                } else {
                    video_capability.clone()
                },
                width: (infer_track_kind(&track) == TrackKind::Video).then_some(1280),
                height: (infer_track_kind(&track) == TrackKind::Video).then_some(720),
                fps: (infer_track_kind(&track) == TrackKind::Video).then_some(30),
                bitrate_bps: (infer_track_kind(&track) == TrackKind::Video).then_some(1_500_000),
                track,
            };
            let key = catalog_key(&entry.namespace, &entry.track);
            let should_emit = self
                .catalog
                .write()
                .await
                .insert(key, entry.clone())
                .is_none();
            if should_emit {
                let _ = self
                    .events
                    .send(SignalingEvent::TrackPublished { track: entry });
            }
        }
    }
}

pub fn issue_dev_token(role: SessionRole, namespace: &Namespace, session_id: Uuid) -> String {
    format!(
        "mcdev.role={};tenant={};room={};publisher={};session={}",
        role_token(role),
        namespace.tenant_id,
        namespace.room_id.0,
        namespace.publisher_id.0,
        session_id
    )
}

fn role_token(role: SessionRole) -> &'static str {
    match role {
        SessionRole::Publisher => "publisher",
        SessionRole::Subscriber => "subscriber",
    }
}

fn catalog_key(namespace: &Namespace, track: &TrackName) -> String {
    format!("{}/{}", namespace.as_moq_path(), track.0)
}

fn infer_track_kind(track: &TrackName) -> TrackKind {
    if track.0.contains("/audio") {
        TrackKind::Audio
    } else if track.0.contains("/video") {
        TrackKind::Video
    } else {
        TrackKind::Data
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use moqcast_core::{
        AudioCodecCapability, ClientCapabilities, RoomId, UserId, VideoCodecCapability,
    };

    #[tokio::test]
    async fn publisher_session_registers_catalog_tracks() {
        let service = SessionService::new("https://127.0.0.1:4443/moq".to_string(), None);
        let response = service
            .create_session(CreateSessionRequest {
                role: SessionRole::Publisher,
                tenant_id: "demo".to_string(),
                room_id: RoomId("live_123".to_string()),
                user_id: UserId("web_pub".to_string()),
                capabilities: ClientCapabilities {
                    transports: vec!["webtransport".to_string()],
                    moq_draft: MOQ_DRAFT_VERSION.to_string(),
                    object_formats: vec!["encoded-frame".to_string()],
                    video_codecs: vec![VideoCodecCapability {
                        codec: "vp8".to_string(),
                        width: 1280,
                        height: 720,
                        fps: 30,
                        bitrate_bps: 1_500_000,
                    }],
                    audio_codecs: vec![AudioCodecCapability {
                        codec: "opus".to_string(),
                        sample_rate: 48_000,
                        channels: 2,
                    }],
                    tracks: vec![TrackName("camera/main/video".to_string())],
                },
            })
            .await;

        assert!(response.token.starts_with("mcdev.role=publisher;"));
        let tracks = service.snapshot_tracks().await;
        assert_eq!(tracks.len(), 1);
        assert_eq!(tracks[0].track.0, "camera/main/video");
        assert_eq!(tracks[0].kind, TrackKind::Video);
    }
}
