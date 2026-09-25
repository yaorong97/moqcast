use super::state::AppState;
use axum::{extract::State, http::StatusCode};

pub(super) async fn healthz() -> &'static str {
    "ok"
}

pub(super) async fn readyz(State(state): State<AppState>) -> Result<&'static str, StatusCode> {
    if *state.shutdown.borrow()
        || state.sessions.lock().is_err()
        || state.rooms.lock().is_err()
        || state.qoe_controller.lock().is_err()
    {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    Ok("ok")
}

pub(super) async fn metrics(State(state): State<AppState>) -> String {
    let active_sessions = state
        .sessions
        .lock()
        .map(|sessions| sessions.sessions.len())
        .unwrap_or_default();
    let (rooms, tracks) = state
        .rooms
        .lock()
        .map(|rooms| {
            (
                rooms.rooms.len(),
                rooms
                    .rooms
                    .values()
                    .map(|room| room.tracks.len())
                    .sum::<usize>(),
            )
        })
        .unwrap_or_default();
    let qoe_track_windows = state
        .qoe_controller
        .lock()
        .map(|controller| controller.tracks.len())
        .unwrap_or_default();
    format!(
        "# HELP moqcast_signaling_active_sessions Active in-memory signaling sessions.\n\
         # TYPE moqcast_signaling_active_sessions gauge\n\
         moqcast_signaling_active_sessions {active_sessions}\n\
         # HELP moqcast_signaling_rooms Active room catalog entries.\n\
         # TYPE moqcast_signaling_rooms gauge\n\
         moqcast_signaling_rooms {rooms}\n\
         # HELP moqcast_signaling_tracks Published track catalog entries.\n\
         # TYPE moqcast_signaling_tracks gauge\n\
         moqcast_signaling_tracks {tracks}\n\
         # HELP moqcast_signaling_qoe_track_windows Active QoE aggregation windows.\n\
         # TYPE moqcast_signaling_qoe_track_windows gauge\n\
         moqcast_signaling_qoe_track_windows {qoe_track_windows}\n"
    )
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::{room, session_record, track};
    use crate::{
        event_hub::RoomEventHub,
        qoe_controller::QoeController,
        room_registry::RoomRegistry,
        session_registry::SessionRegistry,
        session_service::{SessionService, VideoProfilePolicy},
        state::AppState,
    };
    use moqcast_core::SessionRole;
    use std::sync::{Arc, Mutex};
    use uuid::Uuid;

    #[test]
    fn metrics_expose_current_control_plane_counts() {
        let events = Arc::new(RoomEventHub::new(1));
        let mut sessions = SessionRegistry::default();
        let session_id = Uuid::new_v4();
        sessions.sessions.insert(
            session_id,
            session_record(session_id, SessionRole::Publisher, "publisher-1"),
        );
        let mut rooms = RoomRegistry::default();
        rooms.publish_track(&room("live_123"), track("publisher-1", "camera/main/video"));
        let state = AppState {
            session_service: Arc::new(SessionService {
                media_endpoint: "https://relay.example.test/moq".to_string(),
                media_certificate_hash: None,
                media_cert_pem: None,
                token_secret: None,
                token_ttl_seconds: 3600,
                max_video_profile: VideoProfilePolicy::default(),
            }),
            sessions: Arc::new(Mutex::new(sessions)),
            events,
            rooms: Arc::new(Mutex::new(rooms)),
            registry_persistence: None,
            qoe_controller: Arc::new(Mutex::new(QoeController::default())),
            session_creation_auth: None,
            admin: None,
            relay_stats: None,
            relay_pressure_enabled: false,
            shutdown: tokio::sync::watch::channel(false).0,
        };

        let output = tokio::runtime::Runtime::new()
            .expect("test runtime")
            .block_on(metrics(State(state)));
        assert!(output.contains("moqcast_signaling_active_sessions 1"));
        assert!(output.contains("moqcast_signaling_rooms 1"));
        assert!(output.contains("moqcast_signaling_tracks 1"));
    }

    #[test]
    fn readyz_accepts_an_initialized_control_plane() {
        let events = Arc::new(RoomEventHub::new(1));
        let state = AppState {
            session_service: Arc::new(SessionService {
                media_endpoint: "https://relay.example.test/moq".to_string(),
                media_certificate_hash: None,
                media_cert_pem: None,
                token_secret: None,
                token_ttl_seconds: 3600,
                max_video_profile: VideoProfilePolicy::default(),
            }),
            sessions: Arc::new(Mutex::new(SessionRegistry::default())),
            events,
            rooms: Arc::new(Mutex::new(RoomRegistry::default())),
            registry_persistence: None,
            qoe_controller: Arc::new(Mutex::new(QoeController::default())),
            session_creation_auth: None,
            admin: None,
            relay_stats: None,
            relay_pressure_enabled: false,
            shutdown: tokio::sync::watch::channel(false).0,
        };

        tokio::runtime::Runtime::new()
            .expect("test runtime")
            .block_on(async {
                assert_eq!(readyz(State(state.clone())).await, Ok("ok"));
                state.shutdown.send_replace(true);
                assert_eq!(
                    readyz(State(state)).await,
                    Err(StatusCode::SERVICE_UNAVAILABLE)
                );
            });
    }
}
