use crate::state::AppState;
use axum::{extract::State, http::StatusCode};

pub(crate) async fn healthz() -> &'static str {
    "ok"
}

pub(crate) async fn readyz(State(state): State<AppState>) -> Result<&'static str, StatusCode> {
    if *state.shutdown.borrow()
        || state.sessions.read().is_err()
        || !state.catalog.is_available()
        || state.qoe_controller.lock().is_err()
        || state.media_certificate_hash.current().is_err()
    {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    Ok("ok")
}

pub(crate) async fn metrics(State(state): State<AppState>) -> String {
    let active_sessions = state
        .sessions
        .read()
        .map(|sessions| sessions.session_count())
        .unwrap_or_default();
    let (rooms, tracks) = state.catalog.counts().unwrap_or_default();
    let qoe_track_windows = state
        .qoe_controller
        .lock()
        .map(|controller| controller.track_window_count())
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
    use crate::tests::{report, room, session_record, test_state, track};
    use moqcast_core::SessionRole;
    use uuid::Uuid;

    #[tokio::test]
    async fn metrics_expose_current_control_plane_counts() {
        let state = test_state();
        let session_id = Uuid::new_v4();
        state.sessions.write().unwrap().sessions.insert(
            session_id,
            session_record(session_id, SessionRole::Publisher, "publisher-1"),
        );
        state.catalog.publish_track(
            &room("live_123"),
            session_id,
            track("publisher-1", "camera/main/video"),
        );
        state
            .qoe_controller
            .lock()
            .unwrap()
            .observe_report(room("live_123"), report("viewer-1", "camera/main/video"));

        let output = metrics(State(state)).await;
        assert!(output.contains("moqcast_signaling_active_sessions 1"));
        assert!(output.contains("moqcast_signaling_rooms 1"));
        assert!(output.contains("moqcast_signaling_tracks 1"));
        assert!(output.contains("moqcast_signaling_qoe_track_windows 1"));
    }

    #[tokio::test]
    async fn readyz_accepts_an_initialized_control_plane() {
        let state = test_state();
        assert_eq!(readyz(State(state.clone())).await, Ok("ok"));
        state.shutdown.send_replace(true);
        assert_eq!(
            readyz(State(state)).await,
            Err(StatusCode::SERVICE_UNAVAILABLE)
        );
    }
}
