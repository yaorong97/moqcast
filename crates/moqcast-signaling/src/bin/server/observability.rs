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
