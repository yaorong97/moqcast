use crate::{
    adaptation::AdaptationService,
    catalog::{CatalogCounts, CatalogService, MAX_ROOMS},
    relay::RelayCertificateHash,
    session::SessionManager,
};
use axum::{extract::State, http::StatusCode};
use std::sync::Arc;
use tokio::sync::watch;

pub(crate) struct Observability {
    pub(crate) sessions: Arc<SessionManager>,
    pub(crate) catalog: Arc<CatalogService>,
    pub(crate) adaptation: Arc<AdaptationService>,
    pub(crate) media_certificate_hash: RelayCertificateHash,
    pub(crate) shutdown: watch::Receiver<bool>,
}

pub(crate) async fn healthz() -> &'static str {
    "ok"
}

pub(crate) async fn readyz(
    State(state): State<Arc<Observability>>,
) -> Result<&'static str, StatusCode> {
    if *state.shutdown.borrow()
        || state.sessions.session_count().is_none()
        || !state.catalog.is_available()
        || !state.adaptation.is_available()
        || state.media_certificate_hash.current().is_err()
    {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    Ok("ok")
}

pub(crate) async fn metrics(State(state): State<Arc<Observability>>) -> String {
    let active_sessions = state.sessions.session_count().unwrap_or_default();
    let CatalogCounts {
        active_rooms: rooms,
        tracks,
        idle_rooms,
        evictions,
    } = state.catalog.counts().unwrap_or_default();
    let qoe_track_windows = state.adaptation.track_window_count().unwrap_or_default();
    format!(
        "# HELP moqcast_signaling_active_sessions Active in-memory signaling sessions.\n\
         # TYPE moqcast_signaling_active_sessions gauge\n\
         moqcast_signaling_active_sessions {active_sessions}\n\
         # HELP moqcast_signaling_rooms Active room catalog entries.\n\
         # TYPE moqcast_signaling_rooms gauge\n\
         moqcast_signaling_rooms {rooms}\n\
         # HELP moqcast_signaling_room_history Empty rooms with retained revision cursors.\n\
         # TYPE moqcast_signaling_room_history gauge\n\
         moqcast_signaling_room_history {idle_rooms}\n\
         # HELP moqcast_signaling_room_capacity Total capacity for active and empty rooms.\n\
         # TYPE moqcast_signaling_room_capacity gauge\n\
         moqcast_signaling_room_capacity {MAX_ROOMS}\n\
         # HELP moqcast_signaling_room_history_evictions_total Empty room cursors evicted since startup.\n\
         # TYPE moqcast_signaling_room_history_evictions_total counter\n\
         moqcast_signaling_room_history_evictions_total {evictions}\n\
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
    use crate::tests::{report, room, test_state, track, valid_session_request};

    #[tokio::test]
    async fn metrics_expose_current_control_plane_counts() {
        let state = test_state();
        let session_id = state
            .sessions
            .create(&valid_session_request(), None)
            .unwrap()
            .session_id;
        state.catalog.publish_track(
            &room("live_123"),
            session_id,
            track("publisher-1", "camera/main/video"),
        );
        state
            .adaptation
            .observe_report(room("live_123"), report("viewer-1", "camera/main/video"));

        let output = metrics(State(state.observability())).await;
        assert!(output.contains("moqcast_signaling_active_sessions 1"));
        assert!(output.contains("moqcast_signaling_rooms 1"));
        assert!(output.contains("moqcast_signaling_tracks 1"));
        assert!(output.contains("moqcast_signaling_qoe_track_windows 1"));
        assert!(output.contains("moqcast_signaling_room_history 0"));
        assert!(output.contains("moqcast_signaling_room_capacity 8192"));
        assert!(output.contains("moqcast_signaling_room_history_evictions_total 0"));
        state
            .catalog
            .remove_session_tracks(&room("live_123"), "publisher-1", session_id);
        let output = metrics(State(state.observability())).await;
        assert!(output.contains("moqcast_signaling_rooms 0"));
        assert!(output.contains("moqcast_signaling_room_history 1"));
    }

    #[tokio::test]
    async fn readyz_accepts_an_initialized_control_plane() {
        let state = test_state();
        assert_eq!(readyz(State(state.observability())).await, Ok("ok"));
        state.shutdown.send_replace(true);
        assert_eq!(
            readyz(State(state.observability())).await,
            Err(StatusCode::SERVICE_UNAVAILABLE)
        );
    }
}
