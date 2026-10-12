//! Generic Relay counters, without interpreting payload bytes.
mod http;
pub(super) use http::start_stats_server;
async fn snapshot(
    state: &crate::standard::StandardRelayState,
) -> moqcast_core::protocol::RelayStatsResponse {
    state.snapshot()
}
