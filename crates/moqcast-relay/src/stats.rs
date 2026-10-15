//! Generic Relay counters, without interpreting payload bytes.
mod http;
pub(super) use http::start_stats_server;
async fn snapshot(
    state: &moqcast_relay::StandardRelayState,
) -> moqcast_core::protocol::RelayStatsResponse {
    state.snapshot()
}
