use crate::{
    adaptation::qoe_controller::QoePressure,
    adaptation::relay_pressure_window::RelayTrackPressureSample,
    relay::stats::RelaySubscriberStatsSnapshot, room::RoomKey,
};
use moqcast_core::MediaCongestionState;

pub(crate) fn room_for_relay_namespace(namespace: &str) -> Option<(RoomKey, String)> {
    let parts = namespace.split('/').collect::<Vec<_>>();
    if parts.len() != 6 {
        return None;
    }
    if parts[0] != "tenant" || parts[2] != "room" || parts[4] != "publisher" {
        return None;
    }
    Some((
        RoomKey {
            tenant_id: parts[1].to_string(),
            room_id: parts[3].to_string(),
        },
        parts[5].to_string(),
    ))
}

pub(crate) fn relay_track_pressure(
    sample: &RelayTrackPressureSample,
    subscribers: &[&RelaySubscriberStatsSnapshot],
) -> QoePressure {
    match relay_transport_state(sample, subscribers) {
        MediaCongestionState::Normal | MediaCongestionState::Guarded => QoePressure::Normal,
        MediaCongestionState::Congested => QoePressure::Congested,
        MediaCongestionState::Severe => QoePressure::Severe,
    }
}

pub(crate) fn relay_transport_state(
    sample: &RelayTrackPressureSample,
    subscribers: &[&RelaySubscriberStatsSnapshot],
) -> MediaCongestionState {
    // Queue pressure is per subscriber. Summing healthy viewers' small queues
    // or reacting to one isolated slow viewer downshifts everyone unnecessarily.
    let severe = subscribers
        .iter()
        .filter(|s| {
            s.pending_objects >= 48 || s.pending_payload_bytes >= 786_432 || s.slow_strikes >= 8
        })
        .count();
    let congested = subscribers
        .iter()
        .filter(|s| {
            s.pending_objects >= 16 || s.pending_payload_bytes >= 262_144 || s.slow_strikes > 0
        })
        .count();
    let majority = subscribers.len() / 2 + 1;
    if severe >= majority {
        return MediaCongestionState::Severe;
    }
    if congested >= majority {
        return MediaCongestionState::Congested;
    }
    // Track-wide delivery failures cannot identify the affected subscriber.
    // Use them only when there is no multi-viewer isolation ambiguity.
    if subscribers.len() <= 1 {
        let attempts = sample
            .fanout_datagram_objects
            .saturating_add(sample.fanout_datagram_send_failures);
        if attempts >= 30 {
            let ratio = sample.fanout_datagram_send_failures as f64 / attempts as f64;
            if ratio >= 0.25 {
                return MediaCongestionState::Severe;
            }
            if ratio >= 0.10 {
                return MediaCongestionState::Congested;
            }
        }
    }
    // Stream-first delivery and cumulative slow/disconnect counts are not
    // evidence of current shared congestion.
    MediaCongestionState::Normal
}
