//! Relay pressure control loop and adaptation dispatch.

use crate::{
    adaptation::dispatch::publish_adaptation_request,
    adaptation::relay_pressure_policy::{relay_track_pressure, room_for_relay_namespace},
    admin::relay_stats_service::RelayStatsReading,
    state::AppState,
};
use tracing::warn;

pub(crate) async fn run_relay_pressure_controller(state: AppState) {
    if !state.relay_pressure_enabled {
        return;
    }
    let Some(relay_stats) = state.relay_stats.as_ref() else {
        return;
    };
    let mut updates = relay_stats.subscribe();
    let mut shutdown = state.shutdown.subscribe();
    if *shutdown.borrow() {
        return;
    }
    if let Some(reading) = updates.borrow_and_update().clone() {
        apply_relay_pressure(&state, &reading);
    }
    loop {
        tokio::select! {
            result = updates.changed() => {
                if result.is_err() {
                    break;
                }
            }
            result = shutdown.changed() => {
                if result.is_err() || *shutdown.borrow() {
                    break;
                }
                continue;
            }
        }
        if let Some(reading) = updates.borrow_and_update().clone() {
            apply_relay_pressure(&state, &reading);
        }
    }
}

fn apply_relay_pressure(state: &AppState, reading: &RelayStatsReading) {
    let relay = &reading.snapshot;
    let room_registry = match state.catalog.registry_snapshot() {
        Some(registry) => registry,
        None => {
            warn!("room registry lock poisoned; skipping relay pressure update");
            return;
        }
    };
    let mut suggestions = Vec::new();
    if let Ok(mut controller) = state.qoe_controller.lock() {
        for track in &relay.track_stats {
            let Some((room, publisher_id)) = room_for_relay_namespace(&track.namespace) else {
                continue;
            };
            if room_registry
                .rooms
                .get(&room)
                .and_then(|state| {
                    state.tracks.values().find(|owned| {
                        owned.entry.namespace.publisher_id == publisher_id
                            && owned.entry.track == track.track
                    })
                })
                .is_none()
            {
                continue;
            }
            let subscribers = relay
                .subscriber_stats
                .iter()
                .filter(|subscriber| {
                    subscriber.namespace == track.namespace
                        && (subscriber.track == track.track || subscriber.track == "*")
                })
                .collect::<Vec<_>>();
            let sample = reading.pressure.track(&track.namespace, &track.track);
            let pressure = relay_track_pressure(&sample, &subscribers);
            if let Some(suggestion) = controller.observe_relay_pressure(
                room.clone(),
                publisher_id.clone(),
                track.track.clone(),
                pressure,
            ) {
                suggestions.push(suggestion);
            }
        }
    }
    for suggestion in suggestions {
        publish_adaptation_request(&state.events, suggestion);
    }
}
