//! Relay pressure control loop and adaptation dispatch.

use crate::{
    adaptation::adaptation_request::publish_adaptation_request,
    adaptation::relay_pressure_policy::{relay_track_pressure, room_for_relay_namespace},
    adaptation::relay_pressure_window::RelayPressureSnapshot,
    relay::stats::RelayStatsReading,
    state::AppState,
};
use tracing::warn;

pub(crate) async fn run_relay_pressure_adapter(state: AppState) {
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
    let pressure = match state.relay_pressure_window.lock() {
        Ok(mut window) => window.observe(&reading.snapshot),
        Err(_) => {
            warn!("relay pressure window lock poisoned; skipping relay pressure update");
            return;
        }
    };
    apply_relay_pressure_with_snapshot(state, reading, &pressure);
}

fn apply_relay_pressure_with_snapshot(
    state: &AppState,
    reading: &RelayStatsReading,
    pressure_snapshot: &RelayPressureSnapshot,
) {
    let relay = &reading.snapshot;
    let room_registry = match state.catalog.registry_snapshot() {
        Some(registry) => registry,
        None => {
            warn!("room registry read lock poisoned; skipping relay pressure update");
            return;
        }
    };
    let mut suggestions = Vec::new();
    if let Ok(mut controller) = state.qoe_controller.lock() {
        for track in &relay.track_stats {
            let Some((room, publisher_id)) = room_for_relay_namespace(&track.namespace) else {
                continue;
            };
            if !room_registry.publisher_publishes_track(&room, &publisher_id, &track.track) {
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
            let sample = pressure_snapshot.track(&track.namespace, &track.track);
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
