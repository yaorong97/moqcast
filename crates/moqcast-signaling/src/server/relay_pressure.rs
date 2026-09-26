use super::{
    relay_pressure_policy::{relay_track_pressure, room_for_relay_namespace},
    relay_stats_client::RelayStatsReading,
    state::AppState,
    ws_events::{adaptation_json, congestion_state, AdaptationRequest, SignalingEnvelope},
};
use tracing::warn;

pub(super) async fn run_relay_pressure_controller(state: AppState) {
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
    let room_registry = match state.rooms.lock() {
        Ok(registry) => registry.clone(),
        Err(_) => {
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
                    state.tracks.values().find(|entry| {
                        entry.namespace.publisher_id == publisher_id && entry.track == track.track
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
        let _ = state.events.send(SignalingEnvelope {
            room: suggestion.room.clone(),
            target_publisher_id: Some(suggestion.publisher_id.clone()),
            text: adaptation_json(AdaptationRequest {
                publisher_id: suggestion.publisher_id,
                track: suggestion.track,
                target_state: congestion_state(suggestion.target_state),
                source: suggestion.source.to_string(),
                reason: suggestion.reason.to_string(),
                sample_count: suggestion.sample_count as u64,
                bad_sample_count: suggestion.bad_sample_count as u64,
                severe_sample_count: suggestion.severe_sample_count as u64,
                max_score: suggestion.max_score,
                avg_score: suggestion.avg_score,
            }),
        });
    }
}
