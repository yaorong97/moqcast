use super::{
    event_dispatch::{adaptation_json, congestion_state},
    relay_stats_client::{
        relay_track_pressure, room_for_relay_namespace, RelayStatsSnapshot, RelayStatsWindow,
    },
    state::AppState,
    ws_events::{AdaptationRequest, SignalingEnvelope},
};
use std::time::Duration;
use tracing::warn;

pub(super) async fn poll_relay_pressure(state: AppState) {
    let Some(relay_pressure) = state.relay_pressure.clone() else {
        return;
    };
    let mut interval = tokio::time::interval(Duration::from_secs(2));
    let mut shutdown = state.shutdown.subscribe();
    if *shutdown.borrow() {
        return;
    }
    let mut stats_window = RelayStatsWindow::default();
    loop {
        tokio::select! {
            _ = interval.tick() => {}
            result = shutdown.changed() => {
                if result.is_err() || *shutdown.borrow() {
                    break;
                }
                continue;
            }
        }
        let relay: RelayStatsSnapshot =
            match relay_pressure.client.get(&relay_pressure.url).send().await {
                Ok(response) if response.status().is_success() => match response.json().await {
                    Ok(snapshot) => snapshot,
                    Err(error) => {
                        warn!(%error, "relay pressure snapshot decode failed");
                        continue;
                    }
                },
                Ok(response) => {
                    warn!(status = %response.status(), "relay pressure snapshot request failed");
                    continue;
                }
                Err(error) => {
                    warn!(%error, "relay pressure snapshot request unavailable");
                    continue;
                }
            };
        let pressure_snapshot = stats_window.observe(&relay);
        let room_registry = match state.rooms.lock() {
            Ok(registry) => registry.clone(),
            Err(_) => {
                warn!("room registry lock poisoned; skipping relay pressure poll");
                continue;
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
                            entry.namespace.publisher_id == publisher_id
                                && entry.track == track.track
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
}
