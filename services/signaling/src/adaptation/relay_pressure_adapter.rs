//! Relay pressure control loop and adaptation dispatch.

use crate::{
    adaptation::adaptation_request::publish_adaptation_request,
    adaptation::qoe_controller::QoeController,
    adaptation::relay_pressure_policy::{relay_track_pressure, room_for_relay_namespace},
    adaptation::relay_pressure_window::{RelayPressureSnapshot, RelayPressureWindow},
    catalog::catalog_service::CatalogService,
    events::RoomEventHub,
    relay::stats::{RelayStatsReading, RelayStatsService},
    state::AppState,
};
use std::sync::{Arc, Mutex};
use tokio::sync::watch::Receiver;
use tracing::warn;

pub(crate) struct RelayPressureAdapter {
    relay_stats: RelayStatsService,
    catalog: Arc<CatalogService>,
    qoe_controller: Arc<Mutex<QoeController>>,
    events: Arc<RoomEventHub>,
    pressure_window: Arc<Mutex<RelayPressureWindow>>,
}

impl RelayPressureAdapter {
    pub(crate) fn from_state(state: &AppState) -> Option<Self> {
        Some(Self {
            relay_stats: state.relay_stats.clone()?,
            catalog: Arc::clone(&state.catalog),
            qoe_controller: Arc::clone(&state.qoe_controller),
            events: Arc::clone(&state.events),
            pressure_window: Arc::clone(&state.relay_pressure_window),
        })
    }

    pub(crate) async fn run(self, mut shutdown: Receiver<bool>) {
        let mut updates = self.relay_stats.subscribe();
        if *shutdown.borrow() {
            return;
        }
        if let Some(reading) = updates.borrow_and_update().clone() {
            self.apply_relay_pressure(&reading);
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
                self.apply_relay_pressure(&reading);
            }
        }
    }

    fn apply_relay_pressure(&self, reading: &RelayStatsReading) {
        let pressure = match self.pressure_window.lock() {
            Ok(mut window) => window.observe(&reading.snapshot),
            Err(_) => {
                warn!("relay pressure window lock poisoned; skipping relay pressure update");
                return;
            }
        };
        self.apply_relay_pressure_with_snapshot(reading, &pressure);
    }

    fn apply_relay_pressure_with_snapshot(
        &self,
        reading: &RelayStatsReading,
        pressure_snapshot: &RelayPressureSnapshot,
    ) {
        let relay = &reading.snapshot;
        let room_registry = match self.catalog.registry_snapshot() {
            Some(registry) => registry,
            None => {
                warn!("room registry read lock poisoned; skipping relay pressure update");
                return;
            }
        };
        let mut suggestions = Vec::new();
        if let Ok(mut controller) = self.qoe_controller.lock() {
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
            publish_adaptation_request(&self.events, suggestion);
        }
    }
}
