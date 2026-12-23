//! Relay pressure control loop and adaptation dispatch.

use super::{
    publish_adaptation_request,
    relay_pressure_policy::{relay_track_pressure, room_for_relay_namespace},
    AdaptationService,
};
use crate::{
    catalog::catalog_service::CatalogService,
    events::RoomEventHub,
    relay::{stats::RelayStatsReading, stats_index::RelayStatsIndex},
};
use std::sync::Arc;
use tokio::sync::watch::Receiver;
use tracing::warn;

pub(crate) struct RelayPressureAdapter {
    catalog: Arc<CatalogService>,
    adaptation: Arc<AdaptationService>,
    events: Arc<RoomEventHub>,
}

impl RelayPressureAdapter {
    pub(crate) fn new(
        catalog: Arc<CatalogService>,
        adaptation: Arc<AdaptationService>,
        events: Arc<RoomEventHub>,
    ) -> Self {
        Self {
            catalog,
            adaptation,
            events,
        }
    }

    pub(crate) async fn run(
        self,
        mut updates: Receiver<Option<Arc<RelayStatsReading>>>,
        mut shutdown: Receiver<bool>,
    ) {
        while !*shutdown.borrow() {
            let reading = updates.borrow_and_update().clone();
            if let Some(reading) = reading {
                self.apply_relay_pressure(&reading);
            }
            tokio::select! {
                result = updates.changed() => {
                    if result.is_err() {
                        break;
                    }
                }
                _ = shutdown.wait_for(|stopped| *stopped) => break,
            }
        }
    }

    fn apply_relay_pressure(&self, reading: &RelayStatsReading) {
        let relay = &reading.snapshot;
        let Some(pressure_snapshot) = self.adaptation.observe_relay_stats(relay) else {
            warn!("relay pressure window lock poisoned; skipping relay pressure update");
            return;
        };
        let Some(catalog) = self.catalog.snapshot() else {
            warn!("room registry read lock poisoned; skipping relay pressure update");
            return;
        };
        let index = RelayStatsIndex::new(relay);
        for track in &relay.track_stats {
            let Some((room, publisher_id)) = room_for_relay_namespace(&track.namespace) else {
                continue;
            };
            if !catalog.publisher_publishes_track(&room, &publisher_id, &track.track) {
                continue;
            }
            let sample = pressure_snapshot.track(&track.namespace, &track.track);
            let subscribers = index.subscribers(&track.namespace, &track.track);
            let pressure = relay_track_pressure(&sample, subscribers);
            if let Some(suggestion) = self.adaptation.observe_relay_pressure(
                room,
                publisher_id,
                track.track.clone(),
                pressure,
            ) {
                publish_adaptation_request(&self.events, suggestion);
            }
        }
    }
}
