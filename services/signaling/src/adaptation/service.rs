use super::{
    qoe_controller::{QoeController, QoeSuggestion},
    qoe_signal::QoePressure,
    relay_pressure_window::{RelayPressureSnapshot, RelayPressureWindow},
};
use crate::{relay::RelayStatsSnapshot, room::RoomKey};
use moqcast_core::protocol::SubscriberQoeReport;
use std::{sync::Mutex, time::Instant};

#[derive(Default)]
pub(crate) struct AdaptationService {
    controller: Mutex<QoeController>,
    relay_window: Mutex<RelayPressureWindow>,
}

impl AdaptationService {
    pub(crate) fn observe_report(
        &self,
        room: RoomKey,
        report: SubscriberQoeReport,
    ) -> Option<QoeSuggestion> {
        self.controller.lock().ok()?.observe_report(room, report)
    }

    pub(super) fn observe_relay_stats(
        &self,
        stats: &RelayStatsSnapshot,
    ) -> Option<RelayPressureSnapshot> {
        Some(self.relay_window.lock().ok()?.observe(stats))
    }

    pub(super) fn observe_relay_pressure(
        &self,
        room: RoomKey,
        publisher_id: String,
        track: String,
        pressure: QoePressure,
    ) -> Option<QoeSuggestion> {
        self.controller
            .lock()
            .ok()?
            .observe_relay_pressure(room, publisher_id, track, pressure)
    }

    pub(crate) fn latest_relay_pressure(&self) -> Option<RelayPressureSnapshot> {
        Some(self.relay_window.lock().ok()?.latest())
    }

    pub(crate) fn prune_stale(&self, now: Instant) {
        if let Ok(mut controller) = self.controller.lock() {
            controller.prune_stale(now);
        }
    }

    pub(crate) fn track_window_count(&self) -> Option<usize> {
        Some(self.controller.lock().ok()?.track_window_count())
    }

    pub(crate) fn is_available(&self) -> bool {
        self.controller.lock().is_ok()
    }
}
