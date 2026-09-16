use super::{RoomKey, SubscriberQoeReport};
use std::{collections::HashMap, time::Instant};

#[derive(Default)]
pub(super) struct QoeController {
    pub(super) tracks: HashMap<QoeTrackKey, TrackQoeWindow>,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(super) struct QoeTrackKey {
    pub(super) room: RoomKey,
    pub(super) publisher_id: String,
    pub(super) track: String,
}

#[derive(Default)]
pub(super) struct TrackQoeWindow {
    pub(super) samples: HashMap<String, QoeSample>,
    pub(super) last_adaptation_at: Option<Instant>,
}

pub(super) struct QoeSample {
    pub(super) reported_at: Instant,
    pub(super) pressure: QoePressure,
    pub(super) source: &'static str,
    pub(super) reason: &'static str,
    pub(super) score: u32,
    pub(super) consecutive_bad_reports: u32,
    pub(super) consecutive_severe_reports: u32,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) enum QoePressure {
    Normal,
    Congested,
    Severe,
}

pub(super) struct QoeSuggestion {
    pub(super) room: RoomKey,
    pub(super) publisher_id: String,
    pub(super) track: String,
    pub(super) target_state: &'static str,
    pub(super) source: &'static str,
    pub(super) reason: &'static str,
    pub(super) sample_count: usize,
    pub(super) bad_sample_count: usize,
    pub(super) severe_sample_count: usize,
    pub(super) max_score: u32,
    pub(super) avg_score: u32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct PressureSignal {
    pub(super) pressure: QoePressure,
    pub(super) source: &'static str,
    pub(super) reason: &'static str,
    pub(super) score: u32,
}

impl QoeController {
    pub(super) fn observe_report(
        &mut self,
        room: RoomKey,
        report: SubscriberQoeReport,
    ) -> Option<QoeSuggestion> {
        super::observe_qoe_report(self, room, report)
    }

    pub(super) fn observe_relay_pressure(
        &mut self,
        room: RoomKey,
        publisher_id: String,
        track: String,
        pressure: QoePressure,
    ) -> Option<QoeSuggestion> {
        super::observe_relay_pressure(self, room, publisher_id, track, pressure)
    }
}
