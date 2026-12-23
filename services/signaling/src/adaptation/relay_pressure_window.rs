//! Per-track Relay counter deltas used by adaptation and admin projections.

use crate::relay::stats::{RelayStatsSnapshot, RelayTrackStatsSnapshot};
use std::{collections::HashMap, sync::Arc};

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) struct RelayTrackKey {
    namespace: String,
    track: String,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct RelayTrackPressureSample {
    pub(crate) slow_subscribers: u64,
    pub(crate) ingested_datagram_objects: u64,
    pub(crate) fanout_datagram_objects: u64,
    pub(crate) fanout_datagram_send_failures: u64,
    pub(crate) fanout_stream_objects: u64,
}

#[derive(Default)]
pub(crate) struct RelayPressureWindow {
    previous: HashMap<RelayTrackKey, RelayTrackPressureSample>,
    latest: RelayPressureSnapshot,
}

#[derive(Clone, Default)]
pub(crate) struct RelayPressureSnapshot {
    tracks: Arc<HashMap<RelayTrackKey, RelayTrackPressureSample>>,
}

impl RelayPressureWindow {
    pub(crate) fn observe(&mut self, snapshot: &RelayStatsSnapshot) -> RelayPressureSnapshot {
        let current = snapshot
            .track_stats
            .iter()
            .map(|track| {
                (
                    RelayTrackKey::from(track),
                    RelayTrackPressureSample::from(track),
                )
            })
            .collect::<HashMap<_, _>>();
        let tracks = current
            .iter()
            .map(|(key, counters)| {
                let sample = self
                    .previous
                    .get(key)
                    .map_or_else(RelayTrackPressureSample::default, |previous| {
                        counters.delta_since(*previous)
                    });
                (key.clone(), sample)
            })
            .collect();
        self.previous = current;
        self.latest = RelayPressureSnapshot {
            tracks: Arc::new(tracks),
        };
        self.latest.clone()
    }

    pub(crate) fn latest(&self) -> RelayPressureSnapshot {
        self.latest.clone()
    }
}

impl RelayPressureSnapshot {
    pub(crate) fn track(&self, namespace: &str, track: &str) -> RelayTrackPressureSample {
        self.tracks
            .get(&RelayTrackKey {
                namespace: namespace.to_string(),
                track: track.to_string(),
            })
            .copied()
            .unwrap_or_default()
    }
}

impl From<&RelayTrackStatsSnapshot> for RelayTrackKey {
    fn from(track: &RelayTrackStatsSnapshot) -> Self {
        Self {
            namespace: track.namespace.clone(),
            track: track.track.clone(),
        }
    }
}

impl From<&RelayTrackStatsSnapshot> for RelayTrackPressureSample {
    fn from(track: &RelayTrackStatsSnapshot) -> Self {
        Self {
            slow_subscribers: track.slow_subscribers,
            ingested_datagram_objects: track.ingested_datagram_objects,
            fanout_datagram_objects: track.fanout_datagram_objects,
            fanout_datagram_send_failures: track.fanout_datagram_send_failures,
            fanout_stream_objects: track.fanout_stream_objects,
        }
    }
}

impl RelayTrackPressureSample {
    fn delta_since(self, previous: Self) -> Self {
        Self {
            slow_subscribers: counter_delta(self.slow_subscribers, previous.slow_subscribers),
            ingested_datagram_objects: counter_delta(
                self.ingested_datagram_objects,
                previous.ingested_datagram_objects,
            ),
            fanout_datagram_objects: counter_delta(
                self.fanout_datagram_objects,
                previous.fanout_datagram_objects,
            ),
            fanout_datagram_send_failures: counter_delta(
                self.fanout_datagram_send_failures,
                previous.fanout_datagram_send_failures,
            ),
            fanout_stream_objects: counter_delta(
                self.fanout_stream_objects,
                previous.fanout_stream_objects,
            ),
        }
    }
}

fn counter_delta(current: u64, previous: u64) -> u64 {
    if current >= previous {
        current - previous
    } else {
        current
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::relay_track;

    #[test]
    fn relay_pressure_window_uses_deltas_and_handles_counter_resets() {
        let mut window = RelayPressureWindow::default();
        let mut snapshot = RelayStatsSnapshot {
            track_stats: vec![RelayTrackStatsSnapshot {
                slow_subscribers: 20,
                ingested_datagram_objects: 100,
                fanout_datagram_objects: 80,
                fanout_datagram_send_failures: 20,
                fanout_stream_objects: 10,
                ..relay_track()
            }],
            ..Default::default()
        };

        let baseline = window.observe(&snapshot);
        assert_eq!(
            baseline.track(
                &snapshot.track_stats[0].namespace,
                &snapshot.track_stats[0].track
            ),
            RelayTrackPressureSample::default()
        );

        let namespace = snapshot.track_stats[0].namespace.clone();
        let track_name = snapshot.track_stats[0].track.clone();
        snapshot.track_stats[0].slow_subscribers += 2;
        snapshot.track_stats[0].ingested_datagram_objects += 40;
        snapshot.track_stats[0].fanout_datagram_objects += 30;
        snapshot.track_stats[0].fanout_datagram_send_failures += 10;
        snapshot.track_stats[0].fanout_stream_objects += 5;
        let delta = window.observe(&snapshot).track(&namespace, &track_name);
        assert_eq!(delta.slow_subscribers, 2);
        assert_eq!(delta.ingested_datagram_objects, 40);
        assert_eq!(delta.fanout_datagram_objects, 30);
        assert_eq!(delta.fanout_datagram_send_failures, 10);
        assert_eq!(delta.fanout_stream_objects, 5);

        snapshot.track_stats[0].slow_subscribers = 1;
        snapshot.track_stats[0].ingested_datagram_objects = 5;
        snapshot.track_stats[0].fanout_datagram_objects = 4;
        snapshot.track_stats[0].fanout_datagram_send_failures = 1;
        snapshot.track_stats[0].fanout_stream_objects = 2;
        let reset = window.observe(&snapshot).track(&namespace, &track_name);
        assert_eq!(reset.slow_subscribers, 1);
        assert_eq!(reset.ingested_datagram_objects, 5);
        assert_eq!(reset.fanout_datagram_objects, 4);
        assert_eq!(reset.fanout_datagram_send_failures, 1);
        assert_eq!(reset.fanout_stream_objects, 2);

        snapshot.track_stats.clear();
        window.observe(&snapshot);
        snapshot.track_stats.push(RelayTrackStatsSnapshot {
            slow_subscribers: 50,
            ingested_datagram_objects: 50,
            fanout_datagram_objects: 50,
            fanout_datagram_send_failures: 50,
            fanout_stream_objects: 50,
            ..relay_track()
        });
        assert_eq!(
            window.observe(&snapshot).track(&namespace, &track_name),
            RelayTrackPressureSample::default()
        );
    }
}
