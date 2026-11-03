//! Relay stats polling, freshness cache and counter-delta windows.

pub(crate) use moqcast_core::protocol::{
    RelayStatsResponse as RelayStatsSnapshot, RelaySubscriberStats as RelaySubscriberStatsSnapshot,
    RelayTrackStats as RelayTrackStatsSnapshot,
};
use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
    time::{Duration, Instant},
};
use tokio::sync::{watch, watch::Receiver};
use tracing::warn;

const RELAY_STATS_POLL_INTERVAL: Duration = Duration::from_secs(2);
const RELAY_STATS_MAX_AGE: Duration = Duration::from_secs(6);

#[derive(Clone)]
pub(crate) struct RelayStatsService {
    url: String,
    access_token: Option<String>,
    client: reqwest::Client,
    poll_interval: Duration,
    cache: Arc<RwLock<RelayStatsCache>>,
    updates: watch::Sender<Option<Arc<RelayStatsReading>>>,
}

#[derive(Clone)]
pub(crate) struct RelayStatsReading {
    pub(crate) snapshot: RelayStatsSnapshot,
    pub(crate) pressure: RelayPressureSnapshot,
    observed_at: Instant,
}

#[derive(Default)]
struct RelayStatsCache {
    window: RelayStatsWindow,
    latest: Option<Arc<RelayStatsReading>>,
}

impl RelayStatsService {
    pub(crate) fn new(url: String, client: reqwest::Client) -> Self {
        let (updates, _) = watch::channel(None);
        Self {
            url,
            access_token: None,
            client,
            poll_interval: RELAY_STATS_POLL_INTERVAL,
            cache: Arc::new(RwLock::new(RelayStatsCache::default())),
            updates,
        }
    }

    pub(crate) fn with_access_token(mut self, access_token: Option<String>) -> Self {
        self.access_token = access_token.filter(|token| !token.trim().is_empty());
        self
    }

    pub(crate) fn latest(&self) -> Option<Arc<RelayStatsReading>> {
        self.latest_at(Instant::now())
    }

    fn latest_at(&self, now: Instant) -> Option<Arc<RelayStatsReading>> {
        self.cache
            .read()
            .ok()
            .and_then(|cache| cache.latest.clone())
            .filter(|reading| {
                now.saturating_duration_since(reading.observed_at) <= RELAY_STATS_MAX_AGE
            })
    }

    pub(crate) fn subscribe(&self) -> Receiver<Option<Arc<RelayStatsReading>>> {
        self.updates.subscribe()
    }

    pub(crate) async fn run(&self, mut shutdown: Receiver<bool>) {
        if *shutdown.borrow() {
            return;
        }
        let mut interval = tokio::time::interval(self.poll_interval);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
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
            let snapshot = match self.fetch().await {
                Some(snapshot) => snapshot,
                None => continue,
            };
            if self.store_snapshot(snapshot, Instant::now()).is_none() {
                continue;
            }
        }
    }

    fn store_snapshot(
        &self,
        snapshot: RelayStatsSnapshot,
        observed_at: Instant,
    ) -> Option<Arc<RelayStatsReading>> {
        let reading = match self.cache.write() {
            Ok(mut cache) => cache.observe(snapshot, observed_at),
            Err(_) => {
                warn!("relay stats cache lock poisoned; dropping snapshot");
                return None;
            }
        };
        self.updates.send_replace(Some(reading.clone()));
        Some(reading)
    }

    async fn fetch(&self) -> Option<RelayStatsSnapshot> {
        let request = self.client.get(&self.url);
        let request = if let Some(access_token) = &self.access_token {
            request.header("x-moqcast-stats-token", access_token)
        } else {
            request
        };
        match request.send().await {
            Ok(response) if response.status().is_success() => match response.json().await {
                Ok(snapshot) => Some(snapshot),
                Err(error) => {
                    warn!(%error, "relay stats snapshot decode failed");
                    None
                }
            },
            Ok(response) => {
                warn!(status = %response.status(), "relay stats snapshot request failed");
                None
            }
            Err(error) => {
                warn!(%error, "relay stats snapshot request unavailable");
                None
            }
        }
    }

    #[cfg(test)]
    fn with_poll_interval(mut self, poll_interval: Duration) -> Self {
        self.poll_interval = poll_interval;
        self
    }
}

impl RelayStatsCache {
    fn observe(
        &mut self,
        snapshot: RelayStatsSnapshot,
        observed_at: Instant,
    ) -> Arc<RelayStatsReading> {
        let pressure = self.window.observe(&snapshot);
        let reading = Arc::new(RelayStatsReading {
            snapshot,
            pressure,
            observed_at,
        });
        self.latest = Some(reading.clone());
        reading
    }
}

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
pub(crate) struct RelayStatsWindow {
    previous: HashMap<RelayTrackKey, RelayTrackPressureSample>,
}

#[derive(Clone, Default)]
pub(crate) struct RelayPressureSnapshot {
    tracks: HashMap<RelayTrackKey, RelayTrackPressureSample>,
}

impl RelayStatsWindow {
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
        RelayPressureSnapshot { tracks }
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
mod service_tests {
    use super::*;
    use axum::{
        extract::State,
        http::StatusCode,
        response::{IntoResponse, Response},
        routing::get,
        Json, Router,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn relay_stats_cache_starts_unavailable_and_expires_stale_readings() {
        let service = RelayStatsService::new(
            "http://relay.invalid/stats".to_string(),
            reqwest::Client::new(),
        );
        let observed_at = Instant::now();
        assert!(service.latest_at(observed_at).is_none());
        service
            .cache
            .write()
            .expect("relay stats cache lock")
            .observe(RelayStatsSnapshot::default(), observed_at);
        assert!(service.latest_at(observed_at).is_some());
        assert!(service
            .latest_at(observed_at + RELAY_STATS_MAX_AGE + Duration::from_millis(1))
            .is_none());
    }

    #[test]
    fn relay_stats_cache_recovers_with_a_fresh_snapshot() {
        let service = RelayStatsService::new(
            "http://relay.invalid/stats".to_string(),
            reqwest::Client::new(),
        );
        let first_at = Instant::now();
        service
            .cache
            .write()
            .expect("relay stats cache lock")
            .observe(RelayStatsSnapshot::default(), first_at);
        let recovered_at = first_at + RELAY_STATS_MAX_AGE + Duration::from_secs(1);
        assert!(service.latest_at(recovered_at).is_none());

        let recovered = RelayStatsSnapshot {
            active_publishers: 2,
            ..Default::default()
        };
        service
            .cache
            .write()
            .expect("relay stats cache lock")
            .observe(recovered, recovered_at);
        assert_eq!(
            service
                .latest_at(recovered_at)
                .expect("fresh relay stats")
                .snapshot
                .active_publishers,
            2
        );
    }

    #[test]
    fn relay_stats_service_shares_one_reading_with_cache_and_subscribers() {
        let service = RelayStatsService::new(
            "http://relay.invalid/stats".to_string(),
            reqwest::Client::new(),
        );
        let mut updates = service.subscribe();
        let observed_at = Instant::now();
        let reading = service
            .store_snapshot(
                RelayStatsSnapshot {
                    active_subscribers: 3,
                    ..Default::default()
                },
                observed_at,
            )
            .expect("store relay stats snapshot");

        assert!(updates.has_changed().expect("relay stats update state"));
        let update = updates
            .borrow_and_update()
            .clone()
            .expect("relay stats subscriber update");
        let cached = service
            .latest_at(observed_at)
            .expect("cached relay stats reading");
        assert!(Arc::ptr_eq(&reading, &update));
        assert!(Arc::ptr_eq(&reading, &cached));
        assert_eq!(cached.snapshot.active_subscribers, 3);
    }

    #[tokio::test]
    async fn relay_stats_service_recovers_after_a_failed_poll() {
        async fn stats(State(attempts): State<Arc<AtomicUsize>>) -> Response {
            if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
            Json(RelayStatsSnapshot {
                active_publishers: 4,
                ..Default::default()
            })
            .into_response()
        }

        let attempts = Arc::new(AtomicUsize::new(0));
        let app = Router::new()
            .route("/stats", get(stats))
            .with_state(attempts.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fake relay");
        let address = listener.local_addr().expect("fake relay address");
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let service =
            RelayStatsService::new(format!("http://{address}/stats"), reqwest::Client::new())
                .with_poll_interval(Duration::from_millis(20));
        let mut updates = service.subscribe();
        let (shutdown, shutdown_rx) = watch::channel(false);
        let poller = tokio::spawn({
            let service = service.clone();
            async move { service.run(shutdown_rx).await }
        });

        let reading = tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                updates.changed().await.expect("relay stats update channel");
                if let Some(reading) = updates.borrow_and_update().clone() {
                    break reading;
                }
            }
        })
        .await
        .expect("relay stats service recovers");
        assert_eq!(reading.snapshot.active_publishers, 4);
        assert!(attempts.load(Ordering::SeqCst) >= 2);

        shutdown.send_replace(true);
        tokio::time::timeout(Duration::from_secs(1), poller)
            .await
            .expect("relay stats poller stops")
            .expect("relay stats poller completes");
        server.abort();
        let _ = server.await;
    }
}

#[cfg(test)]
mod stats_tests {
    use super::*;
    use crate::tests::relay_track;
    use crate::{
        adaptation::qoe_controller::QoePressure,
        adaptation::relay_pressure_policy::{
            relay_track_pressure, relay_transport_state, room_for_relay_namespace,
        },
    };

    #[test]
    fn relay_namespace_maps_to_room_and_publisher() {
        let (room, publisher_id) =
            room_for_relay_namespace("tenant/demo/room/live_123/publisher/publisher-1")
                .expect("valid relay namespace");

        assert_eq!(room.tenant_id, "demo");
        assert_eq!(room.room_id, "live_123");
        assert_eq!(publisher_id, "publisher-1");
        assert!(room_for_relay_namespace("tenant/demo/invalid").is_none());
    }

    #[test]
    fn relay_track_pressure_uses_queue_and_slow_viewer_thresholds() {
        let track = relay_track();
        let sample = RelayTrackPressureSample::default();
        let normal_subscriber = RelaySubscriberStatsSnapshot {
            namespace: track.namespace.clone(),
            track: track.track.clone(),
            queued_objects: 4,
            queued_bytes: 4096,
            slow_strikes: 0,
            ..Default::default()
        };
        assert_eq!(
            relay_track_pressure(&sample, &[&normal_subscriber]),
            QoePressure::Normal
        );

        let congested_subscriber = RelaySubscriberStatsSnapshot {
            queued_objects: 16,
            ..normal_subscriber.clone()
        };
        assert_eq!(
            relay_track_pressure(&sample, &[&congested_subscriber]),
            QoePressure::Congested
        );

        let severe_subscriber = RelaySubscriberStatsSnapshot {
            slow_strikes: 8,
            ..normal_subscriber
        };
        assert_eq!(
            relay_track_pressure(&sample, &[&severe_subscriber]),
            QoePressure::Severe
        );
    }

    #[test]
    fn one_slow_viewer_does_not_downshift_healthy_viewers() {
        let healthy = RelaySubscriberStatsSnapshot {
            queued_objects: 4,
            ..Default::default()
        };
        let slow = RelaySubscriberStatsSnapshot {
            queued_objects: 80,
            slow_strikes: 10,
            ..Default::default()
        };
        let sample = RelayTrackPressureSample {
            slow_subscribers: 1,
            ..Default::default()
        };
        assert_eq!(
            relay_track_pressure(&sample, &[&slow, &healthy]),
            QoePressure::Normal
        );
        assert_eq!(
            relay_track_pressure(&sample, &[&slow, &healthy, &healthy]),
            QoePressure::Normal
        );
        assert_eq!(
            relay_track_pressure(&sample, &[&slow, &slow, &healthy]),
            QoePressure::Severe
        );
        assert_eq!(
            relay_track_pressure(&sample, &[&healthy; 20]),
            QoePressure::Normal
        );
    }

    #[test]
    fn relay_datagram_failures_count_as_transport_pressure() {
        let sample = RelayTrackPressureSample {
            fanout_datagram_objects: 80,
            fanout_datagram_send_failures: 30,
            ..Default::default()
        };

        assert_eq!(relay_track_pressure(&sample, &[]), QoePressure::Severe);
    }

    #[test]
    fn relay_transport_ratios_require_enough_samples() {
        let sample = RelayTrackPressureSample {
            fanout_datagram_send_failures: 4,
            ..Default::default()
        };

        assert_eq!(
            relay_transport_state(&sample, &[]),
            moqcast_core::MediaCongestionState::Normal
        );
        assert_eq!(relay_track_pressure(&sample, &[]), QoePressure::Normal);
    }

    #[test]
    fn relay_stream_delivery_is_not_evidence_of_congestion() {
        let sample = RelayTrackPressureSample {
            ingested_datagram_objects: 80,
            fanout_datagram_objects: 40,
            fanout_stream_objects: 40,
            ..Default::default()
        };

        assert_eq!(relay_track_pressure(&sample, &[]), QoePressure::Normal);
    }

    #[test]
    fn relay_stats_window_uses_deltas_and_handles_counter_resets() {
        let mut window = RelayStatsWindow::default();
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
