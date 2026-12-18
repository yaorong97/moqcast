//! Relay stats polling and freshness cache.

use axum::http::HeaderValue;
pub(crate) use moqcast_core::protocol::{
    RelayStatsResponse as RelayStatsSnapshot, RelaySubscriberStats as RelaySubscriberStatsSnapshot,
    RelayTrackStats as RelayTrackStatsSnapshot,
};
use reqwest::Url;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use tokio::sync::{watch, watch::Receiver};
use tracing::warn;

const RELAY_STATS_POLL_INTERVAL: Duration = Duration::from_secs(2);
const RELAY_STATS_MAX_AGE: Duration = Duration::from_secs(6);

#[derive(Clone)]
pub(crate) struct RelayStatsService {
    url: Url,
    access_token: Option<HeaderValue>,
    client: reqwest::Client,
    poll_interval: Duration,
    cache: Arc<RwLock<RelayStatsCache>>,
    updates: watch::Sender<Option<Arc<RelayStatsReading>>>,
}

#[derive(Clone)]
pub(crate) struct RelayStatsReading {
    pub(crate) snapshot: RelayStatsSnapshot,
    observed_at: Instant,
}

#[derive(Default)]
struct RelayStatsCache {
    latest: Option<Arc<RelayStatsReading>>,
}

impl RelayStatsService {
    pub(crate) fn new(
        url: Url,
        access_token: Option<HeaderValue>,
        client: reqwest::Client,
    ) -> Self {
        let (updates, _) = watch::channel(None);
        Self {
            url,
            access_token,
            client,
            poll_interval: RELAY_STATS_POLL_INTERVAL,
            cache: Arc::new(RwLock::new(RelayStatsCache::default())),
            updates,
        }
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
        let request = self.client.get(self.url.clone());
        let request = if let Some(access_token) = &self.access_token {
            request.header("x-moqcast-stats-token", access_token.clone())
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
        let reading = Arc::new(RelayStatsReading {
            snapshot,
            observed_at,
        });
        self.latest = Some(reading.clone());
        reading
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
    fn relay_stats_cache_expires_and_recovers_with_a_fresh_snapshot() {
        let service = RelayStatsService::new(
            Url::parse("http://relay.invalid/stats").expect("relay stats URL"),
            None,
            reqwest::Client::new(),
        );
        let first_at = Instant::now();
        assert!(service.latest_at(first_at).is_none());
        service
            .cache
            .write()
            .expect("relay stats cache lock")
            .observe(RelayStatsSnapshot::default(), first_at);
        assert!(service.latest_at(first_at).is_some());

        let recovered_at = first_at + RELAY_STATS_MAX_AGE + Duration::from_secs(1);
        assert!(service.latest_at(recovered_at).is_none());
        service
            .cache
            .write()
            .expect("relay stats cache lock")
            .observe(
                RelayStatsSnapshot {
                    active_publishers: 2,
                    ..Default::default()
                },
                recovered_at,
            );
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
            Url::parse("http://relay.invalid/stats").expect("relay stats URL"),
            None,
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
        let service = RelayStatsService::new(
            Url::parse(&format!("http://{address}/stats")).expect("relay stats URL"),
            None,
            reqwest::Client::new(),
        )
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
