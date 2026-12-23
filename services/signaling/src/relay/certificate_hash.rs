//! Configured and discovered Relay certificate fingerprints.

use anyhow::Context;
use reqwest::{header::HeaderValue, Client, Url};
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tracing::warn;

const POLL_INTERVAL: Duration = Duration::from_secs(2);
const MAX_AGE: Duration = Duration::from_secs(6);

#[derive(Clone)]
pub(crate) enum RelayCertificateHash {
    Disabled,
    Configured([u8; 32]),
    Discovered(watch::Receiver<Option<ObservedCertificateHash>>),
}

pub(crate) struct ObservedCertificateHash {
    hash: [u8; 32],
    observed_at: Instant,
}

#[derive(Debug)]
pub(crate) struct CertificateHashUnavailable;

impl RelayCertificateHash {
    pub(crate) fn current(&self) -> Result<Option<[u8; 32]>, CertificateHashUnavailable> {
        match self {
            Self::Disabled => Ok(None),
            Self::Configured(hash) => Ok(Some(*hash)),
            Self::Discovered(updates) => updates
                .borrow()
                .as_ref()
                .filter(|reading| reading.observed_at.elapsed() <= MAX_AGE)
                .map(|reading| Some(reading.hash))
                .ok_or(CertificateHashUnavailable),
        }
    }
}

pub(crate) struct RelayCertificateHashPoller {
    url: Url,
    access_token: HeaderValue,
    client: Client,
    updates: watch::Sender<Option<ObservedCertificateHash>>,
}

impl RelayCertificateHashPoller {
    pub(crate) fn new(
        stats_url: &Url,
        access_token: HeaderValue,
    ) -> anyhow::Result<(RelayCertificateHash, Self)> {
        let url = stats_url.join("/v1/media/certificate-hash")?;
        let client = Client::builder()
            .timeout(POLL_INTERVAL)
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        let (updates, receiver) = watch::channel(None);
        Ok((
            RelayCertificateHash::Discovered(receiver),
            Self {
                url,
                access_token,
                client,
                updates,
            },
        ))
    }

    pub(crate) async fn run(self, mut shutdown: watch::Receiver<bool>) {
        let mut interval = tokio::time::interval(POLL_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = shutdown.wait_for(|stopping| *stopping) => return,
                _ = interval.tick() => {}
            }
            let result = tokio::select! {
                _ = shutdown.wait_for(|stopping| *stopping) => return,
                result = self.fetch() => result,
            };
            match result {
                Ok(hash) => {
                    self.updates.send_replace(Some(ObservedCertificateHash {
                        hash,
                        observed_at: Instant::now(),
                    }));
                }
                Err(error) => warn!(%error, "Relay certificate fingerprint unavailable"),
            }
        }
    }

    async fn fetch(&self) -> anyhow::Result<[u8; 32]> {
        let response = self
            .client
            .get(self.url.clone())
            .header("x-moqcast-stats-token", self.access_token.clone())
            .send()
            .await?;
        anyhow::ensure!(
            response.status().is_success(),
            "Relay returned {}",
            response.status()
        );
        response
            .json()
            .await
            .context("invalid Relay certificate fingerprint response")
    }
}

pub(crate) fn parse_certificate_hash(input: &str) -> anyhow::Result<[u8; 32]> {
    let trimmed = input.trim();

    if trimmed.starts_with('[') || trimmed.contains(',') {
        let bytes = trimmed
            .trim_matches(|value| value == '[' || value == ']')
            .split(',')
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(|value| {
                value
                    .parse::<u8>()
                    .map_err(|error| anyhow::anyhow!("invalid certificate hash byte: {error}"))
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        return bytes
            .try_into()
            .map_err(|_| anyhow::anyhow!("certificate hash must be 32 bytes"));
    }

    let hex = trimmed
        .chars()
        .filter(|value| value.is_ascii_hexdigit())
        .collect::<String>();
    if hex.len() != 64 {
        anyhow::bail!("certificate hash must be 32 bytes or 64 hex characters");
    }

    let mut bytes = [0; 32];
    for (index, byte) in bytes.iter_mut().enumerate() {
        let start = index * 2;
        *byte = u8::from_str_radix(&hex[start..start + 2], 16)?;
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::observability::readyz;
    use crate::tests::{test_state, valid_session_request};
    use axum::{
        body::{to_bytes, Body},
        extract::State,
        http::{header::CONTENT_TYPE, Request, StatusCode},
        response::Response,
        Router,
    };
    use moqcast_core::CreateSessionResponse;
    use tower::ServiceExt;

    async fn create_session(app: &Router) -> Response {
        app.clone()
            .oneshot(
                Request::post("/v1/session")
                    .header(CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        serde_json::to_vec(&valid_session_request()).unwrap(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn session_requires_a_fresh_discovered_hash() {
        let stats_url = "http://relay.example.test:4444/stats".parse().unwrap();
        let (hash, poller) =
            RelayCertificateHashPoller::new(&stats_url, HeaderValue::from_static("relay-secret"))
                .unwrap();
        assert_eq!(
            poller.url.as_str(),
            "http://relay.example.test:4444/v1/media/certificate-hash"
        );
        let mut state = test_state();
        state.media_certificate_hash = hash;
        let app = crate::build_router(&state);

        assert_eq!(
            readyz(State(state.observability())).await,
            Err(StatusCode::SERVICE_UNAVAILABLE)
        );
        assert_eq!(
            create_session(&app).await.status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(state.sessions.session_count().unwrap(), 0);

        for expected in [[12; 32], [24; 32]] {
            poller.updates.send_replace(Some(ObservedCertificateHash {
                hash: expected,
                observed_at: Instant::now(),
            }));
            assert_eq!(readyz(State(state.observability())).await, Ok("ok"));
            let response = create_session(&app).await;
            assert_eq!(response.status(), StatusCode::OK);
            let body = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
            let session: CreateSessionResponse = serde_json::from_slice(&body).unwrap();
            assert_eq!(session.media_certificate_hash, Some(expected.to_vec()));
        }

        poller.updates.send_replace(Some(ObservedCertificateHash {
            hash: [24; 32],
            observed_at: Instant::now() - MAX_AGE - Duration::from_secs(1),
        }));
        assert_eq!(
            readyz(State(state.observability())).await,
            Err(StatusCode::SERVICE_UNAVAILABLE)
        );
        assert_eq!(
            create_session(&app).await.status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(state.sessions.session_count().unwrap(), 2);
    }
}
