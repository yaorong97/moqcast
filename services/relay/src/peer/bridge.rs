//! Pull and push media between relays, retrying until the rule is removed.
use super::{Direction, PeerSpec};
use anyhow::{Context, Result};
use moqcast_client::{NativeClient, NativeClientConfig, Publisher, Subscriber, SubscriberEvent};
use moqcast_core::{
    dev_media_token, sign_media_token, CreateSessionResponse, MediaCongestionPolicy,
    MediaProtocolVersion, MediaTokenClaims, Namespace, SelectedCapabilities, SessionRole,
    PROTOCOL_SCHEMA_VERSION,
};
use reqwest::Url;
use serde::Serialize;
use std::{
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};
use tracing::warn;
use uuid::Uuid;

const RETRY_MIN: Duration = Duration::from_millis(250);
const RETRY_MAX: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Phase {
    Connecting,
    Forwarding,
    Retrying,
}

#[derive(Debug, Clone, Serialize)]
pub(super) struct ProgressSnapshot {
    state: Phase,
    attempts: u64,
    forwarded_objects: u64,
    last_error: Option<String>,
}

impl Default for ProgressSnapshot {
    fn default() -> Self {
        Self {
            state: Phase::Connecting,
            attempts: 0,
            forwarded_objects: 0,
            last_error: None,
        }
    }
}

#[derive(Default)]
pub(super) struct Progress(Mutex<ProgressSnapshot>);

impl Progress {
    fn lock(&self) -> MutexGuard<'_, ProgressSnapshot> {
        // A partial telemetry update does not affect ownership or retries.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn snapshot(&self) -> ProgressSnapshot {
        self.lock().clone()
    }
}

pub(super) async fn run(
    spec: PeerSpec,
    local_endpoint: String,
    media_token_secret: Option<String>,
    progress: Arc<Progress>,
) {
    let mut backoff = RETRY_MIN;
    loop {
        {
            let mut status = progress.lock();
            status.state = Phase::Connecting;
            status.attempts += 1;
        }
        let started = std::time::Instant::now();
        let result = bridge_once(
            &spec,
            &local_endpoint,
            media_token_secret.as_deref(),
            &progress,
        )
        .await;
        if started.elapsed() >= RETRY_MAX {
            backoff = RETRY_MIN;
        }
        let error = result.err().map(|e| format!("{e:#}"));
        if let Some(error) = &error {
            warn!(track = %spec.track, %error, "relay forwarding attempt failed");
        }
        {
            let mut status = progress.lock();
            status.state = Phase::Retrying;
            status.last_error = error;
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(RETRY_MAX);
    }
}

// Explicitly close the publisher endpoint on cancellation as well as error.
// Otherwise SDK-owned control/FIN tasks can keep a stopped rule alive.
struct Output(Publisher);
impl Drop for Output {
    fn drop(&mut self) {
        self.0
            .endpoint()
            .close(wtransport::VarInt::from_u32(0), b"forwarding stopped");
    }
}

async fn bridge_once(
    spec: &PeerSpec,
    local_endpoint: &str,
    media_token_secret: Option<&str>,
    progress: &Progress,
) -> Result<()> {
    let (source, destination) = match spec.direction {
        Direction::Pull => (spec.endpoint.as_str(), local_endpoint),
        Direction::Push => (local_endpoint, spec.endpoint.as_str()),
    };
    let (mut subscriber, mut publisher) = tokio::time::timeout(Duration::from_secs(15), async {
        let subscriber =
            connect_subscriber(source, &spec.namespace, &spec.track, media_token_secret).await?;
        let publisher =
            Output(connect_publisher(destination, &spec.namespace, media_token_secret).await?);
        Ok::<_, anyhow::Error>((subscriber, publisher))
    })
    .await
    .context("forwarding connection timed out")??;
    let track = moqcast_core::TrackName(spec.track.clone());
    tokio::time::timeout(
        Duration::from_secs(15),
        publisher.0.publish(
            &track,
            subscriber
                .track_properties(&spec.track)
                .context("missing subscribed track properties")?,
        ),
    )
    .await
    .context("forwarding publish timed out")??;
    {
        let mut status = progress.lock();
        status.state = Phase::Forwarding;
        status.last_error = None;
    }
    let destination_connection = publisher.0.connection().clone();
    loop {
        let event = tokio::select! {
            _ = destination_connection.closed() => anyhow::bail!("forwarding destination disconnected"),
            event = subscriber.next_event() => event?,
        };
        let Some(event) = event else { break };
        match event {
            SubscriberEvent::Object { object, .. } => {
                tokio::time::timeout(Duration::from_secs(15), publisher.0.send(&track, &object))
                    .await
                    .context("forwarding send timed out")??;
                progress.lock().forwarded_objects += 1;
            }
            SubscriberEvent::SubgroupFin {
                group_id,
                subgroup_id,
                ..
            } => {
                publisher
                    .0
                    .finish_subgroup(&track, group_id, subgroup_id)
                    .await?;
            }
            SubscriberEvent::SubgroupReset {
                group_id,
                subgroup_id,
                error_code,
                ..
            } => {
                publisher
                    .0
                    .reset_subgroup(&track, group_id, subgroup_id, error_code)?;
            }
            SubscriberEvent::FetchReset {
                request_id,
                error_code,
            } => {
                tracing::debug!(request_id, error_code, "upstream history fill reset");
            }
            SubscriberEvent::PublishDone { .. } => break,
        }
    }
    tokio::time::timeout(Duration::from_secs(15), publisher.0.finish())
        .await
        .context("forwarding finish timed out")??;
    Ok(())
}

pub(super) async fn connect_subscriber(
    endpoint: &str,
    namespace: &Namespace,
    track: &str,
    media_token_secret: Option<&str>,
) -> Result<Subscriber> {
    let session = peer_session(
        endpoint,
        namespace,
        SessionRole::Subscriber,
        media_token_secret,
    )?;
    let client = NativeClient::new(peer_client_config()?);
    client
        .connect_live_subscriber(&session, track)
        .await
        .with_context(|| format!("connect relay subscriber to {endpoint}"))
}

pub(super) async fn connect_publisher(
    endpoint: &str,
    namespace: &Namespace,
    media_token_secret: Option<&str>,
) -> Result<Publisher> {
    let session = peer_session(
        endpoint,
        namespace,
        SessionRole::Publisher,
        media_token_secret,
    )?;
    let client = NativeClient::new(peer_client_config()?);
    client
        .connect_publisher(&session)
        .await
        .with_context(|| format!("connect relay publisher to {endpoint}"))
}

fn peer_client_config() -> Result<NativeClientConfig> {
    Ok(NativeClientConfig {
        signaling_url: Url::parse("http://127.0.0.1/")?,
        // Peer mode intentionally skips certificate verification until
        // peer identity and authentication are added by the control plane.
        allow_insecure_certificate: true,
    })
}

fn peer_session(
    endpoint: &str,
    namespace: &Namespace,
    role: SessionRole,
    media_token_secret: Option<&str>,
) -> Result<CreateSessionResponse> {
    let endpoint = Url::parse(endpoint)
        .with_context(|| format!("invalid peer endpoint {endpoint}"))?
        .to_string();
    let selected = SelectedCapabilities {
        transport: "webtransport".into(),
        moq_draft: "draft-23".into(),
        object_format: "opaque".into(),
        media_protocol: MediaProtocolVersion::Moqt,
        video_codec: None,
        audio_codec: None,
        allowed_video_profiles: Vec::new(),
    };
    let session_id = Uuid::new_v4();
    let token = match media_token_secret {
        Some(secret) => sign_media_token(
            &MediaTokenClaims {
                session_id,
                role,
                tenant_id: namespace.tenant_id.clone(),
                room_id: namespace.room_id.0.clone(),
                publisher_id: namespace.publisher_id.0.clone(),
                exp: u64::MAX,
            },
            secret,
        )?,
        None => dev_media_token(session_id, role, namespace),
    };
    Ok(CreateSessionResponse {
        schema_version: PROTOCOL_SCHEMA_VERSION,
        session_id,
        endpoint,
        namespace: namespace.clone(),
        token,
        signaling_ticket: String::new(),
        media_certificate_hash: None,
        congestion_policy: MediaCongestionPolicy::default(),
        selected,
    })
}

#[cfg(test)]
mod session_tests {
    use super::*;
    use moqcast_core::{verify_media_token, RoomId, UserId};

    fn namespace() -> Namespace {
        Namespace {
            tenant_id: "demo".into(),
            room_id: RoomId("live_1".into()),
            publisher_id: UserId("publisher_1".into()),
        }
    }

    #[test]
    fn peer_session_uses_dev_token_without_secret() {
        let session = peer_session(
            "https://127.0.0.1:4443/moq",
            &namespace(),
            SessionRole::Subscriber,
            None,
        )
        .expect("peer session");
        let claims = verify_media_token(&session.token, None).expect("dev token");
        assert_eq!(claims.role, SessionRole::Subscriber);
        assert_eq!(claims.publisher_id, "publisher_1");
    }

    #[test]
    fn peer_session_signs_token_with_shared_secret() {
        let session = peer_session(
            "https://127.0.0.1:4443/moq",
            &namespace(),
            SessionRole::Publisher,
            Some("peer-secret"),
        )
        .expect("peer session");
        let claims = verify_media_token(&session.token, Some("peer-secret")).expect("signed token");
        assert_eq!(claims.role, SessionRole::Publisher);
        assert!(verify_media_token(&session.token, Some("wrong-secret")).is_err());
    }
}
