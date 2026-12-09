//! A draft-23 relay that treats tuple names, properties and payloads as opaque.
//!
//! This module owns shared relay state, connection supervision and request dispatch.
//! Request handlers use `control` for control streams and `storage` for track state
//! and cache access; `subscribe` delegates live delivery to `live_output`.

mod control;
mod fetch;
mod live_output;
mod publish;
mod storage;
mod subscribe;

#[cfg(feature = "bench")]
pub use storage::bench;

use crate::state::RelayLimits;
use control::{establish_control, read_control, reject, ControlReader};
use moqcast_core::{protocol::RelayStatsResponse, Namespace, SessionRole};
use moqcast_transport::moqt::{
    self as wire, parameter, protocol as p, request_error, session_error, stream_error,
};
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};
use storage::{Key, Registry};
use tokio::{sync::Notify, task::JoinSet};
use wtransport::{
    stream::{RecvStream, SendStream},
    Connection, VarInt,
};

const IO_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_SESSION_REQUESTS: usize = 4096;
const MAX_CONCURRENT_REQUESTS: usize = 128;
const MAX_OBJECT_STREAMS: usize = 128;

pub struct MoqtRelayState {
    inner: Mutex<Registry>,
    limits: RelayLimits,
    fetch_slots: Arc<tokio::sync::Semaphore>,
    stats: Mutex<RelayStatsResponse>,
    /// Global "a track was just created" notify. Publishers call
    /// `notify_waiters()` after `Publication::register` succeeds so
    /// subscribers blocked in the rendezvous loop (which can fire
    /// before the publisher's track entry exists) can re-check the
    /// registry. The per-track `Arc<Notify>` on `Track::notify` only
    /// exists once the entry does, so it cannot cover the
    /// "subscriber arrived first" race. The thundering-herd
    /// reduction from the per-track notify is preserved for the
    /// post-`REQUEST_OK` drain, which is the hot path under load;
    /// this global notify is only consulted by the rendezvous loop
    /// which has at most a few concurrent waiters per room.
    created: Notify,
}
impl MoqtRelayState {
    pub fn snapshot(&self) -> anyhow::Result<RelayStatsResponse> {
        let registry = lock_state(&self.inner, "track registry")?;
        let mut result = self.counters().clone();
        result.schema_version = moqcast_core::PROTOCOL_SCHEMA_VERSION;
        result.active_publishers = registry.active_publishers();
        result.active_subscribers = registry.active_subscribers();
        // Per-track and per-subscriber counts: the signaling pressure
        // controller and admin join on these arrays. Without them, the
        // /stats endpoint looks healthy overall but every per-track
        // adaptation signal resolves to zero.
        result.track_stats = registry.track_stats();
        result.subscriber_stats = registry.subscriber_stats();
        result.replay_groups = registry.replay_groups();

        // Top-level aggregates (`total_enqueued_fanout_objects`,
        // `subscriber_queue_dropped_*`, `slow_subscribers`,
        // `slow_subscriber_disconnects`, `dropped_subscribers`) are
        // documented as process-wide cumulative counters. The relay's
        // `MoqtRelayState::stats` is never bumped for these — only
        // the per-track counters are. Project them here so `/stats` and
        // admin overview views agree with the per-track breakdown
        // instead of reporting zero totals. `dropped_subscribers`
        // specifically surfaces in the web demo's `断开的观看者` column
        // and is the relay's contract for "this subscriber was
        // forcibly removed by the relay" (currently the union of the
        // byte-budget overflow and delivery-channel-closed paths in
        // `Registry::ingest`).
        let sums = registry.aggregate_sums();
        result.total_enqueued_fanout_objects = sums.total_enqueued_fanout_objects;
        result.subscriber_queue_dropped_delta = sums.subscriber_queue_dropped_delta;
        result.subscriber_queue_dropped_non_delta = sums.subscriber_queue_dropped_non_delta;
        result.slow_subscribers = sums.slow_subscribers;
        result.slow_subscriber_disconnects = sums.slow_subscriber_disconnects;
        result.dropped_subscribers = sums.dropped_subscribers;
        Ok(result)
    }

    fn counters(&self) -> MutexGuard<'_, RelayStatsResponse> {
        // These counters are telemetry only. A partial update does not
        // affect admission, publication ownership, or delivery.
        self.stats.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn with_limits(limits: RelayLimits) -> Self {
        Self {
            inner: Mutex::new(Registry::default()),
            stats: Mutex::new(RelayStatsResponse::default()),
            limits,
            fetch_slots: Arc::new(tokio::sync::Semaphore::new(8)),
            created: Notify::new(),
        }
    }
}
impl Default for MoqtRelayState {
    fn default() -> Self {
        Self::with_limits(RelayLimits::default())
    }
}

#[derive(Debug)]
struct StateUnavailable(&'static str);

impl std::fmt::Display for StateUnavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "relay {} lock is poisoned", self.0)
    }
}

impl std::error::Error for StateUnavailable {}

#[derive(Debug)]
enum RegisterError {
    Rejected(u64),
    State(StateUnavailable),
}

impl From<StateUnavailable> for RegisterError {
    fn from(error: StateUnavailable) -> Self {
        Self::State(error)
    }
}

fn lock_state<'a, T>(
    state: &'a Mutex<T>,
    name: &'static str,
) -> Result<MutexGuard<'a, T>, StateUnavailable> {
    state.lock().map_err(|_| StateUnavailable(name))
}

struct Session {
    connection: Connection,
    state: Arc<MoqtRelayState>,
    namespace: wire::Namespace,
    role: SessionRole,
    id: uuid::Uuid,
    requests: Mutex<HashSet<u64>>,
    aliases: Mutex<HashMap<u64, publish::TrackAlias>>,
    next_alias: std::sync::atomic::AtomicU64,
    fetches: std::sync::atomic::AtomicUsize,
}
impl Session {
    fn new(
        connection: Connection,
        state: Arc<MoqtRelayState>,
        namespace: &Namespace,
        role: SessionRole,
    ) -> Self {
        Self {
            connection,
            state,
            namespace: p::business_namespace(namespace),
            role,
            id: uuid::Uuid::new_v4(),
            requests: Mutex::default(),
            aliases: Mutex::default(),
            next_alias: std::sync::atomic::AtomicU64::new(0),
            fetches: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    fn lock<'a, T>(
        &self,
        state: &'a Mutex<T>,
        name: &'static str,
    ) -> Result<MutexGuard<'a, T>, StateUnavailable> {
        lock_state(state, name).inspect_err(|error| {
            tracing::error!(%error, session_id = %self.id, "closing relay session");
            self.connection.close(
                VarInt::from_u32(session_error::INTERNAL_ERROR),
                b"relay state unavailable",
            );
        })
    }

    fn registry(&self) -> Result<MutexGuard<'_, Registry>, StateUnavailable> {
        self.lock(&self.state.inner, "track registry")
    }

    fn request_id(&self, id: u64) -> anyhow::Result<()> {
        let mut ids = self.lock(&self.requests, "request IDs")?;
        if id & 1 != 0 || !ids.insert(id) {
            self.connection.close(
                VarInt::from_u32(session_error::INVALID_REQUEST_ID),
                b"invalid request ID",
            );
            anyhow::bail!("invalid request ID")
        }
        if ids.len() > MAX_SESSION_REQUESTS {
            self.connection.close(
                VarInt::from_u32(session_error::PROTOCOL_VIOLATION),
                b"request ID budget exhausted",
            );
            anyhow::bail!("request ID budget exhausted")
        }
        Ok(())
    }

    fn authorize(&self, key: &Key, publish: bool) -> bool {
        key.namespace == self.namespace && (!publish || matches!(self.role, SessionRole::Publisher))
    }

    fn close_protocol(&self, reason: &'static str) {
        self.close_error(session_error::UNEXPECTED_MESSAGE, reason)
    }

    fn close_error(&self, code: u32, reason: &'static str) {
        self.connection
            .close(VarInt::from_u32(code), reason.as_bytes())
    }
}

/// Runs a MOQT session after establishing draft-23 SETUP.
pub async fn handle_moqt_connection(
    connection: Connection,
    state: Arc<MoqtRelayState>,
    namespace: Namespace,
    role: SessionRole,
) -> anyhow::Result<()> {
    {
        let mut stats = state.counters();
        match role {
            SessionRole::Publisher => stats.publisher_connections += 1,
            SessionRole::Subscriber => stats.subscriber_connections += 1,
        }
    }
    let (mut control_send, control_recv) = establish_control(&connection, IO_TIMEOUT).await?;
    let mut control_messages = ControlReader::spawn(control_recv);
    let session = Arc::new(Session::new(connection.clone(), state, &namespace, role));
    let mut requests = JoinSet::new();
    let mut objects = JoinSet::new();
    let result = async {
        loop {
            tokio::select! {
                _ = connection.closed() => break Ok(()),
                stopped = control_send.stopped() => {
                    break Err(anyhow::anyhow!("MOQT control send stopped: {stopped}"));
                }
                extra = control_messages.next() => {
                    match extra {
                        Ok(bytes) => {
                            if p::decode_control_type(&bytes)? == wire::PADDING_STREAM_TYPE {
                                continue;
                            }
                            session.close_protocol("unsupported control stream message");
                            break Err(anyhow::anyhow!("unexpected MOQT control message"));
                        }
                        Err(error) => break Err(error),
                    }
                }
                stream = connection.accept_bi() => {
                    // Read MoQT requests and send replies on the same stream.
                    let (send, recv) = stream?;
                    if requests.len() >= MAX_CONCURRENT_REQUESTS {
                        let mut send = send;
                        let _ = send.reset(VarInt::from_u32(stream_error::EXCESSIVE_LOAD));
                        recv.stop(VarInt::from_u32(stream_error::EXCESSIVE_LOAD));
                        continue;
                    }
                    let session = session.clone();
                    requests.spawn(async move {
                        if let Err(error) = handle_request(session.clone(), send, recv).await {
                            tracing::debug!(%error, "MOQT request ended");
                        }
                    });
                }
                stream = connection.accept_uni() => {
                    // Read media objects sent by a publisher on a subgroup stream.
                    let recv = stream?;
                    if objects.len() >= MAX_OBJECT_STREAMS {
                        recv.stop(VarInt::from_u32(stream_error::EXCESSIVE_LOAD));
                        continue;
                    }
                    let session = session.clone();
                    objects.spawn(async move {
                        if let Err(error) = publish::receive_objects(session.clone(), recv).await {
                            if !error.is::<wtransport::error::StreamReadError>()
                                && !error.is::<StateUnavailable>()
                            {
                                session.close_error(error.downcast_ref::<wire::Error>().map(|e| e.session_error_code(session_error::MALFORMED_OBJECT)).unwrap_or(session_error::MALFORMED_OBJECT), "invalid object stream");
                            }
                            tracing::debug!(%error, "MOQT object stream failed");
                        }
                    });
                }
                datagram = connection.receive_datagram() => {
                    let datagram = datagram?;
                    publish::receive_datagram(&session, datagram.as_ref())?;
                }
                Some(_) = requests.join_next(), if !requests.is_empty() => {},
                Some(_) = objects.join_next(), if !objects.is_empty() => {},
            }
        }
    }
    .await;
    requests.abort_all();
    objects.abort_all();
    while requests.join_next().await.is_some() {}
    while objects.join_next().await.is_some() {}
    // Cancellation guards in each request remove owned publications/subscriptions.
    connection.close(
        VarInt::from_u32(session_error::NO_ERROR),
        b"MOQT session ended",
    );
    result
}

async fn handle_request(
    session: Arc<Session>,
    mut send: SendStream,
    mut recv: RecvStream,
) -> anyhow::Result<()> {
    let first = tokio::time::timeout(IO_TIMEOUT, read_control(&mut recv)).await??;
    let kind = p::decode_control_type(&first)?;
    match kind {
        p::PUBLISH | p::SUBSCRIBE => {
            let (_, request) = p::decode_request(&first).inspect_err(|e| {
                session.close_error(
                    e.session_error_code(session_error::MALFORMED_MESSAGE),
                    "invalid request",
                )
            })?;
            session.request_id(request.request_id)?;
            let key = Key {
                namespace: request.namespace.clone(),
                track: request.track.clone(),
            };
            if !session.authorize(&key, kind == p::PUBLISH) {
                return reject(
                    &mut send,
                    request_error::UNAUTHORIZED,
                    "operation not authorized",
                )
                .await;
            }
            if validate_auth_parameters(&request.parameters).is_err() {
                return reject(
                    &mut send,
                    request_error::UNAUTHORIZED,
                    "in-band credentials not configured",
                )
                .await;
            }
            if has_range_filters(&request.parameters) {
                return reject(
                    &mut send,
                    request_error::INVALID_FILTER,
                    "MAX_FILTER_RANGES is zero",
                )
                .await;
            }
            if kind == p::PUBLISH {
                publish::publish(session, send, recv, request, key).await
            } else {
                subscribe::subscribe(session, send, recv, request, key).await
            }
        }
        p::FETCH => {
            let fetch = p::decode_fetch(&first).inspect_err(|e| {
                session.close_error(
                    e.session_error_code(session_error::MALFORMED_MESSAGE),
                    "invalid FETCH",
                )
            })?;
            session.request_id(fetch.request_id())?;
            if validate_auth_parameters(fetch.parameters()).is_err() {
                return reject(
                    &mut send,
                    request_error::UNAUTHORIZED,
                    "in-band credentials not configured",
                )
                .await;
            }
            if has_range_filters(fetch.parameters()) {
                return reject(
                    &mut send,
                    request_error::INVALID_FILTER,
                    "MAX_FILTER_RANGES is zero",
                )
                .await;
            }
            fetch::fetch_request(session, send, recv, fetch).await
        }
        _ => {
            session.close_protocol("unsupported request type");
            reject(
                &mut send,
                request_error::NOT_SUPPORTED,
                "unsupported request type",
            )
            .await
        }
    }
}

fn has_range_filters(parameters: &[p::Parameter]) -> bool {
    parameters.iter().any(|p| match &p.value {
        p::ParameterValue::Bytes(v) if parameter::is_range_filter(p.kind) => !v.is_empty(),
        p::ParameterValue::Parameters(v) if p.kind == parameter::FILL_PARAMETERS => {
            has_range_filters(v)
        }
        _ => false,
    })
}

// Session URL credentials are the authorization source. Operation tokens cannot
// expand those grants; unsupported in-band credentials are rejected, not ignored.
fn validate_auth_parameters(parameters: &[p::Parameter]) -> anyhow::Result<()> {
    if parameters
        .iter()
        .any(|p| p.kind == parameter::AUTHORIZATION_TOKEN)
    {
        anyhow::bail!("in-band authorization tokens are not configured; use authenticated session credentials")
    }
    Ok(())
}

#[cfg(test)]
mod tests;
