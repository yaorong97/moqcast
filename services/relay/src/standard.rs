//! An isolated draft-18 relay: tuple names, properties and payloads are opaque.
//! There is deliberately no opaque decode or legacy cache bridge.
mod storage;

#[cfg(feature = "bench")]
pub use storage::bench;

use crate::state::RelayLimits;
use moqcast_core::{protocol::RelayStatsResponse, Namespace, SessionRole};
use moqcast_transport::moqt::{self as wire, protocol as p};
use std::{
    collections::{hash_map::Entry, HashMap, HashSet},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};
use storage::{
    Event, Key, Publication, RegisterError, Registry, Stored, Subscription, TrackSnapshot,
};
use tokio::{
    sync::{mpsc, Notify},
    task::JoinSet,
};
use wtransport::{
    stream::{RecvStream, SendStream},
    Connection, VarInt,
};

const IO_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_SESSION_REQUESTS: usize = 4096;
const MAX_CONCURRENT_REQUESTS: usize = 128;
const MAX_OBJECT_STREAMS: usize = 128;
const SESSION_INTERNAL_ERROR: u32 = 1;

pub struct StandardRelayState {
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
impl StandardRelayState {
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

        // Top-level aggregates (`queued_fanout_objects`,
        // `subscriber_queue_dropped_*`, `slow_subscribers`,
        // `slow_subscriber_disconnects`, `dropped_subscribers`) are
        // documented as process-wide cumulative counters. The relay's
        // `StandardRelayState::stats` is never bumped for these — only
        // the per-track counters are. Project them here so `/stats` and
        // admin overview views agree with the per-track breakdown
        // instead of reporting zero totals. `dropped_subscribers`
        // specifically surfaces in the web demo's `断开的观看者` column
        // and is the relay's contract for "this subscriber was
        // forcibly removed by the relay" (currently the union of the
        // byte-budget overflow and delivery-channel-closed paths in
        // `Registry::ingest`).
        let sums = registry.aggregate_sums();
        result.queued_fanout_objects = sums.queued_fanout_objects;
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
impl Default for StandardRelayState {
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

fn lock_state<'a, T>(
    state: &'a Mutex<T>,
    name: &'static str,
) -> Result<MutexGuard<'a, T>, StateUnavailable> {
    state.lock().map_err(|_| StateUnavailable(name))
}

async fn establish_control(
    connection: &Connection,
    timeout: Duration,
) -> anyhow::Result<(SendStream, RecvStream)> {
    let setup = tokio::time::timeout(timeout, async {
        let mut control_send = connection.open_uni().await?.await?;
        control_send
            .write_all(&p::encode_setup("moqcast-relay/standard-draft-18")?)
            .await?;
        let mut control_recv = connection.accept_uni().await?;
        let setup = read_control(&mut control_recv).await?;
        p::decode_setup(&setup)?;
        Ok::<_, anyhow::Error>((control_send, control_recv))
    })
    .await;
    match setup {
        Ok(Ok(streams)) => Ok(streams),
        Ok(Err(error)) => {
            connection.close(VarInt::from_u32(3), b"MOQT setup failed");
            Err(error)
        }
        Err(error) => {
            connection.close(VarInt::from_u32(3), b"MOQT setup timed out");
            Err(error.into())
        }
    }
}

struct Session {
    connection: Connection,
    state: Arc<StandardRelayState>,
    namespace: wire::Namespace,
    role: SessionRole,
    id: uuid::Uuid,
    requests: Mutex<HashSet<u64>>,
    aliases: Mutex<HashMap<u64, (Arc<Key>, uuid::Uuid)>>,
    retired_aliases: Mutex<HashSet<u64>>,
    subscriptions: Mutex<HashMap<u64, Joining>>,
    next_alias: std::sync::atomic::AtomicU64,
    fetches: std::sync::atomic::AtomicUsize,
}
#[derive(Clone)]
struct Joining {
    key: Key,
    generation: uuid::Uuid,
    location: Option<wire::Location>,
    forward: bool,
}
impl Session {
    fn lock<'a, T>(
        &self,
        state: &'a Mutex<T>,
        name: &'static str,
    ) -> Result<MutexGuard<'a, T>, StateUnavailable> {
        lock_state(state, name).inspect_err(|error| {
            tracing::error!(%error, session_id = %self.id, "closing relay session");
            self.connection.close(
                VarInt::from_u32(SESSION_INTERNAL_ERROR),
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
            self.connection
                .close(VarInt::from_u32(4), b"invalid request ID");
            anyhow::bail!("invalid request ID")
        }
        if ids.len() > MAX_SESSION_REQUESTS {
            self.connection
                .close(VarInt::from_u32(3), b"request ID budget exhausted");
            anyhow::bail!("request ID budget exhausted")
        }
        Ok(())
    }
    fn authorize(&self, key: &Key, publish: bool) -> bool {
        key.namespace == self.namespace && (!publish || matches!(self.role, SessionRole::Publisher))
    }
    fn close_protocol(&self, reason: &'static str) {
        self.connection
            .close(VarInt::from_u32(3), reason.as_bytes())
    }
}

/// SETUP is established here using standard vi64, never the legacy QUIC-varint codec.
pub async fn handle_standard_connection(
    connection: Connection,
    state: Arc<StandardRelayState>,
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
    let session = Arc::new(Session {
        connection: connection.clone(),
        state,
        namespace: p::business_namespace(&namespace),
        role,
        id: uuid::Uuid::new_v4(),
        requests: Mutex::new(HashSet::new()),
        aliases: Mutex::new(HashMap::new()),
        retired_aliases: Mutex::new(HashSet::new()),
        subscriptions: Mutex::new(HashMap::new()),
        next_alias: std::sync::atomic::AtomicU64::new(0),
        fetches: std::sync::atomic::AtomicUsize::new(0),
    });
    let mut requests = JoinSet::new();
    let mut objects = JoinSet::new();
    let result = async {
        loop {
            tokio::select! {
                _ = connection.closed() => break Ok(()),
                stopped = control_send.stopped() => {
                    break Err(anyhow::anyhow!("standard control send stopped: {stopped}"));
                }
                extra = control_messages.next() => {
                    match extra {
                        Ok(bytes) => {
                            if p::decode_control_type(&bytes)? == 0x132b3e28 {
                                continue;
                            }
                            session.close_protocol("unsupported control stream message");
                            break Err(anyhow::anyhow!("unexpected standard control message"));
                        }
                        Err(error) => break Err(error),
                    }
                }
                stream = connection.accept_bi() => {
                    let (send, recv) = stream?;
                    if requests.len() >= MAX_CONCURRENT_REQUESTS {
                        let mut send = send;
                        let _ = send.reset(VarInt::from_u32(9));
                        recv.stop(VarInt::from_u32(9));
                        continue;
                    }
                    let session = session.clone();
                    requests.spawn(async move {
                        if let Err(error) = handle_request(session.clone(), send, recv).await {
                            tracing::debug!(%error, "standard request ended");
                        }
                    });
                }
                stream = connection.accept_uni() => {
                    let recv = stream?;
                    if objects.len() >= MAX_OBJECT_STREAMS {
                        recv.stop(VarInt::from_u32(9));
                        continue;
                    }
                    let session = session.clone();
                    objects.spawn(async move {
                        if let Err(error) = receive_objects(session.clone(), recv).await {
                            if !error.is::<wtransport::error::StreamReadError>()
                                && !error.is::<StateUnavailable>()
                            {
                                session.close_protocol("invalid object stream");
                            }
                            tracing::debug!(%error, "standard object stream failed");
                        }
                    });
                }
                datagram = connection.receive_datagram() => {
                    let datagram = datagram?;
                    let decoded =
                        wire::Datagram::decode(datagram.as_ref(), wire::Limits::default())?;
                    ingest_datagram(&session, decoded)?;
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
    connection.close(VarInt::from_u32(0), b"standard session ended");
    result
}

// Each framing reader owns its stream in one persistent task. Cancelling a
// select branch never discards a partially-read type, length or message body.
struct ControlReader {
    messages: mpsc::Receiver<anyhow::Result<Vec<u8>>>,
    task: tokio::task::AbortHandle,
}
impl ControlReader {
    fn spawn(mut stream: RecvStream) -> Self {
        let (tx, messages) = mpsc::channel(8);
        let task = tokio::spawn(async move {
            loop {
                let result = read_control(&mut stream).await;
                let failed = result.is_err();
                if tx.send(result).await.is_err() || failed {
                    break;
                }
            }
        });
        Self {
            messages,
            task: task.abort_handle(),
        }
    }
    async fn next(&mut self) -> anyhow::Result<Vec<u8>> {
        self.messages
            .recv()
            .await
            .unwrap_or_else(|| Err(anyhow::anyhow!("control reader ended")))
    }
}
impl Drop for ControlReader {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn read_int(stream: &mut RecvStream) -> anyhow::Result<(u64, Vec<u8>)> {
    let mut first = [0];
    stream.read_exact(&mut first).await?;
    let len = first[0].leading_ones() as usize + 1;
    let mut bytes = vec![first[0]];
    if len > 1 {
        let mut rest = vec![0; len - 1];
        stream.read_exact(&mut rest).await?;
        bytes.extend(rest)
    }
    Ok((wire::decode_varint(&bytes)?.0, bytes))
}
async fn read_control(stream: &mut RecvStream) -> anyhow::Result<Vec<u8>> {
    let (_, mut out) = read_int(stream).await?;
    let mut length = [0; 2];
    stream.read_exact(&mut length).await?;
    let n = u16::from_be_bytes(length) as usize;
    out.extend(length);
    let mut body = vec![0; n];
    stream.read_exact(&mut body).await?;
    out.extend(body);
    Ok(out)
}
async fn reject(send: &mut SendStream, code: u64, reason: &str) -> anyhow::Result<()> {
    send.write_all(&p::encode_request_error(&p::RequestError {
        code,
        retry_interval: 0,
        reason: reason.into(),
    })?)
    .await?;
    tokio::time::timeout(IO_TIMEOUT, send.finish()).await??;
    Ok(())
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
            let (_, request) = p::decode_request(&first)
                .inspect_err(|_| session.close_protocol("invalid request"))?;
            session.request_id(request.request_id)?;
            let key = Key {
                namespace: request.namespace.clone(),
                track: request.track.clone(),
            };
            if !session.authorize(&key, kind == p::PUBLISH) {
                return reject(&mut send, 1, "operation not authorized").await;
            }
            if validate_auth_parameters(&request.parameters).is_err() {
                return reject(&mut send, 1, "in-band credentials not configured").await;
            }
            if kind == p::PUBLISH {
                publish(session, send, recv, request, key).await
            } else {
                subscribe(session, send, recv, request, key).await
            }
        }
        p::FETCH => {
            let fetch =
                p::decode_fetch(&first).inspect_err(|_| session.close_protocol("invalid FETCH"))?;
            session.request_id(fetch.request_id())?;
            if validate_auth_parameters(fetch.parameters()).is_err() {
                return reject(&mut send, 1, "in-band credentials not configured").await;
            }
            fetch_request(session, send, recv, fetch).await
        }
        _ => {
            session.close_protocol("unsupported request type");
            reject(&mut send, 3, "unsupported request type").await
        }
    }
}
// Session URL credentials are the authorization source. Operation tokens cannot
// expand those grants; unsupported in-band credentials are rejected, not ignored.
fn validate_auth_parameters(parameters: &[p::Parameter]) -> anyhow::Result<()> {
    if parameters.iter().any(|p| p.kind == 3) {
        anyhow::bail!("in-band authorization tokens are not configured; use authenticated session credentials")
    }
    Ok(())
}

async fn publish(
    session: Arc<Session>,
    mut send: SendStream,
    recv: RecvStream,
    request: p::Request,
    key: Key,
) -> anyhow::Result<()> {
    if storage::validate_properties(&request.track_properties).is_err() {
        return reject(&mut send, 0x14, "track extension not supported or invalid").await;
    }
    let generation = uuid::Uuid::new_v4();
    let alias = request
        .track_alias
        .ok_or_else(|| anyhow::anyhow!("missing publish alias"))?;
    {
        let mut aliases = session.lock(&session.aliases, "track aliases")?;
        if aliases.contains_key(&alias)
            || session
                .lock(&session.retired_aliases, "retired aliases")?
                .contains(&alias)
        {
            session
                .connection
                .close(VarInt::from_u32(5), b"duplicate track alias");
            anyhow::bail!("duplicate track alias")
        }
        // Wrap the per-publish `Key` in an `Arc` exactly once and share
        // it with every downstream consumer (`receive_objects`,
        // `ingest_datagram`, the per-object `Stored.key`). Hot datagram
        // traffic used to allocate a fresh `Key` copy per packet here —
        // rewriting the entry as `Arc<Key>` bounds the namespace+track
        // memory to a single allocation per (session, alias) lifetime.
        let key_arc = Arc::new(key.clone());
        aliases.insert(alias, (key_arc, generation));
    }
    let publication =
        match Publication::register(session.clone(), key.clone(), alias, generation, &request) {
            Ok(p) => p,
            Err(error) => {
                session
                    .lock(&session.aliases, "track aliases")?
                    .remove(&alias);
                return match error {
                    RegisterError::Rejected(code) => {
                        reject(&mut send, code, "publication rejected").await
                    }
                    RegisterError::State(error) => Err(error.into()),
                };
            }
        };
    // Wake any subscribers blocked in the rendezvous loop waiting
    // for this track entry to exist. The per-track `Notify` cannot
    // do this job because it lives on the `Track` entry which
    // didn't exist until `Publication::register` just created it;
    // subscribers that arrived before the publisher registered
    // would otherwise be turned away with `0x10`. Firing the
    // global notify here is the rendezvous counterpart of the
    // per-track wake at `REQUEST_OK` below; the per-track wake
    // covers the "drain after publish" case (track already
    // existed), this one covers the "subscriber arrived first"
    // case.
    session.state.created.notify_waiters();
    let forward = request
        .parameters
        .iter()
        .find_map(|p| {
            if p.kind == 16 {
                if let p::ParameterValue::Uint8(v) = p.value {
                    Some(v)
                } else {
                    None
                }
            } else {
                None
            }
        })
        .unwrap_or(1);
    let ack = if forward == 0 {
        vec![p::Parameter {
            kind: 16,
            value: p::ParameterValue::Uint8(1),
        }]
    } else {
        Vec::new()
    };
    send.write_all(&p::encode_request_ok(&ack, &[])?).await?;
    // Wake only the waiters for *this* track. Under the registry
    // lock so the waker (here) and the future-side waiter
    // (`subscribe`'s `track.notify.notified()`) coordinate on the
    // same `Arc<Notify>` — without the lock the `notified()`
    // handle could be picked up before the `notify_waiters()` is
    // issued and the wakeup would be lost.
    {
        let registry = session.registry()?;
        if let Some(track) = registry.tracks.get(&key) {
            track.notify.notify_waiters();
        }
    }
    let mut messages = ControlReader::spawn(recv);
    tokio::select! {
        _ = send.stopped() => {}
        next = messages.next() => {
            if let Ok(bytes) = next {
                if p::decode_control_type(&bytes)? != p::PUBLISH_DONE {
                    session.close_protocol("unexpected publication message");
                    anyhow::bail!("unexpected publication message");
                }
                let done = p::decode_publish_done(&bytes)?;
                publication.finish(done.stream_count)?;
                let deadline = tokio::time::Instant::now() + IO_TIMEOUT;
                while !publication.complete()? {
                    let notify = {
                        let registry = session.registry()?;
                        registry.tracks.get(&key).map(|t| Arc::clone(&t.notify))
                    };
                    let Some(notify) = notify else { break };
                    let notified = notify.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    tokio::select! {
                        _ = notified => {},
                        _ = tokio::time::sleep_until(deadline) => break,
                        _ = session.connection.closed() => break,
                    }
                }
            }
        }
        _ = session.connection.closed() => {}
    }
    drop(publication);
    Ok(())
}

#[derive(Clone, Default)]
struct Filter {
    start: wire::Location,
    end_group: Option<u64>,
    forward: bool,
    priority: u8,
}
impl Filter {
    fn parse(params: &[p::Parameter], largest: Option<wire::Location>) -> anyhow::Result<Self> {
        let mut filter = Self {
            forward: true,
            priority: 128,
            ..Self::default()
        };
        for p in params {
            match (p.kind, &p.value) {
                (16, p::ParameterValue::Uint8(v)) => filter.forward = *v == 1,
                (32, p::ParameterValue::Uint8(v)) => filter.priority = *v,
                (33, p::ParameterValue::Bytes(bytes)) => {
                    let mut cursor = bytes.as_slice();
                    let mut int = || -> anyhow::Result<u64> {
                        let (v, n) = wire::decode_varint(cursor)?;
                        cursor = &cursor[n..];
                        Ok(v)
                    };
                    let kind = int()?;
                    match kind {
                        1 => {
                            filter.start = largest
                                .map(|l| wire::Location {
                                    group_id: l.group_id.saturating_add(1),
                                    object_id: 0,
                                })
                                .unwrap_or_default()
                        }
                        2 => {
                            filter.start = largest
                                .map(|l| wire::Location {
                                    group_id: l.group_id,
                                    object_id: l.object_id.saturating_add(1),
                                })
                                .unwrap_or_default()
                        }
                        3 | 4 => {
                            filter.start = wire::Location {
                                group_id: int()?,
                                object_id: int()?,
                            };
                            if kind == 4 {
                                filter.end_group = Some(
                                    filter
                                        .start
                                        .group_id
                                        .checked_add(int()?)
                                        .ok_or_else(|| anyhow::anyhow!("filter overflow"))?,
                                )
                            }
                        }
                        _ => anyhow::bail!("invalid subscription filter"),
                    };
                    if !cursor.is_empty() {
                        anyhow::bail!("trailing filter bytes")
                    }
                }
                _ => {}
            }
        }
        Ok(filter)
    }
    fn accepts(&self, obj: &wire::Object) -> bool {
        self.forward
            && obj.location() >= self.start
            && self.end_group.is_none_or(|end| obj.group_id <= end)
    }
}

/// Outcome of one iteration of the subscribe rendezvous loop.
/// Distinguishes "the publisher is on its way" (`Woke`) from
/// "we gave up waiting" (`TimedOut`, only arm that should call
/// `reject(2, ...)`) from "the peer went away" (`PeerClosed`,
/// which must return `Ok(())` so a normal client disconnect
/// during rendezvous doesn't produce a misleading timeout
/// reject-write on a half-closed stream).
enum RendezvousOutcome {
    Woke,
    TimedOut,
    PeerClosed,
}

async fn subscribe(
    session: Arc<Session>,
    mut send: SendStream,
    recv: RecvStream,
    request: p::Request,
    key: Key,
) -> anyhow::Result<()> {
    let rendezvous = request
        .parameters
        .iter()
        .find_map(|p| {
            if p.kind == 4 {
                if let p::ParameterValue::VarInt(v) = p.value {
                    Some(v.min(15000))
                } else {
                    None
                }
            } else {
                None
            }
        })
        .unwrap_or(0);
    let deadline = tokio::time::Instant::now() + Duration::from_millis(rendezvous);
    let (subscription, mut events, snapshot, track_counters) = loop {
        // Per-track rendezvous. Look up the `Arc<Notify>` for this
        // key under the registry lock, drop the lock, and await the
        // wake on the cloned handle. The publisher's `REQUEST_OK`
        // and the `finish_stream` / `IncomingStream::drop` paths all
        // notify *this* track's `Notify` so we don't get spurious
        // wakeups for unrelated tracks that the prior global
        // `Notify` design produced.
        //
        // The per-track `Notify` only exists once the track entry
        // does — it lives on the `Track` struct. When a subscriber
        // arrives before the publisher registers, the per-track
        // lookup returns `None` and we additionally arm the global
        // `state.created` notify (woken by the publisher right after
        // it inserts the entry) so the rendezvous still progresses.
        let notify = {
            let registry = session.registry()?;
            registry.tracks.get(&key).map(|t| Arc::clone(&t.notify))
        };
        // Arm *both* the global and per-track notify futures before
        // `Subscription::register`. The arm must happen before the
        // call: a `notify_waiters()` that lands between the registry
        // read and the `enable()` would otherwise be lost. The
        // `tokio::pin!` reborrows a fresh `Notified` future on every
        // iteration so any prior `notify_waiters()` is honored.
        let created_notified = session.state.created.notified();
        tokio::pin!(created_notified);
        created_notified.as_mut().enable();
        match Subscription::register(session.clone(), key.clone(), request.request_id) {
            Ok(result) => break result,
            Err(RegisterError::Rejected(0x10)) if rendezvous > 0 => {
                // The track entry is not yet present (or has no
                // owner). Wait for either a "track was created"
                // wake (publisher just registered), a per-track
                // wake (publisher flipped `REQUEST_OK` or the
                // entry was refreshed), the rendezvous deadline,
                // or the connection closing. The loop retries
                // `Subscription::register` on every iteration so
                // any number of publishers can register in
                // sequence and we only stop when one of them
                // sticks.
                //
                // `PeerClosed` covers the two arms that mean
                // "the subscriber went away" — `send.stopped()`
                // (the bi-stream's send half is finished or
                // reset) and `session.connection.closed()` (the
                // whole QUIC connection is gone). Pre-refactor
                // these were `return Ok(())`; collapsing them
                // into the timeout arm produced a spurious
                // "publisher rendezvous timed out" reject-write
                // attempt on a half-closed stream and a
                // `tracing::debug!(%error,"standard request ended")`
                // log noise on every normal client disconnect.
                let rendezvous_outcome = match notify.as_ref() {
                    Some(track_notify) => {
                        let track_notified = track_notify.notified();
                        tokio::pin!(track_notified);
                        track_notified.as_mut().enable();
                        tokio::select! {
                            _ = &mut created_notified => RendezvousOutcome::Woke,
                            _ = &mut track_notified => RendezvousOutcome::Woke,
                            _ = tokio::time::sleep_until(deadline) => RendezvousOutcome::TimedOut,
                            _ = send.stopped() => RendezvousOutcome::PeerClosed,
                            _ = session.connection.closed() => RendezvousOutcome::PeerClosed,
                        }
                    }
                    None => tokio::select! {
                        _ = &mut created_notified => RendezvousOutcome::Woke,
                        _ = tokio::time::sleep_until(deadline) => RendezvousOutcome::TimedOut,
                        _ = send.stopped() => RendezvousOutcome::PeerClosed,
                        _ = session.connection.closed() => RendezvousOutcome::PeerClosed,
                    },
                };
                match rendezvous_outcome {
                    RendezvousOutcome::Woke => {} // loop and retry `Subscription::register`
                    RendezvousOutcome::TimedOut => {
                        return reject(&mut send, 2, "publisher rendezvous timed out").await;
                    }
                    RendezvousOutcome::PeerClosed => return Ok(()),
                }
            }
            Err(RegisterError::Rejected(0x10)) => {
                return reject(&mut send, 0x10, "track is not registered").await
            }
            Err(RegisterError::Rejected(code)) => {
                return reject(&mut send, code, "subscription rejected").await
            }
            Err(RegisterError::State(error)) => return Err(error.into()),
        }
    };
    let mut filter = Filter::parse(&request.parameters, snapshot.largest)
        .inspect_err(|_| session.close_protocol("invalid filter"))?;
    let alias = session
        .next_alias
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    session
        .lock(&session.subscriptions, "joining subscriptions")?
        .insert(
            request.request_id,
            Joining {
                key: key.clone(),
                generation: snapshot.generation,
                location: snapshot.largest,
                forward: filter.forward,
            },
        );
    let params = snapshot
        .largest
        .map(|l| {
            vec![p::Parameter {
                kind: 9,
                value: p::ParameterValue::Location(l),
            }]
        })
        .unwrap_or_default();
    send.write_all(&p::encode_subscribe_ok(
        alias,
        &params,
        &snapshot.properties,
    )?)
    .await?;
    let mut output = LiveOutput::new(
        session.connection.clone(),
        alias,
        filter.priority,
        session.state.clone(),
        track_counters,
    );
    let mut messages = ControlReader::spawn(recv);
    let mut maintenance = tokio::time::interval(Duration::from_millis(25));
    loop {
        tokio::select! {
            _ = maintenance.tick() => output.reap_finished().await?,
            _ = send.stopped() => break,
            _ = session.connection.closed() => break,
            next = messages.next() => {
                let bytes = match next {
                    Ok(b) => b,
                    Err(_) => break,
                };
                if p::decode_control_type(&bytes)? != p::REQUEST_UPDATE {
                    session.close_protocol("unexpected subscription message");
                    anyhow::bail!("unexpected subscription message");
                }
                let (id, params) = p::decode_request_update(&bytes)?;
                session.request_id(id)?;
                if validate_auth_parameters(&params).is_err() {
                    reject(&mut send, 1, "authorization update not supported").await?;
                    break;
                }
                let largest = session
                    .registry()?
                    .snapshot(&key)
                    .and_then(|s| s.largest);
                let updated = Filter::parse(&params, largest)?;
                let was_forward = filter.forward;
                for p in &params {
                    match p.kind {
                        16 => filter.forward = updated.forward,
                        32 => filter.priority = updated.priority,
                        33 => {
                            filter.start = updated.start;
                            filter.end_group = updated.end_group;
                        }
                        _ => {}
                    }
                }
                output.priority = filter.priority;
                let joining = if !was_forward && filter.forward {
                    largest
                } else {
                    None
                };
                if let Some(j) = session
                    .lock(&session.subscriptions, "joining subscriptions")?
                    .get_mut(&request.request_id)
                {
                    j.forward = filter.forward;
                    if !was_forward && filter.forward {
                        j.location = largest;
                    }
                }
                let ack = joining
                    .map(|l| {
                        vec![p::Parameter {
                            kind: 9,
                            value: p::ParameterValue::Location(l),
                        }]
                    })
                    .unwrap_or_default();
                send.write_all(&p::encode_request_ok(&ack, &[])?).await?;
            }
            event = events.recv() => match event {
                Some(Event::Object(stored)) => {
                    if filter.accepts(&stored.object)
                        && !storage::expired(&stored, &snapshot.properties)
                    {
                        output.send_fresh(&stored, &snapshot.properties).await?;
                    }
                }
                Some(Event::Fin { group, subgroup }) => output.finish(group, subgroup).await?,
                Some(Event::Reset { group, subgroup }) => output.reset(group, subgroup),
                Some(Event::Done) => {
                    output.finish_all().await?;
                    send.write_all(&p::encode_publish_done(&p::PublishDone {
                        status_code: 2,
                        stream_count: output.stream_count,
                        reason: "upstream publication ended".into(),
                    })?)
                    .await?;
                    tokio::time::timeout(IO_TIMEOUT, send.finish()).await??;
                    break;
                }
                None => {
                    let _ = send.reset(VarInt::from_u32(9));
                    break;
                }
            }
        }
    }
    drop(output);
    drop(subscription);
    Ok(())
}

struct LiveOutput {
    connection: Connection,
    alias: u64,
    priority: u8,
    state: Arc<StandardRelayState>,
    streams: HashMap<(u64, u64), (SendStream, wire::SubgroupWriter)>,
    pending_fin: HashMap<(u64, u64), OutgoingFin>,
    deadlines: HashMap<(u64, u64), tokio::time::Instant>,
    stream_count: u64,
    /// Shared per-track `TrackCounters` stashed here at
    /// `LiveOutput::new` time. Lets `send` bump
    /// `fanout_objects` / `fanout_bytes` /
    /// `fanout_datagram_*` / `fanout_stream_objects` /
    /// `fanout_datagram_send_failures` with a single
    /// `Relaxed` fetch_add — no registry lock. The same
    /// `Arc` lives on `Track::counters`, so a slow-drop
    /// branch in `Registry::ingest` and a fanout
    /// success/failure branch in `LiveOutput::send`
    /// coordinate through plain atomic increments on a
    /// shared allocation, not a Mutex.
    track_counters: Arc<storage::TrackCounters>,
}
impl LiveOutput {
    fn new(
        connection: Connection,
        alias: u64,
        priority: u8,
        state: Arc<StandardRelayState>,
        track_counters: Arc<storage::TrackCounters>,
    ) -> Self {
        Self {
            connection,
            alias,
            priority,
            state,
            streams: HashMap::new(),
            stream_count: 0,
            pending_fin: HashMap::new(),
            deadlines: HashMap::new(),
            track_counters,
        }
    }
    async fn send_fresh(
        &mut self,
        stored: &Stored,
        properties: &[wire::Property],
    ) -> anyhow::Result<()> {
        let ttl = storage::property_value(&stored.object.properties, 4)
            .or_else(|| storage::property_value(properties, 4));
        let remaining =
            ttl.map(|ms| Duration::from_millis(ms).saturating_sub(stored.received.elapsed()));
        let subgroup = stored.object.subgroup_id;
        if let (Some(remaining), Some(subgroup)) = (remaining, subgroup) {
            // Allow one ACK flight, capped independently of congestion. An
            // inflated RTT must not keep expired video queued for seconds.
            let ack_grace = self
                .connection
                .quic_connection()
                .rtt()
                .min(Duration::from_millis(500));
            self.deadlines
                .entry((stored.object.group_id, subgroup))
                .or_insert(tokio::time::Instant::now() + remaining + ack_grace);
        }
        match tokio::time::timeout(remaining.unwrap_or(IO_TIMEOUT), self.send(stored)).await {
            Ok(result) => result,
            Err(_) if ttl.is_some() => {
                if let Some(subgroup) = subgroup {
                    self.reset(stored.object.group_id, subgroup);
                }
                Ok(())
            }
            Err(error) => Err(error.into()),
        }
    }
    async fn send(&mut self, stored: &Stored) -> anyhow::Result<()> {
        self.reap_finished().await?;
        let payload_bytes = stored.object.payload.len() as u64;
        if let Some(datagram) = &stored.datagram {
            let mut d = datagram.clone();
            d.priority = Some(stored.object.priority);
            d.track_alias = self.alias;
            // Attribute the send failure to the source track before
            // short-circuiting, so the per-track counter reflects the
            // attempt even when the wire call fails. Lock-free
            // fetch_add on the shared `Arc<TrackCounters>` —
            // previously this took `state.inner.lock()` per
            // subscriber per object.
            if self
                .connection
                .send_datagram(d.encode(wire::Limits::default())?)
                .is_err()
            {
                self.track_counters
                    .fanout_datagram_send_failures
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                self.state.counters().fanout_datagram_send_failures += 1;
                anyhow::bail!("datagram send failed");
            }
            {
                let mut stats = self.state.counters();
                stats.fanout_objects += 1;
                stats.fanout_bytes += payload_bytes;
                stats.fanout_datagram_objects += 1;
            }
            self.track_counters
                .fanout_objects
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.track_counters
                .fanout_bytes
                .fetch_add(payload_bytes, std::sync::atomic::Ordering::Relaxed);
            self.track_counters
                .fanout_datagram_objects
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return Ok(());
        }
        let subgroup = stored
            .object
            .subgroup_id
            .ok_or_else(|| anyhow::anyhow!("missing subgroup"))?;
        let key = (stored.object.group_id, subgroup);
        let at_capacity = self.streams.len() + self.pending_fin.len() >= MAX_OBJECT_STREAMS;
        let (send, writer) = match self.streams.entry(key) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                anyhow::ensure!(!at_capacity, "too many outgoing subgroups");
                let mut header = stored
                    .header
                    .clone()
                    .ok_or_else(|| anyhow::anyhow!("missing subgroup header"))?;
                header.priority = Some(stored.object.priority);
                header.track_alias = self.alias;
                header.subgroup_id = wire::SubgroupIdMode::Explicit(subgroup);
                header.first_object = stored.first;
                let writer = wire::SubgroupWriter::new(header, wire::Limits::default())?;
                let send = self.connection.open_uni().await?.await?;
                send.set_priority(
                    255 - i32::from(self.priority) - i32::from(stored.object.priority),
                );
                self.stream_count += 1;
                let stream = entry.insert((send, writer));
                stream.0.write_all(stream.1.header_bytes()).await?;
                stream
            }
        };
        let mut bytes = Vec::new();
        writer.write_object(&stored.object, &mut bytes)?;
        send.write_all(&bytes).await?;
        let mut stats = self.state.counters();
        stats.fanout_objects += 1;
        stats.fanout_bytes += payload_bytes;
        stats.fanout_stream_objects += 1;
        drop(stats);
        // Lock-free fanout counter bumps via the shared
        // `Arc<TrackCounters>`. No more `state.inner.lock()`
        // per subscriber per object on the hot path.
        self.track_counters
            .fanout_objects
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.track_counters
            .fanout_bytes
            .fetch_add(payload_bytes, std::sync::atomic::Ordering::Relaxed);
        self.track_counters
            .fanout_stream_objects
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }
    fn reset(&mut self, group: u64, subgroup: u64) {
        if let Some((mut send, _)) = self.streams.remove(&(group, subgroup)) {
            let _ = send.reset(VarInt::from_u32(1));
        }
        self.pending_fin.remove(&(group, subgroup));
        self.deadlines.remove(&(group, subgroup));
    }
    async fn reap_finished(&mut self) -> anyhow::Result<()> {
        let ready: Vec<_> = self
            .pending_fin
            .iter()
            .filter(|(_, pending)| pending.handle.is_finished())
            .map(|(key, _)| *key)
            .collect();
        for key in ready {
            if let Some(mut pending) = self.pending_fin.remove(&key) {
                (&mut pending.handle).await??;
            }
        }
        Ok(())
    }
    async fn finish(&mut self, group: u64, subgroup: u64) -> anyhow::Result<()> {
        self.reap_finished().await?;
        if let Some((mut send, _)) = self.streams.remove(&(group, subgroup)) {
            // Quinn's FIN enqueue is synchronous. Waiting for all bytes to be
            // ACKed here serializes unrelated subgroups at one object per RTT.
            send.quic_stream_mut().finish()?;
            let stopped = send.quic_stream().stopped();
            let live_deadline = self.deadlines.remove(&(group, subgroup));
            let deadline =
                live_deadline.unwrap_or_else(|| tokio::time::Instant::now() + IO_TIMEOUT);
            let handle = tokio::spawn(async move {
                let stopped = match tokio::time::timeout_at(deadline, stopped).await {
                    Ok(result) => result?,
                    Err(_) if live_deadline.is_some() => return Ok(()),
                    Err(error) => return Err(error.into()),
                };
                anyhow::ensure!(stopped.is_none(), "subscriber stopped subgroup");
                Ok(())
            });
            self.pending_fin
                .insert((group, subgroup), OutgoingFin { send, handle });
        }
        Ok(())
    }
    async fn finish_all(&mut self) -> anyhow::Result<()> {
        let keys = self.streams.keys().copied().collect::<Vec<_>>();
        for (g, s) in keys {
            self.finish(g, s).await?;
        }
        // Keep handles in place so cancelling shutdown cannot detach work.
        for pending in self.pending_fin.values_mut() {
            (&mut pending.handle).await??;
        }
        self.pending_fin.clear();
        Ok(())
    }
}
struct OutgoingFin {
    send: SendStream,
    handle: tokio::task::JoinHandle<anyhow::Result<()>>,
}
impl Drop for OutgoingFin {
    fn drop(&mut self) {
        let _ = self.send.reset(VarInt::from_u32(1));
        self.handle.abort();
    }
}
impl Drop for LiveOutput {
    fn drop(&mut self) {
        for (send, _) in self.streams.values_mut() {
            let _ = send.reset(VarInt::from_u32(1));
        }
    }
}

async fn receive_objects(session: Arc<Session>, mut recv: RecvStream) -> anyhow::Result<()> {
    let mut reader = wire::SubgroupReader::new(wire::Limits::default());
    let mut buffer = vec![0; 16384];
    let mut publication = None;
    let mut first = true;
    // Total budget for the SubgroupHeader to be fully
    // parsed. tokio::time::timeout_at uses a wall-clock
    // deadline; bytes arriving reset the timer, but the
    // header_deadline itself does not advance, so a
    // publisher that trickles 1 B / 14s never completes
    // the header and trips the deadline after ~15s of
    // cumulative parked-and-resumed time.
    let header_deadline = tokio::time::Instant::now() + IO_TIMEOUT;
    let mut stream_guard: Option<IncomingStream> = None;
    loop {
        // Header not yet fully parsed: enforce a TOTAL
        // deadline across the cumulative active time the
        // receiver has spent reading header bytes.
        // `timeout_at` measures from a fixed wall-clock
        // instant, so a publisher that stalls for
        // IO_TIMEOUT between bytes trips the deadline
        // even if individual reads each completed in
        // microseconds. After the header is parsed, idle
        // gaps are legal MOQT and the connection-level
        // liveness backstop applies.
        let read = if publication.is_none() {
            match tokio::time::timeout_at(header_deadline, recv.read(&mut buffer)).await {
                Ok(read) => read,
                Err(_elapsed) => {
                    // Publisher opened a unidirectional
                    // object stream and never sent a
                    // complete SubgroupHeader. Treat as a
                    // protocol violation — the spawn
                    // supervisor will call close_protocol.
                    recv.stop(VarInt::from_u32(1));
                    return Err(anyhow::anyhow!(
                        "object stream header did not complete within {IO_TIMEOUT:?}"
                    ));
                }
            }
        } else {
            recv.read(&mut buffer).await
        };
        let Some(n) = read? else { break };
        let objects = reader.push(&buffer[..n])?;
        let Some(header) = reader.header() else {
            continue;
        };
        let alias = header.track_alias;
        let (k, generation) = match &mut publication {
            Some(publication) => publication,
            slot => {
                if session
                    .lock(&session.retired_aliases, "retired aliases")?
                    .contains(&alias)
                {
                    recv.stop(VarInt::from_u32(1));
                    return Ok(());
                }
                let publication = session
                    .lock(&session.aliases, "track aliases")?
                    .get(&alias)
                    .cloned()
                    .ok_or_else(|| anyhow::anyhow!("unknown incoming track alias"))?;
                slot.insert(publication)
            }
        };
        for mut object in objects {
            // A stream can outlive its PUBLISH request. If the same session
            // replaces the publication, discard bytes from the old generation
            // without letting its cleanup path affect the replacement.
            let k_ref: &Key = k.as_ref();
            if !publication_is_current(&session, alias, k_ref, *generation)? {
                recv.stop(VarInt::from_u32(1));
                return Ok(());
            }
            if header.priority.is_none() {
                object.priority = publisher_priority(&session, k_ref)?;
            }
            if stream_guard.is_none() {
                let subgroup = object
                    .subgroup_id
                    .ok_or_else(|| anyhow::anyhow!("missing incoming subgroup"))?;
                let opened =
                    session
                        .registry()?
                        .open_stream(k_ref, *generation, object.group_id, subgroup);
                if let Err(error) = opened {
                    if !publication_is_current(&session, alias, k_ref, *generation)? {
                        recv.stop(VarInt::from_u32(1));
                        return Ok(());
                    }
                    return Err(error);
                }
                stream_guard = Some(IncomingStream {
                    session: session.clone(),
                    key: k_ref.clone(),
                    generation: *generation,
                    group: object.group_id,
                    subgroup,
                    finished: false,
                });
            }
            let stored = Arc::new(Stored {
                object,
                header: Some(header.clone()),
                datagram: None,
                first: first && header.first_object,
                received: std::time::Instant::now(),
            });
            storage::validate_properties(&stored.object.properties)?;
            first = false;
            let payload_len = stored.object.payload.len() as u64;
            let ingested = session.registry()?.ingest(k_ref, *generation, stored);
            let accepted = match ingested {
                Ok(accepted) => accepted,
                Err(error) => {
                    if !publication_is_current(&session, alias, k_ref, *generation)? {
                        recv.stop(VarInt::from_u32(1));
                        return Ok(());
                    }
                    return Err(error);
                }
            };
            if !accepted {
                continue;
            }
            let mut stats = session.state.counters();
            stats.ingested_objects += 1;
            stats.ingested_bytes += payload_len;
        }
    }
    reader.finish()?;
    if let Some(mut guard) = stream_guard {
        guard.finished = true;
        session.registry()?.finish_stream(
            &guard.key,
            guard.generation,
            guard.group,
            guard.subgroup,
        );
        // `finish_stream` wakes the per-track `Notify` itself; no
        // global notifier to invoke here.
    }
    Ok(())
}

fn publication_is_current(
    session: &Session,
    alias: u64,
    key: &Key,
    generation: uuid::Uuid,
) -> Result<bool, StateUnavailable> {
    Ok(session
        .lock(&session.aliases, "track aliases")?
        .get(&alias)
        .is_some_and(|(current_key, current_generation)| {
            **current_key == *key && *current_generation == generation
        }))
}

struct IncomingStream {
    session: Arc<Session>,
    key: Key,
    group: u64,
    subgroup: u64,
    finished: bool,
    generation: uuid::Uuid,
}
impl Drop for IncomingStream {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        if let Ok(mut registry) = self.session.registry() {
            // `reset_stream` wakes waiters when it removes the stream.
            registry.reset_stream(&self.key, self.generation, self.group, self.subgroup);
        }
    }
}
fn ingest_datagram(session: &Arc<Session>, mut datagram: wire::Datagram) -> anyhow::Result<()> {
    if session
        .lock(&session.retired_aliases, "retired aliases")?
        .contains(&datagram.track_alias)
    {
        return Ok(());
    }
    let (key_arc, generation) = session
        .lock(&session.aliases, "track aliases")?
        .get(&datagram.track_alias)
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("unknown datagram alias"))?;
    if datagram.priority.is_none() {
        datagram.object.priority = publisher_priority(session, key_arc.as_ref())?;
    }
    // Reuse the per-publish `Arc<Key>` from `session.aliases` rather
    // than allocating a fresh `Key` copy per datagram. Hot tracks can
    // deliver thousands of datagrams per second; copying the full
    // namespace + track bytes on each one put the cache budget outside
    // what `Stored::bytes()` actually accounts for.
    let stored = Arc::new(Stored {
        object: datagram.object.clone(),
        header: None,
        datagram: Some(datagram),
        first: true,
        received: std::time::Instant::now(),
    });
    let payload_len = stored.object.payload.len() as u64;
    let accepted = session
        .registry()?
        .ingest(key_arc.as_ref(), generation, stored)?;
    if !accepted {
        return Ok(());
    }
    let mut stats = session.state.counters();
    stats.ingested_objects += 1;
    stats.ingested_bytes += payload_len;
    stats.ingested_datagram_objects += 1;
    stats.ingested_datagram_bytes += payload_len;
    Ok(())
}

fn publisher_priority(session: &Session, key: &Key) -> anyhow::Result<u8> {
    let registry = session.registry()?;
    let snapshot = registry
        .snapshot(key)
        .ok_or_else(|| anyhow::anyhow!("unpublished priority"))?;
    if let Some(v) = storage::property_value(&snapshot.properties, 14) {
        return u8::try_from(v).map_err(|_| anyhow::anyhow!("invalid publisher priority"));
    }
    Ok(128)
}
async fn fetch_request(
    session: Arc<Session>,
    mut send: SendStream,
    mut recv: RecvStream,
    fetch: p::Fetch,
) -> anyhow::Result<()> {
    let _permit = match FetchPermit::new(session.clone()) {
        Some(p) => p,
        None => return reject(&mut send, 0, "FETCH concurrency limit").await,
    };
    let (key, start, end, generation) = match &fetch {
        p::Fetch::Standalone {
            namespace,
            track,
            start,
            end,
            ..
        } => (
            Key {
                namespace: namespace.clone(),
                track: track.clone(),
            },
            *start,
            *end,
            None,
        ),
        p::Fetch::RelativeJoining {
            joining_request_id,
            joining_start_groups,
            ..
        }
        | p::Fetch::AbsoluteJoining {
            joining_request_id,
            joining_start_group: joining_start_groups,
            ..
        } => {
            let joining = session
                .lock(&session.subscriptions, "joining subscriptions")?
                .get(joining_request_id)
                .cloned();
            let Some(joining) = joining else {
                return reject(&mut send, 0x1b, "joining subscription does not exist").await;
            };
            if !joining.forward {
                return reject(&mut send, 0x11, "joining subscription is not forwarding").await;
            }
            let Some(location) = joining.location else {
                return reject(&mut send, 0x11, "joining subscription has no objects").await;
            };
            let group = if matches!(fetch, p::Fetch::RelativeJoining { .. }) {
                location.group_id.saturating_sub(*joining_start_groups)
            } else {
                *joining_start_groups
            };
            let end = wire::Location {
                group_id: location.group_id,
                object_id: location
                    .object_id
                    .checked_add(1)
                    .ok_or_else(|| anyhow::anyhow!("joining object overflow"))?,
            };
            (
                joining.key,
                wire::Location {
                    group_id: group,
                    object_id: 0,
                },
                end,
                Some(joining.generation),
            )
        }
    };
    if !session.authorize(&key, false) {
        return reject(&mut send, 1, "FETCH not authorized").await;
    }
    let _global_slot = match session.state.fetch_slots.clone().try_acquire_owned() {
        Ok(slot) => slot,
        Err(_) => return reject(&mut send, 0, "relay FETCH capacity exhausted").await,
    };
    let snapshot = {
        let registry = session.registry()?;
        registry
            .fetch_snapshot(&key, start, end)
            .and_then(|snapshot| {
                if generation.is_some_and(|expected| expected != snapshot.generation) {
                    Err(0x1b)
                } else {
                    Ok(snapshot)
                }
            })
    };
    let snapshot = match snapshot {
        Ok(s) => s,
        Err(code) => return reject(&mut send, code, "FETCH range unavailable").await,
    };
    let order = fetch
        .parameters()
        .iter()
        .find_map(|p| {
            if p.kind == 34 {
                if let p::ParameterValue::Uint8(v) = p.value {
                    Some(v)
                } else {
                    None
                }
            } else {
                None
            }
        })
        .unwrap_or(1);
    let priority = fetch
        .parameters()
        .iter()
        .find_map(|p| {
            if let (32, p::ParameterValue::Uint8(v)) = (p.kind, &p.value) {
                Some(*v)
            } else {
                None
            }
        })
        .unwrap_or(128);
    let response = p::encode_fetch_ok(&p::FetchOk {
        end_of_track: snapshot.ended && snapshot.largest == Some(snapshot.end),
        end: snapshot.end,
        parameters: Vec::new(),
        track_properties: snapshot.properties.clone(),
    })?;
    let stopped = send.quic_stream().stopped();
    let mut output = None;
    // Cover admission-held setup as well as payload transfer. In particular,
    // waiting for uni-stream credit must remain cancellable and time bounded.
    let result = {
        let transfer = async {
            let output = output.insert(session.connection.open_uni().await?.await?);
            output.set_priority(255 - i32::from(priority));
            send.write_all(&response).await?;
            send_fetch(
                output,
                fetch.request_id(),
                snapshot,
                order == 2,
                &session.state,
            )
            .await?;
            send.finish().await?;
            Ok::<_, anyhow::Error>(())
        };
        tokio::pin!(transfer);
        tokio::select! {
            result = tokio::time::timeout(IO_TIMEOUT, &mut transfer) => {
                result.map_err(anyhow::Error::from).and_then(|r| r).map(|()| true)
            },
            _ = stopped => Ok(false),
            _ = monitor_fetch_request(&mut recv) => Ok(false),
            _ = session.connection.closed() => Ok(false),
        }
    };
    if !matches!(result, Ok(true)) {
        if let Some(output) = output.as_mut() {
            let _ = output.reset(VarInt::from_u32(1));
        }
        let _ = send.reset(VarInt::from_u32(1));
    }
    result.map(|_| ())
}
async fn monitor_fetch_request(recv: &mut RecvStream) {
    let mut b = [0; 1];
    if let Ok(None) = recv.read(&mut b).await {
        std::future::pending::<()>().await;
    }
}
struct FetchPermit(Arc<Session>);
impl FetchPermit {
    fn new(session: Arc<Session>) -> Option<Self> {
        let limit = session.state.limits.max_fetch_requests_per_subscriber;
        if session
            .fetches
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            >= limit
        {
            session
                .fetches
                .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
            None
        } else {
            Some(Self(session))
        }
    }
}
impl Drop for FetchPermit {
    fn drop(&mut self) {
        self.0
            .fetches
            .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
    }
}
async fn send_fetch(
    output: &mut SendStream,
    id: u64,
    snapshot: TrackSnapshot,
    descending: bool,
    state: &StandardRelayState,
) -> anyhow::Result<()> {
    let order = if descending {
        wire::GroupOrder::Descending
    } else {
        wire::GroupOrder::Ascending
    };
    let mut writer = wire::FetchWriter::new(id, order, wire::Limits::default());
    output.write_all(writer.header_bytes()).await?;
    for plan in snapshot.plan(descending) {
        let record = match plan {
            storage::PlannedRecord::Object(index) => {
                wire::FetchRecord::Object(snapshot.objects[index].object.clone())
            }
            storage::PlannedRecord::Range { kind, location } => {
                wire::FetchRecord::EndOfRange { kind, location }
            }
        };
        let payload_bytes = match &record {
            wire::FetchRecord::Object(object) => Some(object.payload.len() as u64),
            _ => None,
        };
        let mut bytes = Vec::new();
        writer.write_record(&record, &mut bytes)?;
        drop(record);
        tokio::time::timeout(IO_TIMEOUT, output.write_all(&bytes)).await??;
        if let Some(bytes) = payload_bytes {
            let mut stats = state.counters();
            stats.replay_objects += 1;
            stats.replay_bytes += bytes;
        }
    }
    tokio::time::timeout(IO_TIMEOUT, output.finish()).await??;
    Ok(())
}

#[cfg(test)]
#[path = "standard_tests/mod.rs"]
mod tests;
