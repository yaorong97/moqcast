//! An isolated draft-18 relay: tuple names, properties and payloads are opaque.
//! There is deliberately no opaque decode or legacy cache bridge.
mod storage;

#[cfg(feature = "bench")]
pub use storage::bench;

use crate::state::RelayLimits;
use moqcast_core::{Namespace, SessionRole};
use moqcast_transport::moqt::{self as wire, protocol as p};
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::Duration,
};
use storage::{Event, Key, Publication, Stored, Subscription, TrackSnapshot};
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

pub struct StandardRelayState {
    inner: Mutex<storage::Registry>,
    limits: RelayLimits,
    fetch_slots: Arc<tokio::sync::Semaphore>,
    stats: Mutex<moqcast_core::protocol::RelayStatsResponse>,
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
    pub fn snapshot(&self) -> moqcast_core::protocol::RelayStatsResponse {
        let registry = self.inner.lock().unwrap();
        let mut result = self.stats.lock().unwrap().clone();
        result.schema_version = moqcast_core::PROTOCOL_SCHEMA_VERSION;
        result.active_publishers = registry.active_publishers();
        result.active_subscribers = registry.active_subscribers();
        // Per-track and per-subscriber counts: the signaling pressure
        // controller and admin join on these arrays. Without them, the
        // /stats endpoint looks healthy overall but every per-track
        // adaptation signal resolves to zero.
        result.track_stats = registry.track_stats();
        result.subscriber_stats = registry.subscriber_stats();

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
        result
    }

    pub fn with_limits(limits: RelayLimits) -> Self {
        Self {
            inner: Mutex::new(storage::Registry::default()),
            stats: Mutex::new(moqcast_core::protocol::RelayStatsResponse::default()),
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
    location: Option<wire::Location>,
    forward: bool,
}
impl Session {
    fn request_id(&self, id: u64) -> anyhow::Result<()> {
        let mut ids = self.requests.lock().unwrap();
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
        let mut stats = state.stats.lock().unwrap();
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
    let result=async {loop {
        tokio::select! {
            _=connection.closed()=>break Ok(()),
            stopped=control_send.stopped()=>break Err(anyhow::anyhow!("standard control send stopped: {stopped}")),
            extra=control_messages.next()=>{match extra {Ok(bytes)=>{if p::decode_control_type(&bytes)?==0x132b3e28 {continue}session.close_protocol("unsupported control stream message");break Err(anyhow::anyhow!("unexpected standard control message"))},Err(error)=>break Err(error)}},
            stream=connection.accept_bi()=>{let(send,recv)=stream?;if requests.len()>=MAX_CONCURRENT_REQUESTS {let mut send=send;let _=send.reset(VarInt::from_u32(9));recv.stop(VarInt::from_u32(9));continue}let session=session.clone();requests.spawn(async move {if let Err(error)=handle_request(session.clone(),send,recv).await {tracing::debug!(%error,"standard request ended");}});},
            stream=connection.accept_uni()=>{let recv=stream?;if objects.len()>=MAX_OBJECT_STREAMS {recv.stop(VarInt::from_u32(9));continue}let session=session.clone();objects.spawn(async move {if let Err(error)=receive_objects(session.clone(),recv).await {if error.downcast_ref::<wtransport::error::StreamReadError>().is_none(){session.close_protocol("invalid object stream");}tracing::debug!(%error,"standard object stream failed");}});},
            datagram=connection.receive_datagram()=>{let datagram=datagram?;let decoded=wire::Datagram::decode(datagram.as_ref(),wire::Limits::default())?;ingest_datagram(&session,decoded)?;},
            Some(_)=requests.join_next(),if !requests.is_empty()=>{},
            Some(_)=objects.join_next(),if !objects.is_empty()=>{},
        }
    }}.await;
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
        let mut aliases = session.aliases.lock().unwrap();
        if aliases.contains_key(&alias) || session.retired_aliases.lock().unwrap().contains(&alias)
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
    let mut publication =
        match Publication::register(session.clone(), key.clone(), alias, generation, &request) {
            Ok(p) => p,
            Err(code) => {
                session.aliases.lock().unwrap().remove(&alias);
                return reject(&mut send, code, "publication rejected").await;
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
        let registry = session.state.inner.lock().unwrap();
        if let Some(track) = registry.tracks.get(&key) {
            track.notify.notify_waiters();
        }
    }
    let mut messages = ControlReader::spawn(recv);
    tokio::select! {
        _=send.stopped()=>{},
        next=messages.next()=>{if let Ok(bytes)=next {if p::decode_control_type(&bytes)?!=p::PUBLISH_DONE {session.close_protocol("unexpected publication message");anyhow::bail!("unexpected publication message")}let done=p::decode_publish_done(&bytes)?;publication.finish(done.stream_count);let deadline=tokio::time::Instant::now()+IO_TIMEOUT;while !publication.complete(){let notify={let registry=session.state.inner.lock().unwrap();registry.tracks.get(&key).map(|t|Arc::clone(&t.notify))};let Some(notify)=notify else {break};let notified=notify.notified();tokio::pin!(notified);notified.as_mut().enable();tokio::select!{_=notified=>{},_=tokio::time::sleep_until(deadline)=>break,_=session.connection.closed()=>break}}}},
        _=session.connection.closed()=>{},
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
            let registry = session.state.inner.lock().unwrap();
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
            Err(0x10) if rendezvous > 0 => {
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
            Err(0x10) => return reject(&mut send, 0x10, "track is not registered").await,
            Err(code) => return reject(&mut send, code, "subscription rejected").await,
        }
    };
    let mut filter = Filter::parse(&request.parameters, snapshot.largest)
        .inspect_err(|_| session.close_protocol("invalid filter"))?;
    let alias = session
        .next_alias
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    session.subscriptions.lock().unwrap().insert(
        request.request_id,
        Joining {
            key: key.clone(),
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
            _=maintenance.tick()=>output.reap_finished().await?,
            _=send.stopped()=>break,
            _=session.connection.closed()=>break,
            next=messages.next()=>{let bytes=match next {Ok(b)=>b,Err(_)=>break};if p::decode_control_type(&bytes)?!=p::REQUEST_UPDATE{session.close_protocol("unexpected subscription message");anyhow::bail!("unexpected subscription message")}let(id,params)=p::decode_request_update(&bytes)?;session.request_id(id)?;if validate_auth_parameters(&params).is_err(){reject(&mut send,1,"authorization update not supported").await?;break}let largest=session.state.inner.lock().unwrap().snapshot(&key).and_then(|s|s.largest);let updated=Filter::parse(&params,largest)?;let was_forward=filter.forward;for p in &params {match p.kind {16=>filter.forward=updated.forward,32=>filter.priority=updated.priority,33=>{filter.start=updated.start;filter.end_group=updated.end_group},_=>{}}}output.priority=filter.priority;let joining=if !was_forward&&filter.forward{largest}else{None};if let Some(j)=session.subscriptions.lock().unwrap().get_mut(&request.request_id){j.forward=filter.forward;if !was_forward&&filter.forward{j.location=largest}}let ack=joining.map(|l|vec![p::Parameter{kind:9,value:p::ParameterValue::Location(l)}]).unwrap_or_default();send.write_all(&p::encode_request_ok(&ack,&[])?).await?;},
            event=events.recv()=>match event {
                Some(Event::Object(stored))=>if filter.accepts(&stored.object)&&!storage::expired(&stored,&snapshot.properties){output.send_fresh(&stored, &snapshot.properties).await?;},
                Some(Event::Fin{group,subgroup})=>output.finish(group,subgroup).await?,
            Some(Event::Reset{group,subgroup})=>output.reset(group,subgroup),
                Some(Event::Done)=>{output.finish_all().await?;send.write_all(&p::encode_publish_done(&p::PublishDone{status_code:2,stream_count:output.stream_count,reason:"upstream publication ended".into()})?).await?;tokio::time::timeout(IO_TIMEOUT,send.finish()).await??;break},
                None=>{let _=send.reset(VarInt::from_u32(9));break},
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
                self.state
                    .stats
                    .lock()
                    .unwrap()
                    .fanout_datagram_send_failures += 1;
                anyhow::bail!("datagram send failed");
            }
            {
                let mut stats = self.state.stats.lock().unwrap();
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
        if !self.streams.contains_key(&key) {
            if self.streams.len() + self.pending_fin.len() >= MAX_OBJECT_STREAMS {
                anyhow::bail!("too many outgoing subgroups")
            }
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
            send.set_priority(255 - i32::from(self.priority) - i32::from(stored.object.priority));
            let header = writer.header_bytes().to_vec();
            self.stream_count += 1;
            self.streams.insert(key, (send, writer));
            self.streams
                .get_mut(&key)
                .unwrap()
                .0
                .write_all(&header)
                .await?;
        }
        let (send, writer) = self.streams.get_mut(&key).unwrap();
        let mut bytes = Vec::new();
        writer.write_object(&stored.object, &mut bytes)?;
        send.write_all(&bytes).await?;
        let mut stats = self.state.stats.lock().unwrap();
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
            let mut pending = self.pending_fin.remove(&key).unwrap();
            (&mut pending.handle).await??;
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
    let mut key = None;
    let mut first = true;
    // Flip ONLY when `reader.header()` returns Some(_),
    // i.e. SubgroupHeader::parse has succeeded. Tracking
    // "byte received" (the round-13 shape) let a 1-byte
    // trickle keep the receive task alive forever; the
    // flag must track parse completion, not wire activity.
    let mut header_parsed = false;
    // Total budget for the SubgroupHeader to be fully
    // parsed. tokio::time::timeout_at uses a wall-clock
    // deadline; bytes arriving reset the timer, but the
    // header_deadline itself does not advance, so a
    // publisher that trickles 1 B / 14s never completes
    // the header and trips the deadline after ~15s of
    // cumulative parked-and-resumed time.
    let header_deadline = tokio::time::Instant::now() + IO_TIMEOUT;
    let mut stream_identity = None;
    let mut stream_guard: Option<IncomingStream> = None;
    let mut stream_alias = None;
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
        let read = if !header_parsed {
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
        if key.is_none() {
            if let Some(parsed) = reader.header() {
                let alias = parsed.track_alias;
                stream_alias = Some(alias);
                if session.retired_aliases.lock().unwrap().contains(&alias) {
                    recv.stop(VarInt::from_u32(1));
                    return Ok(());
                }
                key = session.aliases.lock().unwrap().get(&alias).cloned();
                if key.is_none() {
                    anyhow::bail!("unknown incoming track alias")
                }
                // SubgroupHeader is now fully parsed —
                // flip the flag here, not on first byte.
                // Subsequent reads drop the timeout.
                header_parsed = true;
            }
        }
        for mut object in objects {
            let header = reader.header().unwrap().clone();
            let (k, generation) = key.as_ref().unwrap();
            // A stream can outlive its PUBLISH request. If the same session
            // replaces the publication, discard bytes from the old generation
            // without letting its cleanup path affect the replacement.
            let alias = stream_alias.expect("stream alias established");
            let k_ref: &Key = k.as_ref();
            if !publication_is_current(&session, alias, k_ref, *generation) {
                recv.stop(VarInt::from_u32(1));
                return Ok(());
            }
            if header.priority.is_none() {
                object.priority = publisher_priority(&session, k_ref)?;
            }
            if stream_identity.is_none() {
                let subgroup = object.subgroup_id.unwrap();
                let opened = session.state.inner.lock().unwrap().open_stream(
                    k_ref,
                    *generation,
                    object.group_id,
                    subgroup,
                );
                if let Err(error) = opened {
                    if !publication_is_current(&session, alias, k_ref, *generation) {
                        recv.stop(VarInt::from_u32(1));
                        return Ok(());
                    }
                    return Err(error);
                }
                stream_identity = Some((object.group_id, subgroup));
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
            if let Err(error) =
                session
                    .state
                    .inner
                    .lock()
                    .unwrap()
                    .ingest(k_ref, *generation, stored)
            {
                if !publication_is_current(&session, alias, k_ref, *generation) {
                    recv.stop(VarInt::from_u32(1));
                    return Ok(());
                }
                return Err(error);
            }
            let mut stats = session.state.stats.lock().unwrap();
            stats.ingested_objects += 1;
            stats.ingested_bytes += payload_len;
        }
    }
    reader.finish()?;
    if let Some(guard) = stream_guard.as_mut() {
        guard.finished = true;
    }
    if let (Some((key, generation)), Some((group, subgroup))) = (key, stream_identity) {
        session
            .state
            .inner
            .lock()
            .unwrap()
            .finish_stream(&key, generation, group, subgroup);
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
) -> bool {
    session
        .aliases
        .lock()
        .unwrap()
        .get(&alias)
        .is_some_and(|(current_key, current_generation)| {
            **current_key == *key && *current_generation == generation
        })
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
        if !self.finished {
            // `reset_stream` wakes the per-track `Notify` itself
            // when the stream was actually removed from the track.
            self.session.state.inner.lock().unwrap().reset_stream(
                &self.key,
                self.generation,
                self.group,
                self.subgroup,
            );
        }
    }
}
fn ingest_datagram(session: &Arc<Session>, mut datagram: wire::Datagram) -> anyhow::Result<()> {
    if session
        .retired_aliases
        .lock()
        .unwrap()
        .contains(&datagram.track_alias)
    {
        return Ok(());
    }
    let (key_arc, generation) = session
        .aliases
        .lock()
        .unwrap()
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
    session
        .state
        .inner
        .lock()
        .unwrap()
        .ingest(key_arc.as_ref(), generation, stored)?;
    let mut stats = session.state.stats.lock().unwrap();
    stats.ingested_objects += 1;
    stats.ingested_bytes += payload_len;
    stats.ingested_datagram_objects += 1;
    stats.ingested_datagram_bytes += payload_len;
    Ok(())
}

fn publisher_priority(session: &Session, key: &Key) -> anyhow::Result<u8> {
    let registry = session.state.inner.lock().unwrap();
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
    let (key, start, end) = match &fetch {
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
                .subscriptions
                .lock()
                .unwrap()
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
    let snapshot = session
        .state
        .inner
        .lock()
        .unwrap()
        .fetch_snapshot(&key, start, end);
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
    let mut output = session.connection.open_uni().await?.await?;
    let priority = fetch
        .parameters()
        .iter()
        .find_map(|p| {
            if p.kind == 32 {
                if let p::ParameterValue::Uint8(v) = p.value {
                    Some(v)
                } else {
                    None
                }
            } else {
                None
            }
        })
        .unwrap_or(128);
    output.set_priority(255 - i32::from(priority));
    send.write_all(&p::encode_fetch_ok(&p::FetchOk {
        end_of_track: snapshot.ended && snapshot.end == snapshot.largest.unwrap(),
        end: snapshot.end,
        parameters: Vec::new(),
        track_properties: snapshot.properties.clone(),
    })?)
    .await?;
    let completed = {
        let transfer = send_fetch(&mut output, fetch.request_id(), snapshot, order == 2);
        tokio::pin!(transfer);
        tokio::select! {
            result=&mut transfer=>{result?;true},
            _=send.stopped()=>false,
            _=monitor_fetch_request(&mut recv)=>false,
            _=session.connection.closed()=>false,
        }
    };
    if completed {
        tokio::time::timeout(IO_TIMEOUT, send.finish()).await??;
    } else {
        let _ = output.reset(VarInt::from_u32(1));
        let _ = send.reset(VarInt::from_u32(1));
    }
    Ok(())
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
        let mut bytes = Vec::new();
        writer.write_record(&record, &mut bytes)?;
        drop(record);
        tokio::time::timeout(IO_TIMEOUT, output.write_all(&bytes)).await??;
    }
    tokio::time::timeout(IO_TIMEOUT, output.finish()).await??;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use storage::Event;
    use tokio::sync::mpsc;
    use wire::{Location, Object, ObjectStatus, Property, PropertyValue};

    struct LogWriter(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for LogWriter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn namespace() -> Namespace {
        Namespace {
            tenant_id: "tenant".into(),
            room_id: moqcast_core::RoomId("room".into()),
            publisher_id: moqcast_core::UserId("publisher".into()),
        }
    }
    fn key() -> Key {
        Key {
            namespace: p::business_namespace(&namespace()),
            track: vec![0xff, 0, 0x80],
        }
    }
    fn object(group: u64, id: u64) -> Object {
        Object {
            group_id: group,
            object_id: id,
            subgroup_id: Some(7),
            priority: 37,
            status: ObjectStatus::Normal,
            properties: vec![Property {
                kind: 0x39,
                value: PropertyValue::Bytes(vec![0xff, 0, 0x80]),
            }],
            payload: vec![0xde, 0xad, 0, 0xff, id as u8],
        }
    }
    fn stored(group: u64, id: u64) -> Arc<Stored> {
        Arc::new(Stored {
            object: object(group, id),
            header: Some(wire::SubgroupHeader {
                track_alias: 2,
                group_id: group,
                subgroup_id: wire::SubgroupIdMode::Explicit(7),
                priority: Some(37),
                properties: true,
                end_of_group: false,
                first_object: true,
            }),
            datagram: None,
            first: true,
            received: std::time::Instant::now(),
        })
    }
    fn registry() -> (storage::Registry, uuid::Uuid, Key) {
        let mut registry = storage::Registry::default();
        let owner = uuid::Uuid::new_v4();
        let key = key();
        registry.test_publish(key.clone(), owner);
        (registry, owner, key)
    }

    #[test]
    fn opaque_cache_is_immutable_and_retains_non_v3_payload_and_properties() {
        let (mut registry, owner, key) = registry();
        let object = stored(9, 2);
        registry.ingest(&key, owner, object.clone()).unwrap();
        let snapshot = registry
            .fetch_snapshot(
                &key,
                Location {
                    group_id: 9,
                    object_id: 2,
                },
                Location {
                    group_id: 9,
                    object_id: 3,
                },
            )
            .unwrap();
        assert_eq!(snapshot.objects[0].object, object.object);
        let mut conflicting = (*object).clone();
        conflicting.object.payload[0] ^= 1;
        assert!(registry.ingest(&key, owner, Arc::new(conflicting)).is_err());
    }
    #[test]
    fn fetch_end_zero_includes_whole_group_and_nonzero_is_exclusive() {
        let (mut registry, owner, key) = registry();
        for id in 0..4 {
            registry.ingest(&key, owner, stored(8, id)).unwrap();
        }
        registry.ingest(&key, owner, stored(9, 0)).unwrap();
        let snapshot = registry
            .fetch_snapshot(
                &key,
                Location {
                    group_id: 8,
                    object_id: 1,
                },
                Location {
                    group_id: 8,
                    object_id: 3,
                },
            )
            .unwrap();
        assert_eq!(
            snapshot
                .objects
                .iter()
                .map(|o| o.object.object_id)
                .collect::<Vec<_>>(),
            vec![1, 2]
        );
        let snapshot = registry
            .fetch_snapshot(
                &key,
                Location {
                    group_id: 8,
                    object_id: 0,
                },
                Location {
                    group_id: 8,
                    object_id: 0,
                },
            )
            .unwrap();
        assert_eq!(snapshot.objects.len(), 4);
    }
    #[test]
    fn sparse_cache_never_asserts_holes_do_not_exist() {
        let (mut registry, owner, key) = registry();
        registry.ingest(&key, owner, stored(8, 2)).unwrap();
        let snapshot = registry
            .fetch_snapshot(
                &key,
                Location {
                    group_id: 8,
                    object_id: 0,
                },
                Location {
                    group_id: 8,
                    object_id: 0,
                },
            )
            .unwrap();
        let records = snapshot.records(false);
        assert!(matches!(
            records[0],
            wire::FetchRecord::EndOfRange {
                kind: wire::RangeKind::Unknown,
                location: Location {
                    group_id: 8,
                    object_id: 1
                }
            }
        ));
        assert!(
            matches!(&records[1],wire::FetchRecord::Object(o) if o.payload==object(8,2).payload)
        );
    }
    #[test]
    fn ascending_and_descending_fetch_keep_properties_and_subgroups() {
        let (mut registry, owner, key) = registry();
        for (group, id) in [(2, 0), (2, 2), (4, 0)] {
            registry.ingest(&key, owner, stored(group, id)).unwrap();
        }
        let snapshot = registry
            .fetch_snapshot(
                &key,
                Location {
                    group_id: 2,
                    object_id: 0,
                },
                Location {
                    group_id: 4,
                    object_id: 0,
                },
            )
            .unwrap();
        for descending in [false, true] {
            let order = if descending {
                wire::GroupOrder::Descending
            } else {
                wire::GroupOrder::Ascending
            };
            let mut writer = wire::FetchWriter::new(0, order, wire::Limits::default());
            let mut bytes = writer.header_bytes().to_vec();
            for record in snapshot.records(descending) {
                writer.write_record(&record, &mut bytes).unwrap();
            }
            let mut reader = wire::FetchReader::new(order, wire::Limits::default());
            let records = reader.push(&bytes).unwrap();
            reader.finish().unwrap();
            let objects = records
                .into_iter()
                .filter_map(|r| {
                    if let wire::FetchRecord::Object(o) = r {
                        Some(o)
                    } else {
                        None
                    }
                })
                .collect::<Vec<_>>();
            let expected = if descending {
                vec![object(4, 0), object(2, 0), object(2, 2)]
            } else {
                vec![object(2, 0), object(2, 2), object(4, 0)]
            };
            assert_eq!(objects, expected);
        }
    }
    #[test]
    fn per_track_cache_is_bounded() {
        let (mut registry, owner, key) = registry();
        for id in 0..5000 {
            registry.ingest(&key, owner, stored(1, id)).unwrap();
        }
        let snapshot = registry
            .fetch_snapshot(
                &key,
                Location {
                    group_id: 1,
                    object_id: 0,
                },
                Location {
                    group_id: 1,
                    object_id: 0,
                },
            )
            .unwrap();
        assert!(snapshot.objects.len() <= 4096);
        assert!(snapshot.objects.first().unwrap().object.object_id > 0);
    }

    async fn loopback() -> (
        Connection,
        Connection,
        wtransport::Endpoint<wtransport::endpoint::endpoint_side::Server>,
        wtransport::Endpoint<wtransport::endpoint::endpoint_side::Client>,
    ) {
        let identity = wtransport::Identity::self_signed(["127.0.0.1"]).unwrap();
        let digest = identity.certificate_chain().as_slice()[0].hash();
        let server = wtransport::Endpoint::server(
            wtransport::ServerConfig::builder()
                .with_bind_address("127.0.0.1:0".parse().unwrap())
                .with_identity(identity)
                .build(),
        )
        .unwrap();
        let client = wtransport::Endpoint::client(
            wtransport::ClientConfig::builder()
                .with_bind_address("127.0.0.1:0".parse().unwrap())
                .with_server_certificate_hashes([digest])
                .build(),
        )
        .unwrap();
        // Match the IPv4 listener without depending on localhost DNS ordering.
        let url = format!("https://{}/moq", server.local_addr().unwrap());
        let accepted = async { server.accept().await.await.unwrap().accept().await.unwrap() };
        let connected = client.connect(url);
        let (server_conn, client_conn) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(accepted, connected)
        })
        .await
        .expect("loopback connection did not complete within 5s");
        (server_conn, client_conn.unwrap(), server, client)
    }
    #[tokio::test]
    async fn fin_enqueue_never_waits_for_ack_and_reset_retains_ownership() {
        let (server, _client, _server_endpoint, _client_endpoint) = loopback().await;
        let mut output = LiveOutput::new(
            server.clone(),
            0,
            0,
            Arc::new(StandardRelayState::default()),
            Arc::new(storage::TrackCounters::default()),
        );
        let mut send = server.open_uni().await.unwrap().await.unwrap();
        send.write_all(&[1, 2, 3]).await.unwrap();
        let writer = wire::SubgroupWriter::new(
            wire::SubgroupHeader {
                track_alias: 0,
                group_id: 1,
                subgroup_id: wire::SubgroupIdMode::Explicit(0),
                priority: Some(128),
                properties: false,
                end_of_group: false,
                first_object: false,
            },
            wire::Limits::default(),
        )
        .unwrap();
        output.streams.insert((1, 0), (send, writer));
        // Poll once without yielding to the peer's ACK processing. The old
        // implementation necessarily returned Pending here.
        {
            use std::future::Future;
            let mut finishing = std::pin::pin!(output.finish(1, 0));
            let ready =
                std::future::poll_fn(|cx| std::task::Poll::Ready(finishing.as_mut().poll(cx)))
                    .await;
            assert!(matches!(ready, std::task::Poll::Ready(Ok(()))));
        }
        assert_eq!(output.pending_fin.len(), 1);
        output.reset(1, 0);
        assert!(output.pending_fin.is_empty());
        assert!(server.quic_connection().close_reason().is_none());
    }

    #[tokio::test]
    async fn incomplete_moqt_setup_times_out_and_closes_the_connection() {
        for partial in [false, true] {
            let (server, client, _server_endpoint, _client_endpoint) = loopback().await;
            let mut held_stream = None;
            if partial {
                let mut stream = client.open_uni().await.unwrap().await.unwrap();
                stream.write_all(&[0]).await.unwrap();
                held_stream = Some(stream);
            }
            assert!(establish_control(&server, Duration::from_millis(50))
                .await
                .is_err());
            tokio::time::timeout(Duration::from_secs(2), client.closed())
                .await
                .unwrap();
            drop(held_stream);
        }
    }

    async fn setup(client: &Connection) -> (SendStream, RecvStream) {
        let mut send = client.open_uni().await.unwrap().await.unwrap();
        send.write_all(&p::encode_setup("opaque-test").unwrap())
            .await
            .unwrap();
        let mut receive = client.accept_uni().await.unwrap();
        p::decode_setup(&read_control(&mut receive).await.unwrap()).unwrap();
        (send, receive)
    }
    #[tokio::test]
    async fn actual_loopback_publish_multiframe_fetch_without_initial_subscribe() {
        tokio::time::timeout(Duration::from_secs(15), async {
            let (server, client, _server_endpoint, _client_endpoint) = loopback().await;
            let state = Arc::new(StandardRelayState::default());
            let handler = tokio::spawn(handle_standard_connection(
                server,
                state.clone(),
                namespace(),
                SessionRole::Publisher,
            ));
            let _control = setup(&client).await;
            let (mut publish_send, mut publish_recv) =
                client.open_bi().await.unwrap().await.unwrap();
            let key = key();
            let publish = p::Request {
                request_id: 0,
                namespace: key.namespace.clone(),
                track: key.track.clone(),
                track_alias: Some(11),
                parameters: Vec::new(),
                track_properties: vec![Property {
                    kind: 0x39,
                    value: PropertyValue::Bytes(vec![1, 0xff]),
                }],
            };
            publish_send
                .write_all(&p::encode_publish(&publish).unwrap())
                .await
                .unwrap();
            p::decode_request_ok(&read_control(&mut publish_recv).await.unwrap()).unwrap();
            let header = wire::SubgroupHeader {
                track_alias: 11,
                group_id: 3,
                subgroup_id: wire::SubgroupIdMode::Explicit(7),
                priority: Some(37),
                properties: true,
                end_of_group: false,
                first_object: true,
            };
            let mut writer = wire::SubgroupWriter::new(header, wire::Limits::default()).unwrap();
            let mut bytes = writer.header_bytes().to_vec();
            for id in 0..3 {
                writer.write_object(&object(3, id), &mut bytes).unwrap();
            }
            let mut objects = client.open_uni().await.unwrap().await.unwrap();
            for chunk in bytes.chunks(3) {
                objects.write_all(chunk).await.unwrap();
            }
            objects.finish().await.unwrap();
            // Wait on the actual ingest boundary, not an arbitrary sleep.
            loop {
                if state
                    .inner
                    .lock()
                    .unwrap()
                    .snapshot(&key)
                    .and_then(|s| s.largest)
                    == Some(Location {
                        group_id: 3,
                        object_id: 2,
                    })
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
            let (mut fetch_send, mut fetch_recv) = client.open_bi().await.unwrap().await.unwrap();
            let fetch = p::Fetch::Standalone {
                request_id: 2,
                namespace: key.namespace.clone(),
                track: key.track.clone(),
                start: Location {
                    group_id: 3,
                    object_id: 0,
                },
                end: Location {
                    group_id: 3,
                    object_id: 0,
                },
                parameters: Vec::new(),
            };
            fetch_send
                .write_all(&p::encode_fetch(&fetch).unwrap())
                .await
                .unwrap();
            let ok = p::decode_fetch_ok(&read_control(&mut fetch_recv).await.unwrap()).unwrap();
            assert_eq!(
                ok.end,
                Location {
                    group_id: 3,
                    object_id: 2
                }
            );
            assert_eq!(ok.track_properties, publish.track_properties);
            let mut stream = client.accept_uni().await.unwrap();
            let mut reader =
                wire::FetchReader::new(wire::GroupOrder::Ascending, wire::Limits::default());
            let mut buffer = [0; 256];
            let mut received = Vec::new();
            while let Some(n) = stream.read(&mut buffer).await.unwrap() {
                for record in reader.push(&buffer[..n]).unwrap() {
                    if let wire::FetchRecord::Object(o) = record {
                        received.push(o)
                    }
                }
            }
            reader.finish().unwrap();
            assert_eq!(received, (0..3).map(|id| object(3, id)).collect::<Vec<_>>());
            client.close(VarInt::from_u32(0), b"test complete");
            let _ = handler.await.unwrap();
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn actual_loopback_self_subscribe_fragmented_update_and_cancel() {
        tokio::time::timeout(Duration::from_secs(15), async {
            let (server, client, _server_endpoint, _client_endpoint) = loopback().await;
            let state = Arc::new(StandardRelayState::default());
            let handler = tokio::spawn(handle_standard_connection(
                server,
                state.clone(),
                namespace(),
                SessionRole::Publisher,
            ));
            let _control = setup(&client).await;
            let key = key();
            let (mut publish_send, mut publish_recv) =
                client.open_bi().await.unwrap().await.unwrap();
            let publish = p::Request {
                request_id: 0,
                namespace: key.namespace.clone(),
                track: key.track.clone(),
                track_alias: Some(11),
                parameters: Vec::new(),
                track_properties: Vec::new(),
            };
            publish_send
                .write_all(&p::encode_publish(&publish).unwrap())
                .await
                .unwrap();
            p::decode_request_ok(&read_control(&mut publish_recv).await.unwrap()).unwrap();
            let (mut subscribe_send, mut subscribe_recv) =
                client.open_bi().await.unwrap().await.unwrap();
            let subscribe = p::Request {
                request_id: 2,
                track_alias: None,
                ..publish.clone()
            };
            subscribe_send
                .write_all(&p::encode_subscribe(&subscribe).unwrap())
                .await
                .unwrap();
            let (alias, _, _) =
                p::decode_subscribe_ok(&read_control(&mut subscribe_recv).await.unwrap()).unwrap();
            let update = p::encode_request_update(
                4,
                &[p::Parameter {
                    kind: 32,
                    value: p::ParameterValue::Uint8(12),
                }],
            )
            .unwrap();
            subscribe_send.write_all(&update[..1]).await.unwrap();
            // A control message's type is consumed before live traffic wins select.
            let mut source = client.open_uni().await.unwrap().await.unwrap();
            let mut writer = wire::SubgroupWriter::new(
                wire::SubgroupHeader {
                    track_alias: 11,
                    group_id: 5,
                    subgroup_id: wire::SubgroupIdMode::Explicit(7),
                    priority: Some(37),
                    properties: true,
                    end_of_group: false,
                    first_object: true,
                },
                wire::Limits::default(),
            )
            .unwrap();
            let mut bytes = writer.header_bytes().to_vec();
            writer.write_object(&object(5, 0), &mut bytes).unwrap();
            source.write_all(&bytes).await.unwrap();
            let mut live = client.accept_uni().await.unwrap();
            let mut reader = wire::SubgroupReader::new(wire::Limits::default());
            let mut buffer = [0; 256];
            let first = loop {
                let n = live.read(&mut buffer).await.unwrap().unwrap();
                let objects = reader.push(&buffer[..n]).unwrap();
                if !objects.is_empty() {
                    break objects;
                }
            };
            assert_eq!(reader.header().unwrap().track_alias, alias);
            assert_eq!(first, vec![object(5, 0)]);
            subscribe_send.write_all(&update[1..]).await.unwrap();
            p::decode_request_ok(&read_control(&mut subscribe_recv).await.unwrap()).unwrap();
            let mut bytes = Vec::new();
            writer.write_object(&object(5, 1), &mut bytes).unwrap();
            source.write_all(&bytes).await.unwrap();
            source.finish().await.unwrap();
            let mut rest = Vec::new();
            while let Some(n) = live.read(&mut buffer).await.unwrap() {
                rest.extend(reader.push(&buffer[..n]).unwrap());
            }
            reader.finish().unwrap();
            assert_eq!(rest, vec![object(5, 1)]);
            let _ = subscribe_send.reset(VarInt::from_u32(1));
            subscribe_recv.stop(VarInt::from_u32(1));
            loop {
                if state.inner.lock().unwrap().test_subscribers() == 0 {
                    break;
                }
                tokio::task::yield_now().await;
            }
            client.close(VarInt::from_u32(0), b"complete");
            let _ = handler.await.unwrap();
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn actual_loopback_subscriber_token_cannot_publish_and_auth_is_exact_tuple() {
        tokio::time::timeout(Duration::from_secs(15), async {
            let (server, client, _server_endpoint, _client_endpoint) = loopback().await;
            let handler = tokio::spawn(handle_standard_connection(
                server,
                Arc::new(StandardRelayState::default()),
                namespace(),
                SessionRole::Subscriber,
            ));
            let _control = setup(&client).await;
            let key = key();
            let (mut send, mut recv) = client.open_bi().await.unwrap().await.unwrap();
            let publish = p::Request {
                request_id: 0,
                namespace: key.namespace.clone(),
                track: key.track.clone(),
                track_alias: Some(11),
                parameters: Vec::new(),
                track_properties: Vec::new(),
            };
            send.write_all(&p::encode_publish(&publish).unwrap())
                .await
                .unwrap();
            assert_eq!(
                p::decode_request_error(&read_control(&mut recv).await.unwrap())
                    .unwrap()
                    .code,
                1
            );
            let (mut send, mut recv) = client.open_bi().await.unwrap().await.unwrap();
            let mut namespace = key.namespace;
            namespace[1].push(b'x');
            let fetch = p::Fetch::Standalone {
                request_id: 2,
                namespace,
                track: key.track,
                start: Location::default(),
                end: Location::default(),
                parameters: Vec::new(),
            };
            send.write_all(&p::encode_fetch(&fetch).unwrap())
                .await
                .unwrap();
            assert_eq!(
                p::decode_request_error(&read_control(&mut recv).await.unwrap())
                    .unwrap()
                    .code,
                1
            );
            client.close(VarInt::from_u32(0), b"complete");
            let _ = handler.await.unwrap();
        })
        .await
        .unwrap();
    }

    /// P1 #1 regression: a subscriber that arrives before the
    /// publisher has registered the track must rendezvous on the
    /// publisher's forthcoming `Publication::register` and
    /// successfully admit the subscription, instead of being
    /// turned away with `0x10` "track is not registered". Pre-fix,
    /// the per-track `Arc<Notify>` lived on the `Track` entry
    /// (created by `Publication::register`), so the
    /// "track entry missing" branch at the start of `subscribe()`
    /// rejected the subscription outright. The fix re-introduces
    /// a global `state.created: Notify` that the publisher wakes
    /// right after `Publication::register` succeeds; the
    /// subscriber waits on it in the rendezvous loop and re-tries
    /// `Subscription::register` on every wake.
    #[tokio::test]
    async fn subscriber_rendezvouses_when_publisher_late_to_register() {
        tokio::time::timeout(Duration::from_secs(15), async {
            // One relay server, two clients (subscriber first,
            // publisher second). They share the same
            // `StandardRelayState` so the publisher's
            // `state.created.notify_waiters()` lands on the
            // subscriber's rendezvous loop.
            let state = Arc::new(StandardRelayState::default());
            let identity = wtransport::Identity::self_signed(["127.0.0.1"]).unwrap();
            let digest = identity.certificate_chain().as_slice()[0].hash();
            let server = Arc::new(
                wtransport::Endpoint::server(
                    wtransport::ServerConfig::builder()
                        .with_bind_address("127.0.0.1:0".parse().unwrap())
                        .with_identity(identity)
                        .build(),
                )
                .unwrap(),
            );
            let client = Arc::new(
                wtransport::Endpoint::client(
                    wtransport::ClientConfig::builder()
                        .with_bind_address("127.0.0.1:0".parse().unwrap())
                        .with_server_certificate_hashes([digest])
                        .build(),
                )
                .unwrap(),
            );
            let url = format!("https://{}/moq", server.local_addr().unwrap());
            // First connection: subscriber.
            let sub_server = {
                let server = Arc::clone(&server);
                tokio::spawn(
                    async move { server.accept().await.await.unwrap().accept().await.unwrap() },
                )
            };
            let sub_client = client.connect(url.clone()).await.unwrap();
            let sub_server = sub_server.await.unwrap();
            let sub_handler = tokio::spawn(handle_standard_connection(
                sub_server,
                state.clone(),
                namespace(),
                SessionRole::Subscriber,
            ));
            let _sub_control = setup(&sub_client).await;
            let key = key();
            // SUBSCRIBE with a 5s rendezvous so we have plenty of
            // time for the publisher to come up.
            let (mut sub_send, mut sub_recv) = sub_client.open_bi().await.unwrap().await.unwrap();
            let subscribe = p::Request {
                request_id: 2,
                track_alias: None,
                namespace: key.namespace.clone(),
                track: key.track.clone(),
                parameters: vec![p::Parameter {
                    kind: 4,
                    value: p::ParameterValue::VarInt(5_000),
                }],
                track_properties: Vec::new(),
            };
            sub_send
                .write_all(&p::encode_subscribe(&subscribe).unwrap())
                .await
                .unwrap();
            // Subscriber is now sitting in the rendezvous loop.
            // With the fix in place it waits for `state.created`
            // (the global "track was created" notify); pre-fix it
            // would have been rejected with 0x10 immediately and
            // the bi-stream would be closed.
            // Now connect the publisher. The publisher's
            // `Publication::register` should fire
            // `state.created.notify_waiters()`, the subscriber's
            // rendezvous loop should wake, retry
            // `Subscription::register`, and get a SUBSCRIBE_OK
            // back.
            //
            // The `loopback` helper is one-shot (one server
            // endpoint, one accept), so we manually drive the
            // second accept with the same `server` and `client`
            // endpoints already created above.
            let pub_server = {
                let server = Arc::clone(&server);
                tokio::spawn(
                    async move { server.accept().await.await.unwrap().accept().await.unwrap() },
                )
            };
            let pub_client = client.connect(url).await.unwrap();
            let pub_server = pub_server.await.unwrap();
            let pub_handler = tokio::spawn(handle_standard_connection(
                pub_server,
                state.clone(),
                namespace(),
                SessionRole::Publisher,
            ));
            let _pub_control = setup(&pub_client).await;
            let (mut pub_send, mut pub_recv) = pub_client.open_bi().await.unwrap().await.unwrap();
            let publish = p::Request {
                request_id: 0,
                namespace: key.namespace.clone(),
                track: key.track.clone(),
                track_alias: Some(11),
                parameters: Vec::new(),
                track_properties: Vec::new(),
            };
            pub_send
                .write_all(&p::encode_publish(&publish).unwrap())
                .await
                .unwrap();
            p::decode_request_ok(&read_control(&mut pub_recv).await.unwrap()).unwrap();
            // The subscriber's rendezvous should now admit the
            // subscription. Wait for SUBSCRIBE_OK; if the bug is
            // present, the subscriber timed out with 0x10
            // already and the receive side of the bi-stream is
            // closed.
            let reply = tokio::time::timeout(Duration::from_secs(5), read_control(&mut sub_recv))
                .await
                .expect("subscribe rendezvous did not complete in time")
                .expect("subscribe reply");
            // The relay's first subscription gets alias 0
            // (`next_alias` starts at 0 and `fetch_add(1)` returns
            // the prior value). The decode just needs to succeed.
            let (_alias, _params, _props) =
                p::decode_subscribe_ok(&reply).expect("SUBSCRIBE_OK frame");
            sub_client.close(VarInt::from_u32(0), b"complete");
            pub_client.close(VarInt::from_u32(0), b"complete");
            let _ = sub_handler.await.unwrap();
            let _ = pub_handler.await.unwrap();
        })
        .await
        .unwrap();
    }

    /// P2 #1 regression: a subscriber that disconnects *during*
    /// the rendezvous window must make `handle_request` return
    /// `Ok(())`, not `Err`.
    ///
    /// Pre-fix, the `send.stopped()` / `connection.closed()` arms
    /// of the rendezvous `select!` were mapped to `Err(())` and
    /// then unconditionally called
    /// `reject(&mut send, 2, "publisher rendezvous timed out")`.
    /// Writing to the already-stopped stream fails, so `reject`
    /// returned `Err`, `handle_request` propagated it, and the
    /// request task logged
    /// `tracing::debug!(%error,"standard request ended")` on every
    /// normal client unsubscribe.
    ///
    /// Asserting that the parent connection task exits is *not*
    /// enough — it exits under both behaviours. This test drives
    /// `handle_request` directly (the test module can see it) and
    /// asserts on its `Result`, which is exactly the value the fix
    /// changes. The captured tracing output is a second,
    /// independent check that the misleading log is gone.
    #[tokio::test]
    async fn subscriber_disconnect_during_rendezvous_is_clean_exit() {
        // `tracing_subscriber::set_default` is thread-local, and
        // `#[tokio::test]` runs a current-thread runtime, so the
        // tasks spawned below share this subscriber.
        let output = Arc::new(Mutex::new(Vec::new()));
        let writer_output = Arc::clone(&output);
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_max_level(tracing::Level::DEBUG)
            .with_writer(move || LogWriter(Arc::clone(&writer_output)))
            .finish();
        let _log_guard = tracing::subscriber::set_default(subscriber);

        // `stop_recv` selects which rendezvous arm the peer close
        // exercises: `true` stops only the client's receive half
        // (fires `send.stopped()` while the connection stays up);
        // `false` closes the whole connection (fires
        // `connection.closed()` and `send.stopped()`).
        for stop_recv in [true, false] {
            output.lock().unwrap().clear();
            tokio::time::timeout(Duration::from_secs(15), async {
                let (server, client, _server_endpoint, _client_endpoint) = loopback().await;
                // Build the `Session` by hand so `handle_request`
                // can be driven directly and its `Result` asserted,
                // instead of being swallowed by the spawn in
                // `handle_standard_connection`.
                let session = Arc::new(Session {
                    connection: server.clone(),
                    state: Arc::new(StandardRelayState::default()),
                    namespace: p::business_namespace(&namespace()),
                    role: SessionRole::Subscriber,
                    id: uuid::Uuid::new_v4(),
                    requests: Mutex::new(HashSet::new()),
                    aliases: Mutex::new(HashMap::new()),
                    retired_aliases: Mutex::new(HashSet::new()),
                    subscriptions: Mutex::new(HashMap::new()),
                    next_alias: std::sync::atomic::AtomicU64::new(0),
                    fetches: std::sync::atomic::AtomicUsize::new(0),
                });
                let relay = tokio::spawn(async move {
                    let (send, recv) = server.accept_bi().await.unwrap();
                    handle_request(session, send, recv).await
                });
                let (mut sub_send, sub_recv) = client.open_bi().await.unwrap().await.unwrap();
                let key = key();
                // 10s rendezvous — long enough that we always
                // disconnect *during* the wait, never by timeout.
                let subscribe = p::Request {
                    request_id: 2,
                    track_alias: None,
                    namespace: key.namespace.clone(),
                    track: key.track.clone(),
                    parameters: vec![p::Parameter {
                        kind: 4,
                        value: p::ParameterValue::VarInt(10_000),
                    }],
                    track_properties: Vec::new(),
                };
                sub_send
                    .write_all(&p::encode_subscribe(&subscribe).unwrap())
                    .await
                    .unwrap();
                // Let the relay reach the rendezvous loop before
                // pulling the connection out from under it.
                tokio::time::sleep(Duration::from_millis(200)).await;
                if stop_recv {
                    sub_recv.stop(VarInt::from_u32(0));
                } else {
                    client.close(VarInt::from_u32(0), b"complete");
                }
                // The fix: `handle_request` returns `Ok(())` via
                // the `PeerClosed` arm. Pre-fix this was `Err`
                // from the failed `reject()` write, which is the
                // regression this test pins down.
                let result = tokio::time::timeout(Duration::from_secs(5), relay)
                    .await
                    .expect("handle_request did not exit after subscriber disconnect")
                    .expect("handle_request join");
                assert!(
                    result.is_ok(),
                    "subscriber disconnect during rendezvous must exit cleanly (stop_recv={stop_recv}), got {result:?}"
                );
            })
            .await
            .unwrap();
            // Independent check: the misleading debug log is gone.
            let logs = String::from_utf8_lossy(&output.lock().unwrap()).into_owned();
            assert!(
                !logs.contains("standard request ended"),
                "must not log 'standard request ended' for a normal subscriber disconnect \
                 (stop_recv={stop_recv}); captured: {logs:?}"
            );
            assert!(
                !logs.contains("publisher rendezvous timed out"),
                "must not attempt the rendezvous-timeout reject after a peer close \
                 (stop_recv={stop_recv}); captured: {logs:?}"
            );
        }
    }

    #[test]
    fn fetch_terminal_status_becomes_nonexistent_range_not_empty_payload() {
        let (mut registry, owner, key) = registry();
        registry.ingest(&key, owner, stored(8, 0)).unwrap();
        let mut terminal = (*stored(8, 1)).clone();
        terminal.object.status = ObjectStatus::EndOfGroup;
        terminal.object.payload.clear();
        terminal.object.properties.clear();
        registry.ingest(&key, owner, Arc::new(terminal)).unwrap();
        let snapshot = registry
            .fetch_snapshot(
                &key,
                Location {
                    group_id: 8,
                    object_id: 0,
                },
                Location {
                    group_id: 8,
                    object_id: 0,
                },
            )
            .unwrap();
        let records = snapshot.records(false);
        assert!(matches!(records[0], wire::FetchRecord::Object(_)));
        assert!(matches!(
            records[1],
            wire::FetchRecord::EndOfRange {
                kind: wire::RangeKind::NonExistent,
                location: Location {
                    group_id: 8,
                    object_id: 1
                }
            }
        ));
    }

    #[test]
    fn cache_expiry_removes_payload_and_reports_unknown() {
        let (mut registry, owner, key) = registry();
        let mut object = (*stored(8, 0)).clone();
        object.received = std::time::Instant::now() - Duration::from_secs(1);
        registry.ingest(&key, owner, Arc::new(object)).unwrap();
        registry.test_properties(
            &key,
            vec![Property {
                kind: 4,
                value: PropertyValue::VarInt(10),
            }],
        );
        let snapshot = registry
            .fetch_snapshot(
                &key,
                Location {
                    group_id: 8,
                    object_id: 0,
                },
                Location {
                    group_id: 8,
                    object_id: 0,
                },
            )
            .unwrap();
        assert!(snapshot.objects.is_empty());
        assert!(matches!(
            snapshot.records(false)[0],
            wire::FetchRecord::EndOfRange {
                kind: wire::RangeKind::Unknown,
                ..
            }
        ));
    }
    #[test]
    fn inherited_priority_inside_immutable_properties_and_invalid_values() {
        let nested = wire::encode_properties(&[Property {
            kind: 14,
            value: PropertyValue::VarInt(17),
        }])
        .unwrap();
        let properties = vec![Property {
            kind: 11,
            value: PropertyValue::Bytes(nested),
        }];
        storage::validate_properties(&properties).unwrap();
        assert_eq!(storage::property_value(&properties, 14), Some(17));
        assert!(storage::validate_properties(&[Property {
            kind: 14,
            value: PropertyValue::VarInt(256)
        }])
        .is_err());
    }

    #[test]
    fn stale_publication_generation_cannot_ingest_fin_or_reset_new_publication() {
        let (mut registry, old, key) = registry();
        registry.open_stream(&key, old, 1, 7).unwrap();
        let new = uuid::Uuid::new_v4();
        registry.test_publish(key.clone(), new);
        registry.open_stream(&key, new, 2, 7).unwrap();
        assert!(registry.ingest(&key, old, stored(1, 0)).is_err());
        registry.finish_stream(&key, old, 2, 7);
        registry.reset_stream(&key, old, 2, 7);
        assert!(registry.test_stream_active(&key, 2, 7));
        registry.ingest(&key, new, stored(2, 0)).unwrap();
        assert_eq!(
            registry.snapshot(&key).unwrap().largest,
            Some(Location {
                group_id: 2,
                object_id: 0
            })
        );
    }
    #[test]
    fn fetch_global_slots_bound_pinned_snapshots_and_recover_on_cancel() {
        let state = StandardRelayState::default();
        let slots = (0..8)
            .map(|_| state.fetch_slots.clone().try_acquire_owned().unwrap())
            .collect::<Vec<_>>();
        assert!(state.fetch_slots.clone().try_acquire_owned().is_err());
        drop(slots);
        assert_eq!(state.fetch_slots.available_permits(), 8);
    }

    /// P1 fix: a paused publisher (no bytes for >IO_TIMEOUT
    /// on an already-committed object stream) must NOT
    /// cause the connection to close. Pre-fix, IO_TIMEOUT
    /// fired on every per-read loop iteration in
    /// `receive_objects`; a quiet encoder triggered
    /// `close_protocol` and tore down the whole session.
    /// The fix restricts IO_TIMEOUT to the first read.
    #[tokio::test]
    async fn idle_object_stream_does_not_close_connection() {
        tokio::time::timeout(Duration::from_secs(20), async {
            let (server, client, _server_endpoint, _client_endpoint) = loopback().await;
            let state = Arc::new(StandardRelayState::default());
            let handler = tokio::spawn(handle_standard_connection(
                server,
                state.clone(),
                namespace(),
                SessionRole::Publisher,
            ));
            let _control = setup(&client).await;
            let (mut publish_send, mut publish_recv) =
                client.open_bi().await.unwrap().await.unwrap();
            let key = key();
            let publish = p::Request {
                request_id: 0,
                namespace: key.namespace.clone(),
                track: key.track.clone(),
                track_alias: Some(13),
                parameters: Vec::new(),
                track_properties: vec![Property {
                    kind: 0x39,
                    value: PropertyValue::Bytes(vec![1, 0xff]),
                }],
            };
            publish_send
                .write_all(&p::encode_publish(&publish).unwrap())
                .await
                .unwrap();
            p::decode_request_ok(&read_control(&mut publish_recv).await.unwrap()).unwrap();

            // Open an object stream, write the SubgroupHeader,
            // then sit idle for IO_TIMEOUT + a safety margin.
            // Pre-fix, the relay's receive_objects loop would
            // Elapse and the supervisor would close_protocol
            // the whole connection. Post-fix, the relay keeps
            // waiting for the next read.
            let mut objects = client.open_uni().await.unwrap().await.unwrap();
            let header = wire::SubgroupHeader {
                track_alias: 13,
                group_id: 5,
                subgroup_id: wire::SubgroupIdMode::Explicit(7),
                priority: Some(37),
                properties: true,
                end_of_group: false,
                first_object: true,
            };
            let writer = wire::SubgroupWriter::new(header, wire::Limits::default()).unwrap();
            objects.write_all(writer.header_bytes()).await.unwrap();
            tokio::time::sleep(IO_TIMEOUT + Duration::from_secs(2)).await;

            // Connection must still be alive: open a bi
            // stream and exchange a control message. Pre-fix
            // this read would error because close_protocol
            // had been called; post-fix the server replies.
            let (mut probe_send, mut probe_recv) = client.open_bi().await.unwrap().await.unwrap();
            // Probe publishes a DIFFERENT track (so the relay accepts it
            // — Publishing the same track twice would close_protocol on
            // duplicate track alias / reject as already owned). Fresh
            // request_id and track_alias on the probe side too.
            let mut probe_track = key.track.clone();
            probe_track.push(0x42);
            let probe = p::Request {
                request_id: 2,
                namespace: key.namespace.clone(),
                track: probe_track,
                track_alias: Some(14),
                parameters: Vec::new(),
                track_properties: vec![Property {
                    kind: 0x39,
                    value: PropertyValue::Bytes(vec![1, 0xff]),
                }],
            };
            probe_send
                .write_all(&p::encode_publish(&probe).unwrap())
                .await
                .unwrap();
            let reply = tokio::time::timeout(Duration::from_secs(2), read_control(&mut probe_recv))
                .await
                .expect("server did not reply; connection was closed prematurely")
                .expect("server reply malformed");
            // We only care that the relay is still alive after the idle
            // gap; expect REQUEST_OK on the fresh-aliased probe.
            let _ = p::decode_request_ok(&reply).expect("expected REQUEST_OK");

            // Clean up.
            drop(objects);
            drop(client);
            let _ = handler.await;
        })
        .await
        .expect("test did not finish within 25s");
    }

    /// P2 fix: a publisher that trickles 1 byte at a time
    /// (staying just inside per-read IO_TIMEOUT) must NOT be
    /// able to occupy a stream slot indefinitely. Pre-fix,
    /// the `header_received` flag flipped on the first byte,
    /// so a 1 B / 15s trickle kept the receive task alive
    /// forever and saturated MAX_OBJECT_STREAMS with 128
    /// pinned tasks, after which the relay refuses new
    /// object streams. Post-fix, the header-phase deadline
    /// is measured via `timeout_at(header_deadline, ...)`,
    /// so the trickle trips the deadline after ~15s of
    /// cumulative parked-and-resumed time and the receive
    /// task exits, freeing the slot.
    #[tokio::test]
    async fn trickle_byte_attack_does_not_pin_object_stream_slot() {
        tokio::time::timeout(Duration::from_secs(25), async {
            let (server, client, _server_endpoint, _client_endpoint) = loopback().await;
            let state = Arc::new(StandardRelayState::default());
            let handler = tokio::spawn(handle_standard_connection(
                server,
                state.clone(),
                namespace(),
                SessionRole::Publisher,
            ));
            let _control = setup(&client).await;
            let (mut publish_send, mut publish_recv) =
                client.open_bi().await.unwrap().await.unwrap();
            let key = key();
            let publish = p::Request {
                request_id: 0,
                namespace: key.namespace.clone(),
                track: key.track.clone(),
                track_alias: Some(15),
                parameters: Vec::new(),
                track_properties: vec![Property {
                    kind: 0x39,
                    value: PropertyValue::Bytes(vec![1, 0xff]),
                }],
            };
            publish_send
                .write_all(&p::encode_publish(&publish).unwrap())
                .await
                .unwrap();
            p::decode_request_ok(&read_control(&mut publish_recv).await.unwrap()).unwrap();

            // Open an object stream and write the first byte
            // of a valid SubgroupHeader. 0x50 = 0b0101_0000:
            //   - bit 4 (0x10) is set, so the parser does
            //     NOT reject it as "invalid subgroup type"
            //   - kind & 6 == 2 -> SubgroupIdMode::FirstObject
            // The parser then tries to read a varint for
            // `track_alias`, but the cursor is empty, so it
            // returns Error::Incomplete. The reader's
            // `header()` stays None. This is exactly the
            // "header parse incomplete, keep reading" state
            // that round 14's deadline is supposed to govern.
            //
            // Do NOT use 0x40 here: 0x40 lacks the 0x10 bit,
            // so the parser returns Error::Protocol on the
            // first byte, the error escapes before the
            // deadline can fire, and the test would pass
            // against pre-fix code too.
            let mut objects = client.open_uni().await.unwrap().await.unwrap();
            objects.write_all(&[0x50]).await.unwrap();

            // Mid-test: connection must STILL be alive before
            // the deadline trips. open_bi with a fresh track
            // and alias must succeed. Pre-fix code would also
            // pass this assertion (the receive task parks in
            // the no-timeout read forever), so this assertion
            // alone is not sufficient — the post-deadline
            // assertion below is what distinguishes the two
            // behaviors.
            tokio::time::sleep(IO_TIMEOUT - Duration::from_secs(2)).await;
            let mid_probe = tokio::time::timeout(Duration::from_secs(2), async {
                let opening = client.open_bi().await.map_err(|e| e.to_string())?;
                opening.await.map_err(|e| e.to_string())
            })
            .await;
            let (_mid_send, _mid_recv) = match mid_probe {
                Ok(Ok(stream)) => stream,
                Ok(Err(error)) => panic!(
                    "before the header deadline, the connection should still be alive; \
                     open_bi failed early: {error}"
                ),
                Err(_elapsed) => panic!(
                    "before the header deadline, open_bi should complete quickly; \
                     the connection is unresponsive"
                ),
            };

            // After IO_TIMEOUT + 3s safety margin, the
            // header-phase deadline has tripped, the
            // supervisor has called close_protocol, and the
            // connection is torn down. Pre-fix code (round
            // 13): the receive task is parked in the
            // no-timeout recv.read after the first byte —
            // the connection stays open indefinitely. The
            // post-fix code (round 14): timeout_at trips
            // and the supervisor closes the connection.
            tokio::time::sleep(Duration::from_secs(5)).await;
            let post_probe = tokio::time::timeout(Duration::from_secs(2), async {
                let opening = client.open_bi().await.map_err(|e| e.to_string())?;
                opening.await.map_err(|e| e.to_string())
            })
            .await;
            let connection_closed = match post_probe {
                Ok(Err(_)) => true,
                Err(_elapsed) => true,
                Ok(Ok(_)) => false,
            };
            assert!(
                connection_closed,
                "post-fix: expected the connection to be torn down after the \
                 header-phase deadline tripped. Pre-fix the receive task parks \
                 indefinitely after the first byte and the connection stays open. \
                 Probing open_bi after IO_TIMEOUT + 3s should fail (or hang) at \
                 this point."
            );

            // Clean up.
            drop(objects);
            drop(client);
            let _ = handler.await;
        })
        .await
        .expect("test did not finish within 25s");
    }

    /// Stats wire contract regression: `track_stats` and `subscriber_stats`
    /// must be populated for every active track/subscriber, otherwise the
    /// signaling pressure controller and admin join see zero rows and the
    /// downstream view (pressure adaptation + admin sharding stats)
    /// appears empty even when traffic is flowing.
    #[tokio::test]
    async fn stats_snapshot_populates_per_track_and_per_subscriber_arrays() {
        tokio::time::timeout(Duration::from_secs(15), async {
            let (server, client, _server_endpoint, _client_endpoint) = loopback().await;
            let state = Arc::new(StandardRelayState::default());
            let handler = tokio::spawn(handle_standard_connection(
                server,
                state.clone(),
                namespace(),
                SessionRole::Publisher,
            ));
            let _control = setup(&client).await;
            let key = key();
            let (mut publish_send, mut publish_recv) =
                client.open_bi().await.unwrap().await.unwrap();
            let publish = p::Request {
                request_id: 0,
                namespace: key.namespace.clone(),
                track: key.track.clone(),
                track_alias: Some(11),
                parameters: Vec::new(),
                track_properties: Vec::new(),
            };
            publish_send
                .write_all(&p::encode_publish(&publish).unwrap())
                .await
                .unwrap();
            p::decode_request_ok(&read_control(&mut publish_recv).await.unwrap()).unwrap();
            let (mut subscribe_send, mut subscribe_recv) =
                client.open_bi().await.unwrap().await.unwrap();
            let subscribe = p::Request {
                request_id: 2,
                track_alias: None,
                ..publish.clone()
            };
            subscribe_send
                .write_all(&p::encode_subscribe(&subscribe).unwrap())
                .await
                .unwrap();
            let (_alias, _, _) =
                p::decode_subscribe_ok(&read_control(&mut subscribe_recv).await.unwrap()).unwrap();

            // Drive a few objects through and wait for fanout completion
            // so the per-track / per-subscriber counters stabilise.
            let mut source = client.open_uni().await.unwrap().await.unwrap();
            let mut writer = wire::SubgroupWriter::new(
                wire::SubgroupHeader {
                    track_alias: 11,
                    group_id: 6,
                    subgroup_id: wire::SubgroupIdMode::Explicit(7),
                    priority: Some(37),
                    properties: true,
                    end_of_group: false,
                    first_object: true,
                },
                wire::Limits::default(),
            )
            .unwrap();
            let mut bytes = writer.header_bytes().to_vec();
            for id in 0..3 {
                writer.write_object(&object(6, id), &mut bytes).unwrap();
            }
            source.write_all(&bytes).await.unwrap();
            source.finish().await.unwrap();

            let mut live = client.accept_uni().await.unwrap();
            let mut reader = wire::SubgroupReader::new(wire::Limits::default());
            let mut buffer = [0; 256];
            let mut drain = Vec::new();
            while let Some(n) = live.read(&mut buffer).await.unwrap() {
                drain.extend(reader.push(&buffer[..n]).unwrap());
                if drain.len() >= 3 {
                    break;
                }
            }
            reader.finish().unwrap();

            // Stats must reflect the traffic — both arrays populated, and
            // counters must be non-zero so downstream consumers have real
            // numbers to operate on.
            let snapshot = state.snapshot();
            assert_eq!(snapshot.active_subscribers, 1);
            assert!(
                !snapshot.track_stats.is_empty(),
                "track_stats empty; signaling pressure controller and admin \
                 will treat every stream as having no relay data"
            );
            let track = snapshot
                .track_stats
                .iter()
                .find(|t| t.track == String::from_utf8_lossy(&key.track))
                .expect("expected per-track entry for the published track");
            assert_eq!(track.ingested_objects, 3);
            // `ingested_bytes` must agree with the aggregate top-level
            // bytes counter on `payload.len()`. `Stored::bytes()` folds in
            // properties + 256-byte overhead, but we deliberately expose
            // raw payload bytes here so the per-track breakdown and the
            // admin overview totals reconcile.
            let payload_sum: usize = (0..3).map(|id| object(6, id).payload.len()).sum();
            assert_eq!(track.ingested_bytes, payload_sum as u64);
            assert!(
                track.fanout_stream_objects >= 1,
                "fanout_stream_objects should be non-zero after stream fanout"
            );
            assert!(track.queued_fanout_objects >= 1);
            // The top-level aggregate must mirror the per-track value.
            // /stats and the admin overview reconcile through the same
            // byte basis, so any drift here means the admin overview
            // shows zero queued fanout totals even when traffic is flowing.
            assert_eq!(
                snapshot.queued_fanout_objects, track.queued_fanout_objects,
                "top-level queued_fanout_objects must equal the sum of \
                 per-track counters"
            );
            assert_eq!(snapshot.subscriber_queue_dropped_delta, 0);
            assert_eq!(snapshot.subscriber_queue_dropped_non_delta, 0);
            assert_eq!(snapshot.slow_subscriber_disconnects, 0);
            // Slow-subscriber deltas in `signaling::RelayStatsWindow` rely
            // on this being a cumulative counter — a quiet snapshot
            // should NOT collapse the field back to zero, since the
            // previous tick's value carries forward as a baseline.
            assert_eq!(track.slow_subscribers, 0, "no slow events yet");

            assert_eq!(
                snapshot.subscriber_stats.len(),
                1,
                "subscriber_stats must contain one entry for the active \
                 subscription; otherwise admin viewers / queued / slow fields \
                 stay at zero"
            );
            let subscriber = &snapshot.subscriber_stats[0];
            assert_eq!(subscriber.namespace, track.namespace);
            assert_eq!(subscriber.track, track.track);
            assert!(
                !subscriber.closed,
                "active subscriber must report closed=false"
            );
            assert!(
                subscriber.total_queued_objects >= 1,
                "total_queued_objects should reflect the 3 objects fanned out"
            );
            assert_eq!(subscriber.slow_events, 0);
            assert_eq!(subscriber.dropped_delta, 0);
            assert_eq!(subscriber.dropped_non_delta, 0);

            // Tear down cleanly.
            let _ = subscribe_send.reset(VarInt::from_u32(1));
            subscribe_recv.stop(VarInt::from_u32(1));
            client.close(VarInt::from_u32(0), b"complete");
            let _ = handler.await.unwrap();
        })
        .await
        .unwrap();
    }

    /// When a subscriber can't keep up with the publisher (the broadcast
    /// drops the listener due to byte-budget overflow or because the
    /// delivery channel is closed), the slow / dropped accounting must
    /// STILL be reachable from the snapshot — but the listener itself
    /// must be removed so its `Subscription` can wind down. Otherwise
    /// `events.recv()` parks forever, `active_subscribers` never drops,
    /// and the subscription slot / publisher stream resources leak.
    ///
    /// Before this fix the listener was retained on `track.listeners`
    /// with `closed = true` but no termination event was emitted, so the
    /// subscribe task waited on `events.recv()` indefinitely. The new
    /// design drops the listener on the slow event, which releases the
    /// relay-side `mpsc::Sender` and lets the receiver return `None`.
    /// The historical accounting lives on `Registry::cumulative` (and
    /// its per-track projection in `TrackCounters`) and survives
    /// listener removal AND track eviction.
    #[test]
    fn slow_subscriber_counters_survive_in_snapshot_when_listener_is_marked_closed() {
        let mut registry = storage::Registry::default();
        let owner = uuid::Uuid::new_v4();
        let key = key();
        registry.test_publish(key.clone(), owner);

        // Register a listener whose delivery channel is already closed —
        // every ingest will fail at `try_send`, hitting the channel-error
        // branch and dropping the listener.
        let (sender, _receiver) = mpsc::channel::<Event>(8);
        drop(_receiver);
        registry.test_add_listener(&key, sender, uuid::Uuid::new_v4(), 7);

        let mut stored_obj = object(3, 1);
        stored_obj.priority = 200; // > 128 ⇒ delta priority bucket
        let stored = Arc::new(Stored {
            object: stored_obj,
            header: Some(wire::SubgroupHeader {
                track_alias: 2,
                group_id: 3,
                subgroup_id: wire::SubgroupIdMode::Explicit(7),
                priority: Some(200),
                properties: true,
                end_of_group: false,
                first_object: true,
            }),
            datagram: None,
            first: true,
            received: std::time::Instant::now(),
        });
        registry.ingest(&key, owner, stored).unwrap();

        // The listener must be gone from the track — its mpsc::Sender is
        // released, so the subscriber's `events.recv()` returns `None`
        // and the subscribe task ends. Retaining it would leak the
        // subscription slot and pin `active_subscribers` above the
        // configured limit.
        assert_eq!(
            registry.test_listener_count(&key),
            0,
            "slow listener must be removed from the track so its \
             subscription can wind down"
        );
        assert_eq!(
            registry.subscriber_stats().len(),
            0,
            "subscriber_stats reflects only live listeners; closed \
             listeners are dropped immediately to release the relay-side \
             mpsc::Sender"
        );

        // The historical accounting is preserved on the per-track
        // projection AND on the process-wide cumulative. The latter
        // is the source of truth for the top-level
        // `RelayStatsResponse.queued_fanout_objects` /
        // `subscriber_queue_dropped_*` / `slow_subscribers` /
        // `slow_subscriber_disconnects` fields and MUST survive track
        // eviction — see the next assertion.
        let track_stats = registry.track_stats();
        assert_eq!(track_stats.len(), 1);
        // `slow_subscribers` is cumulative on purpose — the signaling
        // pressure controller subtracts the previous tick's value to
        // detect sustained pressure, so emitting an instantaneous count
        // here would collapse to zero on every quiet snapshot.
        assert_eq!(
            track_stats[0].slow_subscribers, 1,
            "track slow_subscribers must be cumulative (sum of slow_events)"
        );
        assert_eq!(track_stats[0].subscriber_queue_dropped_delta, 1);

        let sums = registry.test_cumulative();
        assert_eq!(
            sums.slow_subscribers, 1,
            "top-level slow_subscribers must be bumped in tandem with the \
             per-track counter, not derived from live listeners"
        );
        assert_eq!(
            sums.slow_subscriber_disconnects, 1,
            "top-level slow_subscriber_disconnects records the unique \
             closed transition on the listener"
        );
        // Round 5: a relay-initiated listener removal must also advance
        // the top-level `dropped_subscribers` counter — otherwise the
        // web demo's `断开的观看者` column stays at 0 even when the
        // relay has been actively shedding slow subscribers.
        assert_eq!(
            sums.dropped_subscribers, 1,
            "dropped_subscribers must be bumped in lockstep with the \
             slow-drop branch in Registry::ingest"
        );
        assert_eq!(sums.queued_fanout_objects, 0);
        assert_eq!(sums.subscriber_queue_dropped_delta, 1);

        // Issue 2: evictions must not erase the cumulative counter.
        // The per-track `TrackCounters` is dropped with the track, but
        // the registry-level `cumulative` is independent of the track's
        // lifetime. A slow event bumped on a track that later gets
        // evicted (e.g. when `MAX_TRACKS` is reached and a different
        // unused track is reclaimed) must still be reported in the
        // top-level /stats response — otherwise the signaling pressure
        // controller's `RelayStatsWindow` delta collapses to zero and
        // the admin overview's slow_viewers column appears empty.
        registry.test_remove_track(&key);

        // Per-track view: gone (the track was evicted).
        assert_eq!(registry.track_stats().len(), 0);
        // Process-wide view: unchanged. This is the contract the wire
        // promises — `slow_subscribers` / `slow_subscriber_disconnects`
        // / `dropped_subscribers` / `subscriber_queue_dropped_*` /
        // `queued_fanout_objects` are documented as monotonic from
        // relay start.
        let sums_after_evict = registry.test_cumulative();
        assert_eq!(
            sums_after_evict.slow_subscribers, 1,
            "top-level slow_subscribers must survive the eviction of the \
             originating track"
        );
        assert_eq!(sums_after_evict.slow_subscriber_disconnects, 1);
        assert_eq!(
            sums_after_evict.dropped_subscribers, 1,
            "top-level dropped_subscribers must survive the eviction of \
             the originating track"
        );
        assert_eq!(sums_after_evict.subscriber_queue_dropped_delta, 1);
    }

    /// Issue 3: `subscriber_stats.queued_bytes` is the field the
    /// signaling `relay_track_pressure` reads and compares against
    /// 262_144 / 786_432 byte thresholds. It MUST report payload bytes
    /// only — NOT the cache-budget `Stored::bytes()` value, which folds
    /// in properties, the 256-byte fixed overhead, and a 2× multiplier
    /// for datagrams. Reporting the over-counted value here would trip
    /// the Congested threshold prematurely for any subscriber receiving
    /// small payloads (e.g. datagrams) and silently corrupt the
    /// pressure adaptation signal.
    #[test]
    fn subscriber_stats_queued_bytes_uses_payload_basis_not_cache_budget() {
        let mut registry = storage::Registry::default();
        let owner = uuid::Uuid::new_v4();
        let key = key();
        registry.test_publish(key.clone(), owner);

        // A live listener with room to receive the full object.
        let (sender, mut receiver) = mpsc::channel::<Event>(64);
        let session = uuid::Uuid::new_v4();
        let request = 5;
        registry.test_add_listener(&key, sender, session, request);

        // Build an object with a measurable payload + a property so the
        // cache-basis (`Stored::bytes()`) is meaningfully larger than
        // the payload basis. The signaling threshold is in payload
        // bytes, so the snapshot MUST report the payload basis only.
        const PAYLOAD_LEN: usize = 1024;
        let mut obj = object(4, 0);
        obj.priority = 200; // delta bucket so cached FFI priorities match
        obj.payload = vec![0xAB; PAYLOAD_LEN];
        obj.properties.push(Property {
            kind: 0x0E, // delivery timeout
            value: PropertyValue::VarInt(60),
        });
        let stored = Arc::new(Stored {
            object: obj,
            header: Some(wire::SubgroupHeader {
                track_alias: 2,
                group_id: 4,
                subgroup_id: wire::SubgroupIdMode::Explicit(7),
                priority: Some(200),
                properties: true,
                end_of_group: false,
                first_object: true,
            }),
            datagram: None,
            first: true,
            received: std::time::Instant::now(),
        });
        registry.ingest(&key, owner, stored.clone()).unwrap();

        // The listener is live and the object was successfully fanned
        // out — its `queued_payload_bytes` should be exactly the
        // payload length, and `subscriber_stats.queued_bytes` should
        // reflect that, NOT the cache-budget over-counted value.
        let stats = registry.subscriber_stats();
        assert_eq!(stats.len(), 1);
        let subscriber = &stats[0];
        assert_eq!(
            subscriber.queued_bytes, PAYLOAD_LEN as u64,
            "subscriber_stats.queued_bytes must use the payload-only \
             basis — signaling compares this against 262_144/786_432 \
             byte pressure thresholds"
        );

        // Drop the queued event (simulates the consumer processing it
        // off the channel). The Queued::drop must decrement both
        // queued_bytes (cache basis) and queued_payload_bytes
        // (signaling basis) — leaving `subscriber.queued_bytes` back
        // at zero and confirming the two atomics stay in lockstep.
        let event = receiver.try_recv().expect("event enqueued");
        drop(event);
        let stats_after = registry.subscriber_stats();
        assert_eq!(
            stats_after[0].queued_bytes, 0,
            "Queued::drop must roll back both the cache-budget and the \
             payload-only depth atomics"
        );
    }
}
