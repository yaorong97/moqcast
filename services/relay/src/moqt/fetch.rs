use super::{
    control::reject,
    storage::{FetchSnapshot, Key, PlannedRecord},
    MoqtRelayState, Session, TrackError, IO_TIMEOUT,
};
use moqcast_transport::moqt::{
    self as wire, group_order, parameter, protocol as p, request_error, stream_error,
};
use std::{
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::sync::OwnedSemaphorePermit;
use wtransport::{
    stream::{RecvStream, SendStream},
    VarInt,
};

pub(super) async fn fetch_request(
    session: Arc<Session>,
    mut send: SendStream,
    recv: RecvStream,
    fetch: p::Fetch,
) -> anyhow::Result<()> {
    let Some(_permit) = FetchPermit::new(session.clone()) else {
        return reject(
            &mut send,
            request_error::INTERNAL_ERROR,
            "FETCH concurrency limit",
        )
        .await;
    };
    let key = Key {
        namespace: fetch.namespace.clone(),
        track: fetch.track.clone(),
    };
    let largest = session.largest_location(&key)?;
    let filter = location_filter(&fetch.parameters).unwrap_or(&p::LocationFilter::None);
    let (start, end) = match filter.resolve(largest, true) {
        Ok(v) => v,
        Err(_) => {
            return reject(
                &mut send,
                request_error::INVALID_RANGE,
                "invalid FETCH range",
            )
            .await
        }
    };
    let end = end.unwrap_or(largest.unwrap_or_default());
    if !session.authorize(&key, false) {
        return reject(
            &mut send,
            request_error::UNAUTHORIZED,
            "FETCH not authorized",
        )
        .await;
    }
    let Ok(_global_slot) = session.state.fetch_slots.clone().try_acquire_owned() else {
        return reject(
            &mut send,
            request_error::INTERNAL_ERROR,
            "relay FETCH capacity exhausted",
        )
        .await;
    };
    let snapshot = match session.fetch_snapshot(&key, start, end) {
        Ok(snapshot) => snapshot,
        Err(TrackError::Rejected(code)) => {
            return reject(&mut send, code, "FETCH range unavailable").await
        }
        Err(TrackError::State(error)) => return Err(error.into()),
    };
    let response = fetch_response(&snapshot, start, end)?;
    transfer_fetch(&session, send, recv, &fetch, snapshot, response).await
}

fn location_filter(params: &[p::Parameter]) -> Option<&p::LocationFilter> {
    params.iter().find_map(|p| match (p.kind, &p.value) {
        (parameter::LOCATION_FILTER, p::ParameterValue::LocationFilter(filter)) => Some(filter),
        _ => None,
    })
}

fn group_order(params: &[p::Parameter]) -> Option<u8> {
    params.iter().find_map(|p| match (p.kind, &p.value) {
        (parameter::GROUP_ORDER, p::ParameterValue::Uint8(order)) => Some(*order),
        _ => None,
    })
}

fn subscriber_priority(params: &[p::Parameter]) -> Option<u8> {
    params.iter().find_map(|p| match (p.kind, &p.value) {
        (parameter::SUBSCRIBER_PRIORITY, p::ParameterValue::Uint8(priority)) => Some(*priority),
        _ => None,
    })
}

fn fetch_response(
    snapshot: &FetchSnapshot,
    start: wire::Location,
    end: wire::Location,
) -> wire::Result<Vec<u8>> {
    p::encode_fetch_ok(&p::FetchOk {
        parameters: snapshot
            .track
            .largest
            .filter(|l| *l >= start && *l <= end)
            .map(|l| {
                vec![p::Parameter {
                    kind: parameter::LARGEST_OBJECT,
                    value: p::ParameterValue::Location(l),
                }]
            })
            .unwrap_or_default(),
        track_properties: snapshot.track.properties.clone(),
    })
}

async fn transfer_fetch(
    session: &Session,
    mut send: SendStream,
    mut recv: RecvStream,
    fetch: &p::Fetch,
    snapshot: FetchSnapshot,
    response: Vec<u8>,
) -> anyhow::Result<()> {
    let order = group_order(fetch.parameters()).unwrap_or(group_order::ASCENDING);
    let priority =
        subscriber_priority(fetch.parameters()).unwrap_or(wire::priority::DEFAULT_SUBSCRIBER);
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
                order == group_order::DESCENDING,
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
            let _ = output.reset(VarInt::from_u32(stream_error::CANCELLED));
        }
        let _ = send.reset(VarInt::from_u32(stream_error::CANCELLED));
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
        if session.fetches.fetch_add(1, Ordering::Relaxed) >= limit {
            session.fetches.fetch_sub(1, Ordering::Relaxed);
            None
        } else {
            Some(Self(session))
        }
    }
}
impl Drop for FetchPermit {
    fn drop(&mut self) {
        self.0.fetches.fetch_sub(1, Ordering::Relaxed);
    }
}

// Error responses also wait for stream credit, but hold no global FETCH permit.
pub(super) const MAX_FILL_TASKS_PER_SUBSCRIPTION: usize = 8;

pub(super) enum FillAdmission {
    Accepted,
    AtCapacity,
}

pub(super) struct FillContext {
    pub largest: Option<wire::Location>,
    pub generation: uuid::Uuid,
    pub filter: Option<p::LocationFilter>,
    pub group_order: u8,
    pub priority: u8,
    pub opened: Arc<AtomicU64>,
}

// Aborting the subscription task must RESET its unfinished fill streams.
struct FillStream {
    stream: SendStream,
    complete: bool,
}
impl Drop for FillStream {
    fn drop(&mut self) {
        if !self.complete {
            let _ = self.stream.reset(VarInt::from_u32(stream_error::CANCELLED));
        }
    }
}

pub(super) fn spawn_fill(
    tasks: &mut tokio::task::JoinSet<()>,
    session: Arc<Session>,
    key: &Key,
    parameters: &[p::Parameter],
    id: u64,
    paused: bool,
    context: FillContext,
) -> anyhow::Result<FillAdmission> {
    let Some(fill) = parameters.iter().find_map(|p| match &p.value {
        p::ParameterValue::Parameters(v) if p.kind == parameter::FILL_PARAMETERS => Some(v),
        _ => None,
    }) else {
        return Ok(FillAdmission::Accepted);
    };
    if paused {
        return Ok(FillAdmission::Accepted);
    }
    let Some(range) = fill_range(fill, &context).transpose() else {
        return Ok(FillAdmission::Accepted);
    };
    // Completed tasks remain in the set until joined. Never wait for a slot
    // here, since the subscription must continue forwarding live objects.
    while tasks.try_join_next().is_some() {}
    if tasks.len() >= MAX_FILL_TASKS_PER_SUBSCRIPTION {
        return Ok(FillAdmission::AtCapacity);
    }
    let prepared =
        range.and_then(|(start, end)| prepare_fill(&session, key, start, end, context.generation));
    let prepared = match prepared {
        Ok(prepared) => Ok(prepared),
        Err(TrackError::Rejected(code)) => Err(code),
        Err(TrackError::State(error)) => return Err(error.into()),
    };
    let descending = group_order(fill).unwrap_or(context.group_order) == group_order::DESCENDING;
    let priority = subscriber_priority(fill).unwrap_or(context.priority);
    let timeout = fill_timeout(fill);
    tasks.spawn(async move {
        let result = tokio::time::timeout(timeout, async {
            let mut output = FillStream {
                stream: session.connection.open_uni().await?.await?,
                complete: false,
            };
            context.opened.fetch_add(1, Ordering::Relaxed);
            output.stream.set_priority(255 - i32::from(priority));
            if let Ok((snapshot, _slot)) = prepared {
                send_fetch(&mut output.stream, id, snapshot, descending, &session.state).await?;
            } else {
                let header = wire::FetchWriter::new(
                    id,
                    wire::GroupOrder::Ascending,
                    wire::Limits::default(),
                );
                output.stream.write_all(header.header_bytes()).await?;
                let _ = output
                    .stream
                    .reset(VarInt::from_u32(stream_error::INTERNAL_ERROR));
            }
            output.complete = true;
            Ok::<_, anyhow::Error>(())
        })
        .await;
        match result {
            Ok(Ok(())) => {}
            Ok(Err(error)) => tracing::debug!(request_id = id, %error, "FILL failed"),
            Err(_) => tracing::debug!(request_id = id, ?timeout, "FILL timed out"),
        }
    });
    Ok(FillAdmission::Accepted)
}

fn fill_range(
    fill: &[p::Parameter],
    context: &FillContext,
) -> Result<Option<(wire::Location, wire::Location)>, TrackError> {
    let Some(largest) = context.largest else {
        return Ok(None);
    };
    let filter = location_filter(fill)
        .or(context.filter.as_ref())
        .unwrap_or(&p::LocationFilter::None);
    // Empty fills open no stream, including an inherited NextObject filter.
    if let Ok((start, end)) = filter.resolve(Some(largest), false) {
        if start > end.unwrap_or(largest).min(largest) {
            return Ok(None);
        }
    }
    let (start, end) = filter
        .resolve(Some(largest), true)
        .map_err(|_| TrackError::Rejected(request_error::INVALID_RANGE))?;
    let end = end.unwrap_or(largest).min(largest);
    Ok((start <= end).then_some((start, end)))
}

fn prepare_fill(
    session: &Session,
    key: &Key,
    start: wire::Location,
    end: wire::Location,
    generation: uuid::Uuid,
) -> Result<(FetchSnapshot, OwnedSemaphorePermit), TrackError> {
    // Reserve capacity before scanning the cache and hold it through the transfer.
    let slot = session
        .state
        .fetch_slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| TrackError::Rejected(request_error::INTERNAL_ERROR))?;
    let snapshot = session.fetch_snapshot(key, start, end)?;
    if snapshot.track.generation != generation {
        return Err(TrackError::Rejected(request_error::DOES_NOT_EXIST));
    }
    Ok((snapshot, slot))
}

fn fill_timeout(fill: &[p::Parameter]) -> Duration {
    fill.iter()
        .find_map(|p| match (p.kind, &p.value) {
            (parameter::FILL_TIMEOUT, p::ParameterValue::VarInt(v)) if *v > 0 => {
                Some(Duration::from_millis(*v))
            }
            _ => None,
        })
        .unwrap_or(IO_TIMEOUT)
        .min(IO_TIMEOUT)
}

async fn send_fetch(
    output: &mut SendStream,
    id: u64,
    snapshot: FetchSnapshot,
    descending: bool,
    state: &MoqtRelayState,
) -> anyhow::Result<()> {
    let order = if descending {
        wire::GroupOrder::Descending
    } else {
        wire::GroupOrder::Ascending
    };
    let mut writer = wire::FetchWriter::new(id, order, wire::Limits::default());
    output.write_all(writer.header_bytes()).await?;
    for plan in snapshot.plan(descending) {
        match plan {
            PlannedRecord::Object(index) => {
                let object = &snapshot.objects[index].object;
                let mut chunks = writer.write_object_chunks(object)?;
                tokio::time::timeout(
                    IO_TIMEOUT,
                    output.quic_stream_mut().write_all_chunks(&mut chunks),
                )
                .await??;
                let mut stats = state.counters();
                stats.replay_objects += 1;
                stats.replay_bytes += object.payload.len() as u64;
            }
            PlannedRecord::End(record) => {
                let mut bytes = Vec::new();
                writer.write_record(&record, &mut bytes)?;
                output.write_all(&bytes).await?;
            }
            PlannedRecord::Range { kind, location } => {
                let record = wire::FetchRecord::EndOfRange { kind, location };
                let mut bytes = Vec::new();
                writer.write_record(&record, &mut bytes)?;
                tokio::time::timeout(IO_TIMEOUT, output.write_all(&bytes)).await??;
            }
        }
    }
    tokio::time::timeout(IO_TIMEOUT, output.finish()).await??;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::fetch_request;
    use crate::moqt::{
        tests::support::{connect_loopback, key, loopback_endpoints, stored, test_session},
        MoqtRelayState,
    };
    use moqcast_transport::moqt::protocol as p;
    use std::{sync::Arc, time::Duration};

    #[tokio::test]
    async fn fetch_cancel_during_open_uni_releases_global_slot() {
        let (se, mut client_config) = loopback_endpoints();
        let mut transport = wtransport::config::QuicTransportConfig::default();
        transport.max_concurrent_uni_streams(3u32.into());
        client_config
            .quic_config_mut()
            .transport_config(Arc::new(transport));
        let ce = wtransport::Endpoint::client(client_config).unwrap();
        let (server, client) = connect_loopback(&se, &ce).await;
        let mut occupied_streams = Vec::new();
        for _ in 0..2 {
            let mut occupied = server.open_uni().await.unwrap().await.unwrap();
            occupied.write_all(b"hold").await.unwrap();
            occupied_streams.push(occupied);
        }
        let state = Arc::new(MoqtRelayState::default());
        let key = key();
        let owner = uuid::Uuid::new_v4();
        {
            let mut reg = state.inner.lock().unwrap();
            reg.test_publish(key.clone(), owner);
            reg.ingest(&key, owner, stored(1, 0)).unwrap();
        }
        let session = test_session(server.clone(), state.clone());
        let (mut client_send, client_recv) = client.open_bi().await.unwrap().await.unwrap();
        client_send.write_all(b"start").await.unwrap();
        let (send, mut recv) = server.accept_bi().await.unwrap();
        let mut start = [0; 5];
        recv.read_exact(&mut start).await.unwrap();
        let fetch = p::Fetch {
            request_id: 0,
            namespace: key.namespace,
            track: key.track,
            parameters: vec![],
        };
        let task = tokio::spawn(fetch_request(session, send, recv, fetch));
        tokio::time::timeout(Duration::from_secs(2), async {
            while state.fetch_slots.available_permits() == 8 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        client_recv.stop(1u32.into());
        client_send.reset(1u32.into()).unwrap();
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(state.fetch_slots.available_permits(), 8);
    }
}
