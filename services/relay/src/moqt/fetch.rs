use super::{
    control::reject,
    storage::{FetchSnapshot, Key, PlannedRecord},
    MoqtRelayState, Session, TrackError, IO_TIMEOUT,
};
use moqcast_transport::moqt::{
    self as wire, group_order, parameter, protocol as p, request_error, stream_error,
};
use std::{sync::Arc, time::Duration};
use wtransport::{
    stream::{RecvStream, SendStream},
    VarInt,
};

pub(super) async fn fetch_request(
    session: Arc<Session>,
    mut send: SendStream,
    mut recv: RecvStream,
    fetch: p::Fetch,
) -> anyhow::Result<()> {
    let _permit = match FetchPermit::new(session.clone()) {
        Some(p) => p,
        None => {
            return reject(
                &mut send,
                request_error::INTERNAL_ERROR,
                "FETCH concurrency limit",
            )
            .await
        }
    };
    let key = Key {
        namespace: fetch.namespace.clone(),
        track: fetch.track.clone(),
    };
    let largest = session.largest_location(&key)?;
    let filter = fetch
        .parameters
        .iter()
        .find_map(|p| match &p.value {
            p::ParameterValue::LocationFilter(f) if p.kind == parameter::LOCATION_FILTER => Some(f),
            _ => None,
        })
        .cloned()
        .unwrap_or(p::LocationFilter::None);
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
    let _global_slot = match session.state.fetch_slots.clone().try_acquire_owned() {
        Ok(slot) => slot,
        Err(_) => {
            return reject(
                &mut send,
                request_error::INTERNAL_ERROR,
                "relay FETCH capacity exhausted",
            )
            .await
        }
    };
    let snapshot = match session.fetch_snapshot(&key, start, end) {
        Ok(snapshot) => snapshot,
        Err(TrackError::Rejected(code)) => {
            return reject(&mut send, code, "FETCH range unavailable").await
        }
        Err(TrackError::State(error)) => return Err(error.into()),
    };
    let order = fetch
        .parameters()
        .iter()
        .find_map(|p| {
            if p.kind == parameter::GROUP_ORDER {
                if let p::ParameterValue::Uint8(v) = p.value {
                    Some(v)
                } else {
                    None
                }
            } else {
                None
            }
        })
        .unwrap_or(group_order::ASCENDING);
    let priority = fetch
        .parameters()
        .iter()
        .find_map(|p| {
            if let (parameter::SUBSCRIBER_PRIORITY, p::ParameterValue::Uint8(v)) =
                (p.kind, &p.value)
            {
                Some(*v)
            } else {
                None
            }
        })
        .unwrap_or(wire::priority::DEFAULT_SUBSCRIBER);
    let response = p::encode_fetch_ok(&p::FetchOk {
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
pub(super) struct FillContext {
    pub largest: Option<wire::Location>,
    pub generation: uuid::Uuid,
    pub filter: Option<p::LocationFilter>,
    pub group_order: u8,
    pub priority: u8,
    pub opened: Arc<std::sync::atomic::AtomicU64>,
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
    tasks: &mut tokio::task::JoinSet<anyhow::Result<()>>,
    session: Arc<Session>,
    key: &Key,
    parameters: &[p::Parameter],
    id: u64,
    paused: bool,
    context: FillContext,
) -> anyhow::Result<()> {
    let Some(fill) = parameters.iter().find_map(|p| match &p.value {
        p::ParameterValue::Parameters(v) if p.kind == parameter::FILL_PARAMETERS => Some(v),
        _ => None,
    }) else {
        return Ok(());
    };
    if paused {
        return Ok(());
    }
    let Some(largest) = context.largest else {
        return Ok(());
    };
    let filter = fill
        .iter()
        .find_map(|p| match &p.value {
            p::ParameterValue::LocationFilter(f) if p.kind == parameter::LOCATION_FILTER => {
                Some(f.clone())
            }
            _ => None,
        })
        .or(context.filter)
        .unwrap_or(p::LocationFilter::None);
    // Empty fills open no stream, including an inherited NextObject filter.
    if let Ok((start, end)) = filter.resolve(Some(largest), false) {
        if start > end.unwrap_or(largest).min(largest) {
            return Ok(());
        }
    }
    let snapshot = match filter.resolve(Some(largest), true) {
        Ok((start, end)) => {
            let end = end.unwrap_or(largest).min(largest);
            if start > end {
                return Ok(());
            }
            match session.fetch_snapshot(key, start, end) {
                Ok(snapshot) if snapshot.track.generation == context.generation => Ok(snapshot),
                Ok(_) => Err(request_error::DOES_NOT_EXIST),
                Err(TrackError::Rejected(code)) => Err(code),
                Err(TrackError::State(error)) => return Err(error.into()),
            }
        }
        Err(_) => Err(request_error::INVALID_RANGE),
    };
    let descending = fill
        .iter()
        .find_map(|p| match (p.kind, &p.value) {
            (parameter::GROUP_ORDER, p::ParameterValue::Uint8(v)) => Some(*v),
            _ => None,
        })
        .unwrap_or(context.group_order)
        == group_order::DESCENDING;
    let priority = fill
        .iter()
        .find_map(|p| match (p.kind, &p.value) {
            (parameter::SUBSCRIBER_PRIORITY, p::ParameterValue::Uint8(v)) => Some(*v),
            _ => None,
        })
        .unwrap_or(context.priority);
    let timeout = fill
        .iter()
        .find_map(|p| match (p.kind, &p.value) {
            (parameter::FILL_TIMEOUT, p::ParameterValue::VarInt(v)) if *v > 0 => {
                Some(Duration::from_millis(*v))
            }
            _ => None,
        })
        .unwrap_or(IO_TIMEOUT)
        .min(IO_TIMEOUT);
    let slot = session.state.fetch_slots.clone().try_acquire_owned();
    tasks.spawn(async move {
        tokio::time::timeout(timeout, async {
            let mut output = FillStream {
                stream: session.connection.open_uni().await?.await?,
                complete: false,
            };
            context
                .opened
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            output.stream.set_priority(255 - i32::from(priority));
            if let (Ok(_slot), Ok(snapshot)) = (slot, snapshot) {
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
        .await??;
        Ok(())
    });
    Ok(())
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
