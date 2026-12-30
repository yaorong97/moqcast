//! Persistent readers keep partial control messages and media records across
//! cancellations of Subscriber::next_event.
use super::{protocol, read_control_message, standard, SubscriberEvent, MAX_RECEIVE_STREAMS};
use anyhow::Result;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{Arc, Mutex, MutexGuard},
};
use tokio::{sync::mpsc, task::JoinSet};
use wtransport::{error::StreamReadError, stream::RecvStream, Connection};

pub(super) enum Received {
    Event(SubscriberEvent),
    FetchObject {
        request_id: u64,
        object: standard::Object,
    },
    StreamFinished {
        alias: u64,
        event: Option<SubscriberEvent>,
    },
    Done {
        alias: u64,
        done: protocol::PublishDone,
    },
    FetchFinished {
        request_id: u64,
        reset: Option<u64>,
    },
    Error(anyhow::Error),
}

#[derive(Default)]
pub(super) struct Routes {
    pub(super) aliases: Mutex<HashSet<u64>>,
    fetches: Mutex<FetchRoutes>,
}

#[derive(Default)]
struct FetchRoutes {
    orders: HashMap<u64, standard::GroupOrder>,
    // A cancelled request may already have a response stream in flight.
    cancelled: VecDeque<u64>,
}

fn lock_routing<'a, T>(state: &'a Mutex<T>, name: &str) -> Result<MutexGuard<'a, T>> {
    state
        .lock()
        .map_err(|_| anyhow::anyhow!("subscriber {name} lock is poisoned"))
}

impl Routes {
    pub(super) fn add_alias(&self, alias: u64) -> Result<()> {
        anyhow::ensure!(
            lock_routing(&self.aliases, "track alias")?.insert(alias),
            "duplicate track alias"
        );
        Ok(())
    }

    fn contains_alias(&self, alias: u64) -> Result<bool> {
        Ok(lock_routing(&self.aliases, "track alias")?.contains(&alias))
    }

    pub(super) fn register_fetch(
        &self,
        id: u64,
        order: standard::GroupOrder,
    ) -> Result<FetchRegistration<'_>> {
        lock_routing(&self.fetches, "FETCH routing")?
            .orders
            .insert(id, order);
        Ok(FetchRegistration {
            routes: self,
            request_id: Some(id),
        })
    }

    fn take_fetch(&self, id: u64) -> Result<Option<standard::GroupOrder>> {
        let mut routes = lock_routing(&self.fetches, "FETCH routing")?;
        if let Some(order) = routes.orders.remove(&id) {
            return Ok(Some(order));
        }
        if let Some(index) = routes
            .cancelled
            .iter()
            .position(|&cancelled| cancelled == id)
        {
            routes.cancelled.remove(index);
            return Ok(None);
        }
        anyhow::bail!("unknown FETCH request")
    }
}

// A response can race the data stream. Reserve the route before writing the
// request and roll it back on failure, timeout or cancellation.
pub(super) struct FetchRegistration<'a> {
    routes: &'a Routes,
    request_id: Option<u64>,
}

impl FetchRegistration<'_> {
    pub(super) fn commit(mut self) {
        self.request_id = None;
    }
}

impl Drop for FetchRegistration<'_> {
    fn drop(&mut self) {
        if let Some(id) = self.request_id {
            if let Ok(mut routes) = self.routes.fetches.lock() {
                if routes.orders.remove(&id).is_some() {
                    if routes.cancelled.len() == MAX_RECEIVE_STREAMS {
                        routes.cancelled.pop_front();
                    }
                    routes.cancelled.push_back(id);
                }
            }
        }
    }
}

pub(super) async fn subscription(
    mut response: RecvStream,
    alias: u64,
    sender: mpsc::Sender<Received>,
) {
    let result = async {
        loop {
            let message = read_control_message(&mut response).await?;
            if protocol::decode_control_type(&message)? == protocol::PUBLISH_STATE_NOTIFY {
                protocol::decode_publish_state_notify(&message)?;
                continue;
            }
            let done = protocol::decode_publish_done(&message)?;
            if sender.send(Received::Done { alias, done }).await.is_err() {
                return Ok(());
            }
            // Keep the receive half through FIN to avoid sending STOP_SENDING.
            anyhow::ensure!(
                response.read(&mut [0]).await?.is_none(),
                "bytes after PUBLISH_DONE"
            );
            return Ok(());
        }
    }
    .await;
    if let Err(error) = result {
        let _ = sender.send(Received::Error(error)).await;
    }
}

pub(super) async fn streams(
    connection: Connection,
    routes: Arc<Routes>,
    sender: mpsc::Sender<Received>,
) {
    let mut readers = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            _ = connection.closed() => break,
            _ = sender.closed() => break,
            _ = readers.join_next(), if !readers.is_empty() => {},
            accepted = connection.accept_uni(), if readers.len() < MAX_RECEIVE_STREAMS => {
                let Ok(stream) = accepted else { break };
                let sender = sender.clone();
                let routes = Arc::clone(&routes);
                readers.spawn(async move {
                    if let Err(error) = receive_stream(stream, &routes, &sender).await {
                        let _ = sender.send(Received::Error(error)).await;
                    }
                });
            }
        }
    }
    readers.shutdown().await;
}

enum Decoder {
    Subgroup {
        reader: standard::SubgroupReader,
        identity: Option<(u64, u64)>,
    },
    Fetch {
        reader: standard::FetchReader,
        request_id: u64,
    },
}

// Retain the prefix in the read buffer until both varints are complete.
// The selected reader also consumes the prefix.
fn fetch_request_id(input: &[u8]) -> standard::Result<Option<u64>> {
    let (kind, length) = standard::decode_varint(input)?;
    if kind != standard::FETCH_STREAM_TYPE {
        return Ok(None);
    }
    Ok(Some(standard::decode_varint(&input[length..])?.0))
}

impl Decoder {
    async fn push(
        &mut self,
        input: &[u8],
        routes: &Routes,
        sender: &mpsc::Sender<Received>,
    ) -> Result<()> {
        match self {
            Self::Subgroup { reader, identity } => {
                let needs_alias_check = reader.header().is_none();
                let objects = reader.push(input)?;
                let Some(header) = reader.header() else {
                    return Ok(());
                };
                if needs_alias_check {
                    anyhow::ensure!(
                        routes.contains_alias(header.track_alias)?,
                        "unknown track alias"
                    );
                }
                if identity.is_none() {
                    let subgroup = match header.subgroup_id {
                        standard::SubgroupIdMode::Zero => Some(0),
                        standard::SubgroupIdMode::Explicit(id) => Some(id),
                        standard::SubgroupIdMode::FirstObject => {
                            objects.first().and_then(|o| o.subgroup_id)
                        }
                    };
                    *identity = subgroup.map(|id| (header.group_id, id));
                }
                for object in objects {
                    send_object(sender, header.track_alias, object).await?;
                }
            }
            Self::Fetch { reader, request_id } => {
                for record in reader.push(input)? {
                    if let standard::FetchRecord::Object(object) = record {
                        sender
                            .send(Received::FetchObject {
                                request_id: *request_id,
                                object,
                            })
                            .await
                            .map_err(|_| anyhow::anyhow!("subscriber receiver closed"))?;
                    }
                }
            }
        }
        Ok(())
    }

    fn finish(self, reset: Option<u64>) -> Result<Received> {
        match self {
            Self::Subgroup {
                mut reader,
                identity,
            } => {
                let alias = reader
                    .header()
                    .ok_or_else(|| anyhow::anyhow!("subgroup ended before header"))?
                    .track_alias;
                if reset.is_none() {
                    reader.finish()?;
                }
                let event = identity.map(|(group_id, subgroup_id)| match reset {
                    Some(error_code) => SubscriberEvent::SubgroupReset {
                        track_alias: alias,
                        group_id,
                        subgroup_id,
                        error_code,
                    },
                    None => SubscriberEvent::SubgroupFin {
                        track_alias: alias,
                        group_id,
                        subgroup_id,
                    },
                });
                Ok(Received::StreamFinished { alias, event })
            }
            Self::Fetch {
                mut reader,
                request_id,
            } => {
                if reset.is_none() {
                    reader.finish()?;
                }
                Ok(Received::FetchFinished { request_id, reset })
            }
        }
    }
}

async fn send_object(
    sender: &mpsc::Sender<Received>,
    track_alias: u64,
    object: standard::Object,
) -> Result<()> {
    sender
        .send(Received::Event(SubscriberEvent::Object {
            track_alias,
            object,
        }))
        .await
        .map_err(|_| anyhow::anyhow!("subscriber receiver closed"))
}

async fn receive_stream(
    mut stream: RecvStream,
    routes: &Routes,
    sender: &mpsc::Sender<Received>,
) -> Result<()> {
    let mut buffer = [0; 16 * 1024];
    let mut used = 0;
    let limits = standard::Limits::default();
    let mut decoder = loop {
        let count = stream
            .read(&mut buffer[used..])
            .await?
            .ok_or_else(|| anyhow::anyhow!("stream ended before header"))?;
        used += count;
        match fetch_request_id(&buffer[..used]) {
            Err(standard::Error::Incomplete) => continue,
            Err(error) => return Err(error.into()),
            Ok(Some(request_id)) => {
                let Some(order) = routes.take_fetch(request_id)? else {
                    return Ok(());
                };
                break Decoder::Fetch {
                    reader: standard::FetchReader::new(order, limits),
                    request_id,
                };
            }
            Ok(None) => {
                break Decoder::Subgroup {
                    reader: standard::SubgroupReader::new(limits),
                    identity: None,
                }
            }
        }
    };
    let reset = loop {
        decoder.push(&buffer[..used], routes, sender).await?;
        match stream.read(&mut buffer).await {
            Ok(Some(count)) => used = count,
            Ok(None) => break None,
            Err(StreamReadError::Reset(code)) => break Some(code.into_inner()),
            Err(error) => return Err(error.into()),
        }
    };
    let _ = sender.send(decoder.finish(reset)?).await;
    Ok(())
}

pub(super) async fn datagrams(
    connection: Connection,
    routes: Arc<Routes>,
    sender: mpsc::Sender<Received>,
) {
    loop {
        let received = tokio::select! {
            _ = connection.closed() => return,
            _ = sender.closed() => return,
            received = connection.receive_datagram() => received,
        };
        let Ok(received) = received else { return };
        let Ok(datagram) =
            standard::Datagram::decode(&received.payload(), standard::Limits::default())
        else {
            continue;
        };
        match routes.contains_alias(datagram.track_alias) {
            Ok(true) => {}
            Ok(false) => continue,
            Err(error) => {
                let _ = sender.send(Received::Error(error)).await;
                return;
            }
        }
        tokio::select! {
            _ = connection.closed() => return,
            sent = send_object(&sender, datagram.track_alias, datagram.object) => {
                if sent.is_err() { return }
            }
        }
    }
}
