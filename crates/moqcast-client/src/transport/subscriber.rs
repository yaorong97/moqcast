//! MOQT subscription and stream/datagram reception, including subscription fill streams.

use anyhow::Result;
use moqcast_core::Namespace;
use moqcast_transport::moqt;
use moqt as standard;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::{
    sync::mpsc,
    task::{JoinHandle, JoinSet},
};
use wtransport::{endpoint::endpoint_side::Client as EndpointClient, Connection, Endpoint};

use super::{MoqtControlStreams, NativeConnection};

type FetchContexts = Arc<Mutex<HashMap<u64, (standard::GroupOrder, u64)>>>;

fn lock_routing<'a, T>(state: &'a Mutex<T>, name: &str) -> Result<MutexGuard<'a, T>> {
    state
        .lock()
        .map_err(|_| anyhow::anyhow!("subscriber {name} lock is poisoned"))
}

const RECEIVE_CHANNEL_CAPACITY: usize = 128;
const MAX_RECEIVE_STREAMS: usize = 32;
const DRAIN_TIMEOUT: Duration = Duration::from_secs(10);

/// Transport events in receive order. FIN/RESET follow the objects decoded on
/// that stream; PublishDone is emitted only after all declared streams drain.
#[derive(Debug)]
pub enum SubscriberEvent {
    Object {
        track_alias: u64,
        object: standard::Object,
    },
    SubgroupFin {
        track_alias: u64,
        group_id: u64,
        subgroup_id: u64,
    },
    SubgroupReset {
        track_alias: u64,
        group_id: u64,
        subgroup_id: u64,
        error_code: u64,
    },
    FetchReset {
        request_id: u64,
        error_code: u64,
    },
    PublishDone {
        track_alias: u64,
        done: standard::protocol::PublishDone,
    },
}

struct Subscription {
    alias: u64,
    _request: wtransport::stream::SendStream,
    properties: Vec<standard::Property>,
    finished_streams: u64,
    done: Option<(standard::protocol::PublishDone, tokio::time::Instant)>,
    ended: bool,
}

// Keep control framing in a persistent task: cancelling next_event must not
// discard a partly-read control message.
enum Received {
    Event(SubscriberEvent),
    StreamFinished {
        alias: u64,
        event: Option<SubscriberEvent>,
    },
    Done {
        alias: u64,
        done: standard::protocol::PublishDone,
    },
    FetchFinished(u64),
    Error(anyhow::Error),
}

fn receive_subscription(
    mut response: wtransport::stream::RecvStream,
    alias: u64,
    sender: mpsc::Sender<Received>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let result = async {
            loop {
                let message = super::read_control_message(&mut response).await?;
                if standard::protocol::decode_control_type(&message)?
                    == standard::protocol::PUBLISH_STATE_NOTIFY
                {
                    standard::protocol::decode_publish_state_notify(&message)?;
                    continue;
                }
                let done = standard::protocol::decode_publish_done(&message)?;
                break Ok::<_, anyhow::Error>(Received::Done { alias, done });
            }
        }
        .await;
        let complete = result.is_ok();
        if sender
            .send(result.unwrap_or_else(Received::Error))
            .await
            .is_ok()
            && complete
        {
            // Retain the receive half through FIN so dropping it does not send
            // STOP_SENDING while the peer is finishing its response.
            let mut byte = [0];
            let result = match response.read(&mut byte).await {
                Ok(None) => Ok(()),
                Ok(Some(_)) => Err(anyhow::anyhow!("bytes after PUBLISH_DONE")),
                Err(error) => Err(error.into()),
            };
            if let Err(error) = result {
                let _ = sender.send(Received::Error(error)).await;
            }
        }
    })
}

impl NativeConnection {
    pub(crate) async fn into_subscriber(
        self,
        namespace: Namespace,
        track: &str,
        initial_fill: bool,
    ) -> Result<Subscriber> {
        use standard::protocol;
        let mut ids = moqt::RequestIdAllocator::client();
        let subscribe_id = ids.next()?;
        let fetch_id = subscribe_id;
        let (mut request, mut response) = self.connection.open_bi().await?.await?;
        request
            .write_all(&protocol::encode_subscribe(&protocol::Request {
                request_id: subscribe_id,
                namespace: protocol::business_namespace(&namespace),
                track: track.as_bytes().to_vec(),
                track_alias: None,
                parameters: if initial_fill {
                    vec![
                        protocol::Parameter {
                            kind: standard::parameter::LOCATION_FILTER,
                            value: protocol::ParameterValue::LocationFilter(
                                protocol::LocationFilter::NextObject,
                            ),
                        },
                        protocol::Parameter {
                            kind: standard::parameter::FILL_PARAMETERS,
                            value: protocol::ParameterValue::Parameters(vec![
                                protocol::Parameter {
                                    kind: standard::parameter::LOCATION_FILTER,
                                    value: protocol::ParameterValue::LocationFilter(
                                        protocol::LocationFilter::None,
                                    ),
                                },
                                protocol::Parameter {
                                    kind: standard::parameter::GROUP_ORDER,
                                    value: protocol::ParameterValue::Uint8(
                                        standard::group_order::ASCENDING,
                                    ),
                                },
                            ]),
                        },
                    ]
                } else {
                    Vec::new()
                },
                track_properties: Vec::new(),
            })?)
            .await?;
        let (alias, parameters, properties) =
            protocol::decode_subscribe_ok(&super::read_control_message(&mut response).await?)?;
        let initial_fill = initial_fill
            && parameters
                .iter()
                .any(|p| p.kind == standard::parameter::LARGEST_OBJECT);
        let (sender, opaque_receiver) = mpsc::channel::<Received>(RECEIVE_CHANNEL_CAPACITY);
        let aliases = Arc::new(Mutex::new(HashSet::from([alias])));
        let connection = self.connection.clone();
        let stream_sender = sender.clone();
        let stream_aliases = aliases.clone();
        let mut contexts = HashMap::new();
        if initial_fill {
            contexts.insert(fetch_id, (standard::GroupOrder::Ascending, alias));
        }
        let fetch_contexts = Arc::new(Mutex::new(contexts));
        let stream_contexts = fetch_contexts.clone();
        let media_task = tokio::spawn(async move {
            receive_standard_media(connection, stream_aliases, stream_contexts, stream_sender)
                .await;
        });
        let connection = self.connection.clone();
        let datagram_aliases = aliases.clone();
        let datagram_sender = sender.clone();
        let response_task = receive_subscription(response, alias, sender.clone());
        let datagram_task = tokio::spawn(async move {
            if let Err(error) =
                receive_standard_datagrams(connection, datagram_aliases, datagram_sender.clone())
                    .await
            {
                let _ = datagram_sender.send(Received::Error(error)).await;
            }
        });
        let tasks = vec![media_task, datagram_task, response_task];
        let mut pending_fetches = HashMap::new();
        if initial_fill {
            pending_fetches.insert(fetch_id, alias);
        }
        Ok(Subscriber {
            opaque_receiver,
            sender,
            pending_fetches,
            fill_requests: if initial_fill {
                HashSet::from([fetch_id])
            } else {
                HashSet::new()
            },
            failed: false,
            request_ids: ids,
            fetch_contexts,
            aliases,
            namespace,
            subscriptions: std::collections::HashMap::from([(
                track.to_owned(),
                Subscription {
                    alias,
                    _request: request,
                    properties,
                    finished_streams: 0,
                    done: None,
                    ended: false,
                },
            )]),
            connection: self.connection,
            endpoint: self.endpoint,
            _control_streams: self.control_streams,
            tasks,
        })
    }
}

pub struct Subscriber {
    subscriptions: HashMap<String, Subscription>,
    sender: mpsc::Sender<Received>,
    pending_fetches: HashMap<u64, u64>,
    fill_requests: HashSet<u64>,
    failed: bool,
    request_ids: moqt::RequestIdAllocator,
    fetch_contexts: FetchContexts,
    aliases: Arc<Mutex<HashSet<u64>>>,
    namespace: Namespace,
    opaque_receiver: mpsc::Receiver<Received>,
    connection: Connection,
    endpoint: Endpoint<EndpointClient>,
    _control_streams: MoqtControlStreams,
    tasks: Vec<JoinHandle<()>>,
}

impl Drop for Subscriber {
    fn drop(&mut self) {
        self.connection.close(
            wtransport::VarInt::from_u32(standard::session_error::NO_ERROR),
            b"subscriber dropped",
        );
        for task in &self.tasks {
            task.abort();
        }
    }
}

impl Subscriber {
    /// Compatibility object API. Transport errors end the object stream; use
    /// next_event when the caller needs FIN/RESET, completion or error details.
    pub async fn next(&mut self) -> Option<standard::Object> {
        self.next_with_alias().await.map(|(_, object)| object)
    }

    pub async fn next_with_alias(&mut self) -> Option<(u64, standard::Object)> {
        loop {
            match self.next_event().await {
                Ok(Some(SubscriberEvent::Object {
                    track_alias,
                    object,
                })) => return Some((track_alias, object)),
                Ok(Some(_)) => {}
                Ok(None) => return None,
                Err(error) => {
                    tracing::debug!(%error, "subscriber receive failed");
                    return None;
                }
            }
        }
    }

    pub fn track_properties(&self, track: &str) -> Option<&[standard::Property]> {
        self.subscriptions
            .get(track)
            .map(|s| s.properties.as_slice())
    }

    pub async fn next_event(&mut self) -> Result<Option<SubscriberEvent>> {
        if self.failed {
            return Ok(None);
        }
        let result = self.receive_event().await;
        if result.is_err() {
            self.failed = true;
            self.connection.close(
                wtransport::VarInt::from_u32(standard::session_error::INTERNAL_ERROR),
                b"subscriber receive failed",
            );
        }
        result
    }

    async fn receive_event(&mut self) -> Result<Option<SubscriberEvent>> {
        loop {
            for subscription in self.subscriptions.values_mut() {
                if subscription.ended {
                    continue;
                }
                if let Some((done, _)) = &subscription.done {
                    anyhow::ensure!(
                        subscription.finished_streams <= done.stream_count,
                        "PUBLISH_DONE stream count mismatch"
                    );
                    if subscription.finished_streams == done.stream_count
                        && !self
                            .pending_fetches
                            .values()
                            .any(|alias| *alias == subscription.alias)
                    {
                        subscription.ended = true;
                        return Ok(Some(SubscriberEvent::PublishDone {
                            track_alias: subscription.alias,
                            done: done.clone(),
                        }));
                    }
                }
            }
            if self.subscriptions.values().all(|s| s.ended) && self.pending_fetches.is_empty() {
                return Ok(None);
            }
            let deadline = self
                .subscriptions
                .values()
                .filter(|s| !s.ended)
                .filter_map(|s| s.done.as_ref().map(|(_, deadline)| *deadline))
                .min();
            let received = async {
                tokio::select! {
                    biased;
                    message = self.opaque_receiver.recv() => {
                        message.ok_or_else(|| anyhow::anyhow!("subscriber receiver closed"))
                    }
                    _ = self.connection.closed() => anyhow::bail!("subscriber disconnected"),
                }
            };
            let message = if let Some(deadline) = deadline {
                tokio::time::timeout_at(deadline, received)
                    .await
                    .map_err(|_| {
                        anyhow::anyhow!("PUBLISH_DONE streams did not drain within deadline")
                    })??
            } else {
                received.await?
            };
            match message {
                Received::Event(event) => return Ok(Some(event)),
                Received::StreamFinished { alias, event } => {
                    if let Some(s) = self.subscriptions.values_mut().find(|s| s.alias == alias) {
                        s.finished_streams += 1;
                    }
                    if let Some(event) = event {
                        return Ok(Some(event));
                    }
                }
                Received::Done { alias, done } => {
                    if let Some(s) = self.subscriptions.values_mut().find(|s| s.alias == alias) {
                        s.done = Some((done, tokio::time::Instant::now() + DRAIN_TIMEOUT));
                    }
                }
                Received::FetchFinished(id) => {
                    if let Some(alias) = self.pending_fetches.remove(&id) {
                        // Fill streams belong to the subscription and count in PUBLISH_DONE.
                        if self.fill_requests.remove(&id) {
                            if let Some(s) =
                                self.subscriptions.values_mut().find(|s| s.alias == alias)
                            {
                                s.finished_streams += 1;
                            }
                        }
                    }
                }
                Received::Error(error) => return Err(error),
            }
        }
    }

    pub async fn subscribe_track(&mut self, track: &str) -> Result<u64> {
        if let Some(subscription) = self.subscriptions.get(track) {
            return Ok(subscription.alias);
        }
        anyhow::ensure!(
            self.subscriptions.len() < MAX_RECEIVE_STREAMS,
            "too many subscriptions"
        );
        let request_id = self.request_ids.next()?;
        let (mut request, mut response) = self.connection.open_bi().await?.await?;
        request
            .write_all(&standard::protocol::encode_subscribe(
                &standard::protocol::Request {
                    request_id,
                    namespace: standard::protocol::business_namespace(&self.namespace),
                    track: track.as_bytes().to_vec(),
                    track_alias: None,
                    parameters: Vec::new(),
                    track_properties: Vec::new(),
                },
            )?)
            .await?;
        let (alias, _, properties) = standard::protocol::decode_subscribe_ok(
            &super::read_control_message(&mut response).await?,
        )?;
        lock_routing(&self.aliases, "track alias")?.insert(alias);
        self.tasks
            .push(receive_subscription(response, alias, self.sender.clone()));
        self.subscriptions.insert(
            track.to_owned(),
            Subscription {
                alias,
                _request: request,
                properties,
                finished_streams: 0,
                done: None,
                ended: false,
            },
        );
        Ok(alias)
    }

    /// Receives standard opaque objects without applying a MoqCast media mapping.
    /// Receives opaque objects from the standard MOQT draft-23 transport.
    /// Issues any standard FETCH form. The adapter assigns its own collision-free
    /// client request ID and installs stream routing before writing the request.
    pub async fn request_fetch(
        &mut self,
        mut fetch: standard::protocol::Fetch,
        order: standard::GroupOrder,
    ) -> Result<u64> {
        use standard::protocol::{Parameter, ParameterValue};
        anyhow::ensure!(
            lock_routing(&self.fetch_contexts, "FETCH routing")?.len() < MAX_RECEIVE_STREAMS,
            "too many outstanding FETCH requests"
        );
        let id = self.request_ids.next()?;
        fetch.request_id = id;
        let parameters = &mut fetch.parameters;
        parameters.retain(|p| p.kind != standard::parameter::GROUP_ORDER);
        parameters.push(Parameter {
            kind: standard::parameter::GROUP_ORDER,
            value: ParameterValue::Uint8(match order {
                standard::GroupOrder::Ascending => standard::group_order::ASCENDING,
                standard::GroupOrder::Descending => standard::group_order::DESCENDING,
            }),
        });
        parameters.sort_by_key(|p| p.kind);
        let bytes = standard::protocol::encode_fetch(&fetch)?;
        let alias = 0;
        lock_routing(&self.fetch_contexts, "FETCH routing")?.insert(id, (order, alias));
        self.pending_fetches.insert(id, alias);
        let result = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            let (mut request, mut response) = self.connection.open_bi().await?.await?;
            request.write_all(&bytes).await?;
            request.finish().await?;
            standard::protocol::decode_fetch_ok(
                &super::read_control_message(&mut response).await?,
            )?;
            read_all_stream(&mut response).await?;
            Ok::<_, anyhow::Error>(())
        })
        .await
        .map_err(anyhow::Error::from)
        .and_then(|result| result);
        if let Err(error) = result {
            self.pending_fetches.remove(&id);
            lock_routing(&self.fetch_contexts, "FETCH routing")?.remove(&id);
            return Err(error);
        }
        Ok(id)
    }

    pub fn connection(&self) -> &Connection {
        &self.connection
    }

    pub fn endpoint(&self) -> &Endpoint<EndpointClient> {
        &self.endpoint
    }
}
async fn receive_standard_media(
    connection: Connection,
    aliases: Arc<Mutex<HashSet<u64>>>,
    fetch_contexts: FetchContexts,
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
                let aliases = aliases.clone();
                let contexts = fetch_contexts.clone();
                readers.spawn(async move {
                    if let Err(error) =
                        receive_standard_stream(stream, aliases, contexts, sender.clone()).await
                    {
                        let _ = sender.send(Received::Error(error)).await;
                    }
                });
            }
        }
    }
    readers.abort_all();
    while readers.join_next().await.is_some() {}
}

async fn receive_standard_stream(
    mut stream: wtransport::stream::RecvStream,
    aliases: Arc<Mutex<HashSet<u64>>>,
    fetch_contexts: FetchContexts,
    sender: mpsc::Sender<Received>,
) -> Result<()> {
    let limits = standard::Limits::default();
    let mut subgroup = standard::SubgroupReader::new(limits);
    let mut fetch: Option<standard::FetchReader> = None;
    let mut fetch_cleanup = FetchContextCleanup {
        contexts: fetch_contexts.clone(),
        request_id: None,
    };
    let mut prefix = Vec::new();
    let mut buffer = [0; 16 * 1024];
    let mut is_fetch = None;
    let mut type_prefix = Vec::new();
    let mut fetch_alias = 0;
    let mut identity = None;
    loop {
        let read = tokio::select! {
            _ = sender.closed() => return Ok(()),
            read = stream.read(&mut buffer) => read,
        };
        let count = match read {
            Ok(Some(0)) => continue,
            Ok(Some(count)) => count,
            ending => {
                if is_fetch == Some(true) {
                    // FETCH FIN ends the snapshot, not any live subgroup.
                    match ending {
                        Ok(None) => {
                            fetch
                                .as_mut()
                                .ok_or_else(|| anyhow::anyhow!("missing FETCH header"))?
                                .finish()?;
                        }
                        Err(wtransport::error::StreamReadError::Reset(code)) => {
                            if let Some(id) = fetch_cleanup.request_id {
                                let _ = sender
                                    .send(Received::Event(SubscriberEvent::FetchReset {
                                        request_id: id,
                                        error_code: code.into_inner(),
                                    }))
                                    .await;
                            }
                        }
                        Err(error) => return Err(error.into()),
                        _ => unreachable!(),
                    }
                    if let Some(id) = fetch_cleanup.request_id {
                        let _ = sender.send(Received::FetchFinished(id)).await;
                    }
                } else {
                    let header = subgroup
                        .header()
                        .ok_or_else(|| anyhow::anyhow!("subgroup ended before header"))?;
                    let alias = header.track_alias;
                    let event = match ending {
                        Ok(None) => {
                            subgroup.finish()?;
                            identity.map(|(group_id, subgroup_id)| SubscriberEvent::SubgroupFin {
                                track_alias: alias,
                                group_id,
                                subgroup_id,
                            })
                        }
                        Err(wtransport::error::StreamReadError::Reset(code)) => {
                            identity.map(|(group_id, subgroup_id)| SubscriberEvent::SubgroupReset {
                                track_alias: alias,
                                group_id,
                                subgroup_id,
                                error_code: code.into_inner(),
                            })
                        }
                        Err(error) => return Err(error.into()),
                        _ => unreachable!(),
                    };
                    let _ = sender.send(Received::StreamFinished { alias, event }).await;
                }
                return Ok(());
            }
        };
        let input = if is_fetch.is_none() {
            type_prefix.extend_from_slice(&buffer[..count]);
            match standard::decode_varint(&type_prefix) {
                Ok((kind, _)) => is_fetch = Some(kind == standard::FETCH_STREAM_TYPE),
                Err(standard::Error::Incomplete) => continue,
                Err(error) => return Err(error.into()),
            }
            std::borrow::Cow::Owned(std::mem::take(&mut type_prefix))
        } else {
            std::borrow::Cow::Borrowed(&buffer[..count])
        };
        let objects = if is_fetch == Some(true) {
            let records = if let Some(fetch) = &mut fetch {
                fetch.push(&input)?
            } else {
                prefix.extend_from_slice(&input);
                let (_, type_length) = standard::decode_varint(&prefix)?;
                let (id, _) = match standard::decode_varint(&prefix[type_length..]) {
                    Ok(value) => value,
                    Err(standard::Error::Incomplete) if prefix.len() <= 18 => continue,
                    Err(error) => return Err(error.into()),
                };
                let (order, alias) = lock_routing(&fetch_contexts, "FETCH routing")?
                    .remove(&id)
                    .ok_or_else(|| anyhow::anyhow!("unknown FETCH request"))?;
                fetch_cleanup.request_id = Some(id);
                fetch_alias = alias;
                let mut reader = standard::FetchReader::new(order, limits);
                let records = reader.push(&prefix)?;
                fetch = Some(reader);
                prefix.clear();
                records
            };
            records
                .into_iter()
                .filter_map(|record| match record {
                    standard::FetchRecord::Object(object) => Some(object),
                    standard::FetchRecord::EndOfRange { .. }
                    | standard::FetchRecord::EndOfGroup
                    | standard::FetchRecord::EndOfTrack => None,
                })
                .collect::<Vec<_>>()
        } else {
            let objects = subgroup.push(&input)?;
            if let Some(header) = subgroup.header() {
                anyhow::ensure!(
                    lock_routing(&aliases, "track alias")?.contains(&header.track_alias),
                    "unknown track alias"
                );
                if let Some(object) = objects.first() {
                    identity = object.subgroup_id.map(|id| (object.group_id, id));
                } else if identity.is_none() {
                    identity = match header.subgroup_id {
                        standard::SubgroupIdMode::Zero => Some((header.group_id, 0)),
                        standard::SubgroupIdMode::Explicit(id) => Some((header.group_id, id)),
                        standard::SubgroupIdMode::FirstObject => None,
                    };
                }
            }
            objects
        };
        for object in objects {
            let track_alias = subgroup
                .header()
                .map(|h| h.track_alias)
                .unwrap_or(fetch_alias);
            if sender
                .send(Received::Event(SubscriberEvent::Object {
                    track_alias,
                    object,
                }))
                .await
                .is_err()
            {
                return Ok(());
            }
        }
    }
}

struct FetchContextCleanup {
    contexts: FetchContexts,
    request_id: Option<u64>,
}
impl Drop for FetchContextCleanup {
    fn drop(&mut self) {
        if let Some(id) = self.request_id {
            // Cleanup can run during unwinding. Leave poisoned routing
            // state alone; the next lookup will report the failure.
            if let Ok(mut contexts) = self.contexts.lock() {
                contexts.remove(&id);
            }
        }
    }
}

async fn receive_standard_datagrams(
    connection: Connection,
    aliases: Arc<Mutex<HashSet<u64>>>,
    sender: mpsc::Sender<Received>,
) -> Result<()> {
    loop {
        let received = tokio::select! {
            _ = connection.closed() => return Ok(()),
            _ = sender.closed() => return Ok(()),
            received = connection.receive_datagram() => received,
        };
        let Ok(received) = received else {
            return Ok(());
        };
        let Ok(datagram) =
            standard::Datagram::decode(&received.payload(), standard::Limits::default())
        else {
            continue;
        };
        if !lock_routing(&aliases, "track alias")?.contains(&datagram.track_alias) {
            continue;
        }
        tokio::select! {
            _ = connection.closed() => return Ok(()),
            sent = sender.send(Received::Event(SubscriberEvent::Object {
                track_alias: datagram.track_alias,
                object: datagram.object,
            })) => {
                if sent.is_err() {
                    return Ok(());
                }
            }
        }
    }
}

async fn read_all_stream(stream: &mut wtransport::stream::RecvStream) -> Result<()> {
    let mut buffer = [0; 16384];
    let mut total = 0;
    while let Some(n) = stream.read(&mut buffer).await? {
        total += n;
        anyhow::ensure!(total <= 65536, "unexpected FETCH response bytes");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::test_support;
    use super::*;
    use standard::protocol;

    struct Peer {
        subscriber: Subscriber,
        transport: test_support::Peer,
        response: wtransport::stream::SendStream,
        _request: wtransport::stream::RecvStream,
    }

    async fn peer() -> Peer {
        peer_with_fill(false).await
    }

    async fn peer_with_fill(has_history: bool) -> Peer {
        let (native, transport) = test_support::connected_pair().await.unwrap();
        let connection = &transport.connection;
        let namespace = Namespace {
            tenant_id: "test".into(),
            room_id: moqcast_core::RoomId("room".into()),
            publisher_id: moqcast_core::UserId("camera".into()),
        };
        let (subscriber, (response, request)) =
            tokio::join!(native.into_subscriber(namespace, "video", true), async {
                let (mut response, mut request) = connection.accept_bi().await.unwrap();
                super::super::read_control_message(&mut request)
                    .await
                    .unwrap();
                response
                    .write_all(
                        &protocol::encode_subscribe_ok(
                            7,
                            &if has_history {
                                vec![protocol::Parameter {
                                    kind: standard::parameter::LARGEST_OBJECT,
                                    value: protocol::ParameterValue::Location(standard::Location {
                                        group_id: 3,
                                        object_id: 0,
                                    }),
                                }]
                            } else {
                                vec![]
                            },
                            &[],
                        )
                        .unwrap(),
                    )
                    .await
                    .unwrap();
                (response, request)
            });
        Peer {
            subscriber: subscriber.unwrap(),
            transport,
            response,
            _request: request,
        }
    }

    fn bytes() -> (standard::Object, Vec<u8>) {
        let object = standard::Object {
            group_id: 3,
            object_id: 0,
            subgroup_id: Some(9),
            priority: 17,
            status: standard::ObjectStatus::Normal,
            properties: vec![],
            payload: vec![8; 1024].into(),
        };
        let mut writer = standard::SubgroupWriter::new(
            standard::SubgroupHeader {
                track_alias: 7,
                group_id: 3,
                subgroup_id: standard::SubgroupIdMode::Explicit(9),
                priority: Some(17),
                properties: true,
                end_of_group: false,
                first_object: false,
            },
            standard::Limits::default(),
        )
        .unwrap();
        let mut bytes = writer.header_bytes().to_vec();
        writer.write_object(&object, &mut bytes).unwrap();
        (object, bytes)
    }

    #[tokio::test]
    async fn initial_fill_fin_and_reset_drain_without_ending_live_subscription() {
        tokio::time::timeout(Duration::from_secs(5), async {
            for reset in [false, true] {
                let mut peer = peer_with_fill(true).await;
                let (object, _) = bytes();
                let mut writer = standard::FetchWriter::new(0, standard::GroupOrder::Ascending, standard::Limits::default());
                let mut bytes = writer.header_bytes().to_vec();
                writer.write_record(&standard::FetchRecord::Object(object.clone()), &mut bytes).unwrap();
                let mut stream = peer.transport.connection.open_uni().await.unwrap().await.unwrap();
                stream.write_all(&bytes).await.unwrap();
                assert!(matches!(peer.subscriber.next_event().await.unwrap(), Some(SubscriberEvent::Object { object: received, .. }) if received == object));
                if reset {
                    stream.reset(wtransport::VarInt::from_u32(standard::stream_error::DELIVERY_TIMEOUT)).unwrap();
                    assert!(matches!(peer.subscriber.next_event().await.unwrap(), Some(SubscriberEvent::FetchReset { request_id: 0, error_code: 2 })));
                } else { stream.finish().await.unwrap(); }
                peer.response.write_all(&protocol::encode_publish_done(&protocol::PublishDone { status_code: standard::publish_done::TRACK_ENDED, stream_count: 1, reason: String::new() }).unwrap()).await.unwrap();
                peer.response.finish().await.unwrap();
                assert!(matches!(peer.subscriber.next_event().await.unwrap(), Some(SubscriberEvent::PublishDone { .. })));
                assert!(peer.subscriber.next_event().await.unwrap().is_none());
            }
        }).await.unwrap();
    }

    #[tokio::test]
    async fn poisoned_alias_routing_reaches_subscriber() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut peer = peer().await;
            let aliases = peer.subscriber.aliases.clone();
            assert!(std::thread::spawn(move || {
                let _guard = aliases.lock().unwrap();
                panic!("inject poisoned alias lock");
            })
            .join()
            .is_err());

            let (_, bytes) = bytes();
            let mut stream = peer
                .transport
                .connection
                .open_uni()
                .await
                .unwrap()
                .await
                .unwrap();
            stream.write_all(&bytes).await.unwrap();
            let error = peer
                .subscriber
                .next_event()
                .await
                .expect_err("poisoned route");
            assert_eq!(error.to_string(), "subscriber track alias lock is poisoned");
            assert!(peer.subscriber.next_event().await.unwrap().is_none());
        })
        .await
        .unwrap();
    }

    async fn done(peer: &mut Peer) {
        peer.response
            .write_all(
                &protocol::encode_publish_done(&protocol::PublishDone {
                    status_code: standard::publish_done::TRACK_ENDED,
                    stream_count: 1,
                    reason: "finished".into(),
                })
                .unwrap(),
            )
            .await
            .unwrap();
        // Keep the response stream open so the subscriber can prove that
        // PUBLISH_DONE is an application event, not connection closure.
    }

    #[tokio::test]
    async fn publish_done_waits_for_late_stream_and_cancelled_reads_keep_partial_bytes() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut peer = peer().await;
            done(&mut peer).await;
            assert!(tokio::time::timeout(Duration::from_millis(20), peer.subscriber.next_event()).await.is_err());
            assert!(peer.subscriber.subscriptions["video"].done.is_some());
            let (object, bytes) = bytes();
            let mut stream = peer.transport.connection.open_uni().await.unwrap().await.unwrap();
            stream.write_all(&bytes[..bytes.len() / 2]).await.unwrap();
            assert!(tokio::time::timeout(Duration::from_millis(20), peer.subscriber.next_event()).await.is_err());
            stream.write_all(&bytes[bytes.len() / 2..]).await.unwrap();
            assert!(matches!(peer.subscriber.next_event().await.unwrap(), Some(SubscriberEvent::Object { object: received, .. }) if received == object));
            assert!(tokio::time::timeout(Duration::from_millis(20), peer.subscriber.next_event()).await.is_err());
            stream.finish().await.unwrap();
            assert!(matches!(peer.subscriber.next_event().await.unwrap(), Some(SubscriberEvent::SubgroupFin { group_id: 3, subgroup_id: 9, .. })));
            assert!(matches!(peer.subscriber.next_event().await.unwrap(), Some(SubscriberEvent::PublishDone { .. })));
            assert!(peer.subscriber.next_event().await.unwrap().is_none());
            assert!(tokio::time::timeout(Duration::from_millis(20), peer.transport.connection.closed()).await.is_err());
        }).await.unwrap();
    }

    #[tokio::test]
    async fn truncated_subgroup_fin_is_an_error_not_a_successful_end() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut peer = peer().await;
            let (_, bytes) = bytes();
            let mut stream = peer
                .transport
                .connection
                .open_uni()
                .await
                .unwrap()
                .await
                .unwrap();
            stream.write_all(&bytes[..bytes.len() - 1]).await.unwrap();
            stream.finish().await.unwrap();
            let error = peer.subscriber.next_event().await.unwrap_err();
            assert!(
                error.to_string().contains("FIN in serialized subgroup"),
                "{error}"
            );
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn reset_preserves_code_and_counts_as_a_drained_stream() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut peer = peer().await;
            let (object, bytes) = bytes();
            let mut stream = peer
                .transport
                .connection
                .open_uni()
                .await
                .unwrap()
                .await
                .unwrap();
            stream.write_all(&bytes).await.unwrap();
            assert_eq!(peer.subscriber.next().await.unwrap(), object);
            stream.reset(wtransport::VarInt::from_u32(42)).unwrap();
            assert!(matches!(
                peer.subscriber.next_event().await.unwrap(),
                Some(SubscriberEvent::SubgroupReset {
                    group_id: 3,
                    subgroup_id: 9,
                    error_code: 42,
                    ..
                })
            ));
            done(&mut peer).await;
            assert!(matches!(
                peer.subscriber.next_event().await.unwrap(),
                Some(SubscriberEvent::PublishDone { .. })
            ));
        })
        .await
        .unwrap();
    }
}
