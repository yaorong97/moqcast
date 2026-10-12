//! MOQT subscription and stream/datagram reception, including joining FETCH.

use anyhow::Result;
use moqcast_core::Namespace;
use moqcast_transport::moqt;
use moqt as standard;
use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use tokio::{
    sync::mpsc,
    task::{JoinHandle, JoinSet},
};
use wtransport::{endpoint::endpoint_side::Client as EndpointClient, Connection, Endpoint};

use super::{MoqtControlStreams, NativeConnection};

type FetchContexts = Arc<Mutex<std::collections::HashMap<u64, (standard::GroupOrder, u64)>>>;

const RECEIVE_CHANNEL_CAPACITY: usize = 128;
const MAX_RECEIVE_STREAMS: usize = 32;

impl NativeConnection {
    pub(crate) async fn into_subscriber(
        self,
        namespace: Namespace,
        track: &str,
    ) -> Result<Subscriber> {
        use standard::protocol;
        let mut ids = moqt::RequestIdAllocator::client();
        let subscribe_id = ids.next()?;
        let fetch_id = ids.next()?;
        let (mut request, mut response) = self.connection.open_bi().await?.await?;
        request
            .write_all(&protocol::encode_subscribe(&protocol::Request {
                request_id: subscribe_id,
                namespace: protocol::business_namespace(&namespace),
                track: track.as_bytes().to_vec(),
                track_alias: None,
                parameters: Vec::new(),
                track_properties: Vec::new(),
            })?)
            .await?;
        let (alias, _, _) =
            protocol::decode_subscribe_ok(&super::read_control_message(&mut response).await?)?;
        let (sender, opaque_receiver) =
            mpsc::channel::<(u64, standard::Object)>(RECEIVE_CHANNEL_CAPACITY);
        let aliases = Arc::new(Mutex::new(HashSet::from([alias])));
        let connection = self.connection.clone();
        let stream_sender = sender.clone();
        let fetch_contexts = FetchContexts::default();
        let stream_aliases = aliases.clone();
        fetch_contexts
            .lock()
            .unwrap()
            .insert(fetch_id, (standard::GroupOrder::Ascending, alias));
        let stream_contexts = fetch_contexts.clone();
        let media_task = tokio::spawn(async move {
            receive_standard_media(connection, stream_aliases, stream_contexts, stream_sender)
                .await;
        });
        let connection = self.connection.clone();
        let datagram_aliases = aliases.clone();
        let datagram_task = tokio::spawn(async move {
            receive_standard_datagrams(connection, datagram_aliases, sender).await;
        });
        let connection = self.connection.clone();
        let fetch_contexts_for_request = fetch_contexts.clone();
        let fetch_task = tokio::spawn(async move {
            let result = async {
                let (mut request, mut response) = connection.open_bi().await?.await?;
                request
                    .write_all(&protocol::encode_fetch(
                        &protocol::Fetch::RelativeJoining {
                            request_id: fetch_id,
                            joining_request_id: subscribe_id,
                            joining_start_groups: 0,
                            parameters: Vec::new(),
                        },
                    )?)
                    .await?;
                request.finish().await?;
                protocol::decode_fetch_ok(&super::read_control_message(&mut response).await?)?;
                read_all_stream(&mut response).await?;
                Ok::<_, anyhow::Error>(())
            }
            .await;
            if let Err(error) = result {
                fetch_contexts_for_request.lock().unwrap().remove(&fetch_id);
                eprintln!("standard MOQT joining FETCH failed: {error}");
            }
        });
        Ok(Subscriber {
            opaque_receiver,
            request_ids: ids,
            fetch_contexts,
            aliases,
            namespace,
            subscriptions: std::collections::HashMap::from([(
                track.to_owned(),
                (subscribe_id, alias, request, response),
            )]),
            connection: self.connection,
            endpoint: self.endpoint,
            _control_streams: self.control_streams,
            tasks: [media_task, datagram_task, fetch_task],
        })
    }
}

pub struct Subscriber {
    subscriptions: std::collections::HashMap<
        String,
        (
            u64,
            u64,
            wtransport::stream::SendStream,
            wtransport::stream::RecvStream,
        ),
    >,
    request_ids: moqt::RequestIdAllocator,
    fetch_contexts: FetchContexts,
    aliases: Arc<Mutex<HashSet<u64>>>,
    namespace: Namespace,
    opaque_receiver: mpsc::Receiver<(u64, standard::Object)>,
    connection: Connection,
    endpoint: Endpoint<EndpointClient>,
    _control_streams: MoqtControlStreams,
    tasks: [JoinHandle<()>; 3],
}

impl Drop for Subscriber {
    fn drop(&mut self) {
        self.connection
            .close(wtransport::VarInt::from_u32(0), b"subscriber dropped");
        for task in &self.tasks {
            task.abort();
        }
    }
}

impl Subscriber {
    pub async fn next(&mut self) -> Option<standard::Object> {
        self.opaque_receiver.recv().await.map(|(_, object)| object)
    }

    pub async fn next_with_alias(&mut self) -> Option<(u64, standard::Object)> {
        self.opaque_receiver.recv().await
    }

    pub async fn subscribe_track(&mut self, track: &str) -> Result<u64> {
        if let Some((_, alias, _, _)) = self.subscriptions.get(track) {
            return Ok(*alias);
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
        let (alias, _, _) = standard::protocol::decode_subscribe_ok(
            &super::read_control_message(&mut response).await?,
        )?;
        self.aliases.lock().unwrap().insert(alias);
        self.subscriptions
            .insert(track.to_owned(), (request_id, alias, request, response));
        Ok(alias)
    }
    /// Receives standard opaque objects without applying a MoqCast media mapping.
    /// Receives opaque objects from the standard MOQT draft-18 transport.
    /// Issues any standard FETCH form. The adapter assigns its own collision-free
    /// client request ID and installs stream routing before writing the request.
    pub async fn request_fetch(
        &mut self,
        mut fetch: standard::protocol::Fetch,
        order: standard::GroupOrder,
    ) -> Result<u64> {
        use standard::protocol::{Fetch, Parameter, ParameterValue};
        anyhow::ensure!(
            self.fetch_contexts.lock().unwrap().len() < MAX_RECEIVE_STREAMS,
            "too many outstanding FETCH requests"
        );
        let id = self.request_ids.next()?;
        let parameters = match &mut fetch {
            Fetch::Standalone {
                request_id,
                parameters,
                ..
            }
            | Fetch::RelativeJoining {
                request_id,
                parameters,
                ..
            }
            | Fetch::AbsoluteJoining {
                request_id,
                parameters,
                ..
            } => {
                *request_id = id;
                parameters
            }
        };
        parameters.retain(|p| p.kind != 0x22);
        parameters.push(Parameter {
            kind: 0x22,
            value: ParameterValue::Uint8(match order {
                standard::GroupOrder::Ascending => 1,
                standard::GroupOrder::Descending => 2,
            }),
        });
        parameters.sort_by_key(|p| p.kind);
        let bytes = standard::protocol::encode_fetch(&fetch)?;
        let alias = match &fetch {
            Fetch::RelativeJoining {
                joining_request_id, ..
            }
            | Fetch::AbsoluteJoining {
                joining_request_id, ..
            } => self
                .subscriptions
                .values()
                .find(|(id, _, _, _)| id == joining_request_id)
                .map(|(_, alias, _, _)| *alias)
                .ok_or_else(|| anyhow::anyhow!("unknown joining subscription"))?,
            Fetch::Standalone { .. } => 0,
        };
        self.fetch_contexts
            .lock()
            .unwrap()
            .insert(id, (order, alias));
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
            self.fetch_contexts.lock().unwrap().remove(&id);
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
    sender: mpsc::Sender<(u64, standard::Object)>,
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
                readers.spawn(receive_standard_stream(stream, aliases.clone(), fetch_contexts.clone(), sender));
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
    sender: mpsc::Sender<(u64, standard::Object)>,
) {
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
    let mut fetch_alias = 0;
    loop {
        let read = tokio::select! {
            _ = sender.closed() => return,
            read = stream.read(&mut buffer) => read,
        };
        let count = match read {
            Ok(Some(0)) => continue,
            Ok(Some(count)) => count,
            Ok(None) => {
                // Completed objects are delivered incrementally; FIN validates
                // only the remaining serialized tail, not earlier records.
                if is_fetch == Some(true) {
                    if let Some(fetch) = &mut fetch {
                        let _ = fetch.finish();
                    }
                } else {
                    let _ = subgroup.finish();
                }
                return;
            }
            Err(_) => return,
        };
        let objects = if *is_fetch.get_or_insert(buffer[0] == 5) {
            let records = if let Some(fetch) = &mut fetch {
                let Ok(records) = fetch.push(&buffer[..count]) else {
                    return;
                };
                records
            } else {
                prefix.extend_from_slice(&buffer[..count]);
                let Ok((id, _)) = standard::decode_varint(&prefix[1..]) else {
                    if prefix.len() > 10 {
                        return;
                    }
                    continue;
                };
                let Some((order, alias)) = fetch_contexts.lock().unwrap().get(&id).copied() else {
                    return;
                };
                fetch_cleanup.request_id = Some(id);
                fetch_alias = alias;
                let mut reader = standard::FetchReader::new(order, limits);
                let Ok(records) = reader.push(&prefix) else {
                    return;
                };
                fetch = Some(reader);
                prefix.clear();
                records
            };
            records
                .into_iter()
                .filter_map(|record| match record {
                    standard::FetchRecord::Object(object) => Some(object),
                    standard::FetchRecord::EndOfRange { .. } => None,
                })
                .collect::<Vec<_>>()
        } else {
            let Ok(objects) = subgroup.push(&buffer[..count]) else {
                return;
            };
            if subgroup
                .header()
                .is_some_and(|header| !aliases.lock().unwrap().contains(&header.track_alias))
            {
                return;
            }
            objects
        };
        for object in objects {
            let alias = if let Some(header) = subgroup.header() {
                header.track_alias
            } else {
                fetch_alias
            };
            if sender.send((alias, object)).await.is_err() {
                return;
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
            self.contexts.lock().unwrap().remove(&id);
        }
    }
}

async fn receive_standard_datagrams(
    connection: Connection,
    aliases: Arc<Mutex<HashSet<u64>>>,
    sender: mpsc::Sender<(u64, standard::Object)>,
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
        if !aliases.lock().unwrap().contains(&datagram.track_alias) {
            continue;
        }
        tokio::select! {
            _ = connection.closed() => return,
            sent = sender.send((datagram.track_alias, datagram.object)) => { if sent.is_err() { return; } },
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
