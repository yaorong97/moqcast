//! MOQT subscriptions, FETCH requests and ordered delivery of transport events.

use anyhow::Result;
use moqcast_core::Namespace;
use moqcast_transport::moqt::{self as standard, protocol};
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::{sync::mpsc, task::JoinSet, time::Instant};
use wtransport::{endpoint::endpoint_side::Client as EndpointClient, Connection, Endpoint};

use super::{read_control_message, MoqtControlStreams, NativeConnection};

mod receive;
use receive::{Received, Routes};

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
    state: SubscriptionState,
}

enum SubscriptionState {
    Live,
    Draining {
        done: protocol::PublishDone,
        deadline: Instant,
    },
    Ended,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FetchTarget {
    Standalone,
    Fill(u64),
}

fn initial_fill_parameters() -> Vec<protocol::Parameter> {
    use protocol::{LocationFilter, Parameter, ParameterValue};
    use standard::parameter;

    vec![
        Parameter {
            kind: parameter::LOCATION_FILTER,
            value: ParameterValue::LocationFilter(LocationFilter::NextObject),
        },
        Parameter {
            kind: parameter::FILL_PARAMETERS,
            value: ParameterValue::Parameters(vec![
                Parameter {
                    kind: parameter::LOCATION_FILTER,
                    value: ParameterValue::LocationFilter(LocationFilter::None),
                },
                Parameter {
                    kind: parameter::GROUP_ORDER,
                    value: ParameterValue::Uint8(standard::group_order::ASCENDING),
                },
            ]),
        },
    ]
}

impl NativeConnection {
    pub(crate) async fn into_subscriber(
        self,
        namespace: Namespace,
        track: &str,
        initial_fill: bool,
    ) -> Result<Subscriber> {
        let (sender, inbox) = mpsc::channel(RECEIVE_CHANNEL_CAPACITY);
        let mut subscriber = Subscriber {
            connection: self.connection,
            endpoint: self.endpoint,
            _control_streams: self.control_streams,
            namespace,
            subscriptions: HashMap::new(),
            request_ids: standard::RequestIdAllocator::client(),
            pending_fetches: HashMap::new(),
            routes: Arc::new(Routes::default()),
            sender,
            inbox,
            tasks: JoinSet::new(),
            failed: false,
        };
        subscriber.open_subscription(track, initial_fill).await?;
        // Install the first alias and any FILL route before accepting media.
        subscriber.tasks.spawn(receive::streams(
            subscriber.connection.clone(),
            Arc::clone(&subscriber.routes),
            subscriber.sender.clone(),
        ));
        subscriber.tasks.spawn(receive::datagrams(
            subscriber.connection.clone(),
            Arc::clone(&subscriber.routes),
            subscriber.sender.clone(),
        ));
        Ok(subscriber)
    }
}

pub struct Subscriber {
    connection: Connection,
    endpoint: Endpoint<EndpointClient>,
    _control_streams: MoqtControlStreams,
    namespace: Namespace,
    subscriptions: HashMap<String, Subscription>,
    request_ids: standard::RequestIdAllocator,
    pending_fetches: HashMap<u64, FetchTarget>,
    routes: Arc<Routes>,
    sender: mpsc::Sender<Received>,
    inbox: mpsc::Receiver<Received>,
    tasks: JoinSet<()>,
    failed: bool,
}

impl Drop for Subscriber {
    fn drop(&mut self) {
        self.connection.close(
            wtransport::VarInt::from_u32(standard::session_error::NO_ERROR),
            b"subscriber dropped",
        );
        self.tasks.abort_all();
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
            let mut deadline = None;
            let mut all_ended = true;
            for subscription in self.subscriptions.values_mut() {
                match &subscription.state {
                    SubscriptionState::Ended => continue,
                    SubscriptionState::Live => {}
                    SubscriptionState::Draining {
                        done,
                        deadline: expires,
                    } => {
                        anyhow::ensure!(
                            subscription.finished_streams <= done.stream_count,
                            "PUBLISH_DONE stream count mismatch"
                        );
                        if subscription.finished_streams == done.stream_count
                            && !self
                                .pending_fetches
                                .values()
                                .any(|target| *target == FetchTarget::Fill(subscription.alias))
                        {
                            let event = SubscriberEvent::PublishDone {
                                track_alias: subscription.alias,
                                done: done.clone(),
                            };
                            subscription.state = SubscriptionState::Ended;
                            return Ok(Some(event));
                        }
                        deadline = Some(deadline.map_or(*expires, |at: Instant| at.min(*expires)));
                    }
                }
                all_ended = false;
            }
            if all_ended && self.pending_fetches.is_empty() {
                return Ok(None);
            }
            let message = self.read_message(deadline).await?;
            if let Some(event) = self.apply_message(message)? {
                return Ok(Some(event));
            }
        }
    }

    async fn read_message(&mut self, deadline: Option<Instant>) -> Result<Received> {
        let received = async {
            tokio::select! {
                biased;
                message = self.inbox.recv() => {
                    message.ok_or_else(|| anyhow::anyhow!("subscriber receiver closed"))
                }
                _ = self.connection.closed() => anyhow::bail!("subscriber disconnected"),
            }
        };
        match deadline {
            Some(at) => tokio::time::timeout_at(at, received).await.map_err(|_| {
                anyhow::anyhow!("PUBLISH_DONE streams did not drain within deadline")
            })?,
            None => received.await,
        }
    }

    fn subscription_mut(&mut self, alias: u64) -> Result<&mut Subscription> {
        self.subscriptions
            .values_mut()
            .find(|s| s.alias == alias)
            .ok_or_else(|| anyhow::anyhow!("unknown track alias"))
    }

    fn apply_message(&mut self, message: Received) -> Result<Option<SubscriberEvent>> {
        match message {
            Received::Event(event) => Ok(Some(event)),
            // An early data stream can queue objects before its request succeeds.
            // Deliver them only if the request was accepted and is still pending.
            Received::FetchObject { request_id, object } => Ok(self
                .pending_fetches
                .get(&request_id)
                .map(|target| SubscriberEvent::Object {
                    track_alias: match *target {
                        FetchTarget::Fill(alias) => alias,
                        FetchTarget::Standalone => 0,
                    },
                    object,
                })),
            Received::StreamFinished { alias, event } => {
                self.subscription_mut(alias)?.finished_streams += 1;
                Ok(event)
            }
            Received::Done { alias, done } => {
                self.subscription_mut(alias)?.state = SubscriptionState::Draining {
                    done,
                    deadline: Instant::now() + DRAIN_TIMEOUT,
                };
                Ok(None)
            }
            Received::FetchFinished { request_id, reset } => {
                // Only subscription FILL streams count towards PUBLISH_DONE.
                match self.pending_fetches.remove(&request_id) {
                    Some(FetchTarget::Fill(alias)) => {
                        self.subscription_mut(alias)?.finished_streams += 1
                    }
                    Some(FetchTarget::Standalone) => {}
                    None => return Ok(None),
                }
                Ok(reset.map(|error_code| SubscriberEvent::FetchReset {
                    request_id,
                    error_code,
                }))
            }
            Received::Error(error) => Err(error),
        }
    }

    pub async fn subscribe_track(&mut self, track: &str) -> Result<u64> {
        if let Some(subscription) = self.subscriptions.get(track) {
            return Ok(subscription.alias);
        }
        self.open_subscription(track, false).await
    }

    async fn open_subscription(&mut self, track: &str, initial_fill: bool) -> Result<u64> {
        anyhow::ensure!(
            self.subscriptions.len() < MAX_RECEIVE_STREAMS,
            "too many subscriptions"
        );
        let request_id = self.request_ids.next()?;
        let (mut request, mut response) = self.connection.open_bi().await?.await?;
        request
            .write_all(&protocol::encode_subscribe(&protocol::Request {
                request_id,
                namespace: protocol::business_namespace(&self.namespace),
                track: track.as_bytes().to_vec(),
                track_alias: None,
                parameters: if initial_fill {
                    initial_fill_parameters()
                } else {
                    Vec::new()
                },
                track_properties: Vec::new(),
            })?)
            .await?;
        let (alias, parameters, properties) =
            protocol::decode_subscribe_ok(&read_control_message(&mut response).await?)?;
        self.routes.add_alias(alias)?;
        if initial_fill
            && parameters
                .iter()
                .any(|p| p.kind == standard::parameter::LARGEST_OBJECT)
        {
            self.routes
                .register_fetch(request_id, standard::GroupOrder::Ascending)?
                .commit();
            self.pending_fetches
                .insert(request_id, FetchTarget::Fill(alias));
        }
        self.subscriptions.insert(
            track.to_owned(),
            Subscription {
                alias,
                _request: request,
                properties,
                finished_streams: 0,
                state: SubscriptionState::Live,
            },
        );
        self.tasks
            .spawn(receive::subscription(response, alias, self.sender.clone()));
        Ok(alias)
    }

    /// Issues any standard FETCH form. The adapter assigns its own collision-free
    /// client request ID and installs stream routing before writing the request.
    pub async fn request_fetch(
        &mut self,
        mut fetch: protocol::Fetch,
        order: standard::GroupOrder,
    ) -> Result<u64> {
        use protocol::{Parameter, ParameterValue};
        anyhow::ensure!(
            self.pending_fetches.len() < MAX_RECEIVE_STREAMS,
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
        let bytes = protocol::encode_fetch(&fetch)?;
        let registration = self.routes.register_fetch(id, order)?;
        tokio::time::timeout(Duration::from_secs(10), async {
            let (mut request, mut response) = self.connection.open_bi().await?.await?;
            request.write_all(&bytes).await?;
            request.finish().await?;
            protocol::decode_fetch_ok(&read_control_message(&mut response).await?)?;
            read_all_stream(&mut response).await?;
            Ok::<_, anyhow::Error>(())
        })
        .await??;
        // next_event cannot run until this exclusive borrow returns. The
        // reader may already have queued FETCH completion by then.
        registration.commit();
        self.pending_fetches.insert(id, FetchTarget::Standalone);
        Ok(id)
    }

    pub fn connection(&self) -> &Connection {
        &self.connection
    }

    pub fn endpoint(&self) -> &Endpoint<EndpointClient> {
        &self.endpoint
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
                // The request ID may arrive separately from the FETCH type.
                stream.write_all(&bytes[..1]).await.unwrap();
                assert!(tokio::time::timeout(Duration::from_millis(20), peer.subscriber.next_event()).await.is_err());
                stream.write_all(&bytes[1..]).await.unwrap();
                assert!(matches!(peer.subscriber.next_event().await.unwrap(), Some(SubscriberEvent::Object { track_alias: 7, object: received }) if received == object));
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
            let routes = Arc::clone(&peer.subscriber.routes);
            assert!(std::thread::spawn(move || {
                let _guard = routes.aliases.lock().unwrap();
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
            // A cancelled FETCH must not keep the subscriber waiting after PUBLISH_DONE.
            let fetch = protocol::Fetch {
                request_id: 0,
                namespace: protocol::business_namespace(&peer.subscriber.namespace),
                track: b"video".to_vec(),
                parameters: vec![],
            };
            {
                let request = peer.subscriber.request_fetch(fetch, standard::GroupOrder::Ascending);
                tokio::pin!(request);
                assert!(futures_util::poll!(request.as_mut()).is_pending());
            }
            assert!(peer.subscriber.pending_fetches.is_empty());
            let mut late = peer.transport.connection.open_uni().await.unwrap().await.unwrap();
            let mut writer = standard::FetchWriter::new(2, standard::GroupOrder::Ascending, standard::Limits::default());
            let mut snapshot = writer.header_bytes().to_vec();
            writer.write_record(&standard::FetchRecord::Object(bytes().0), &mut snapshot).unwrap();
            late.write_all(&snapshot).await.unwrap();
            let _ = late.finish().await;
            done(&mut peer).await;
            assert!(tokio::time::timeout(Duration::from_millis(20), peer.subscriber.next_event()).await.is_err());
            assert!(matches!(peer.subscriber.subscriptions["video"].state, SubscriptionState::Draining { .. }));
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
