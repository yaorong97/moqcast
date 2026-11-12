// White-box Relay tests: storage/unit coverage and real loopback QUIC integration.
// Kept as a child module of `standard` so private protocol state remains testable.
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
    assert!(matches!(&records[1],wire::FetchRecord::Object(o) if o.payload==object(8,2).payload));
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
            std::future::poll_fn(|cx| std::task::Poll::Ready(finishing.as_mut().poll(cx))).await;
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
        let (mut publish_send, mut publish_recv) = client.open_bi().await.unwrap().await.unwrap();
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
        let stats = state.snapshot();
        assert_eq!(stats.replay_objects, 3);
        assert_eq!(
            stats.replay_bytes,
            received
                .iter()
                .map(|object| object.payload.len() as u64)
                .sum::<u64>()
        );
        assert_eq!(stats.replay_groups.len(), 1);
        assert_eq!(stats.replay_groups[0].objects, 3);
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
        let (mut publish_send, mut publish_recv) = client.open_bi().await.unwrap().await.unwrap();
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
        let (_alias, _params, _props) = p::decode_subscribe_ok(&reply).expect("SUBSCRIBE_OK frame");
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
        let (mut publish_send, mut publish_recv) = client.open_bi().await.unwrap().await.unwrap();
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
        let (mut publish_send, mut publish_recv) = client.open_bi().await.unwrap().await.unwrap();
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
        let (mut publish_send, mut publish_recv) = client.open_bi().await.unwrap().await.unwrap();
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

fn test_session(connection: Connection, state: Arc<StandardRelayState>) -> Arc<Session> {
    Arc::new(Session {
        connection,
        state,
        namespace: p::business_namespace(&namespace()),
        role: SessionRole::Publisher,
        id: uuid::Uuid::new_v4(),
        requests: Mutex::new(HashSet::new()),
        aliases: Mutex::new(HashMap::new()),
        retired_aliases: Mutex::new(HashSet::new()),
        subscriptions: Mutex::new(HashMap::new()),
        next_alias: std::sync::atomic::AtomicU64::new(0),
        fetches: std::sync::atomic::AtomicUsize::new(0),
    })
}

#[tokio::test]
async fn republish_resets_cache_location_and_properties_as_one_generation() {
    let (server, _client, _se, _ce) = loopback().await;
    let state = Arc::new(StandardRelayState::default());
    let session = test_session(server, state.clone());
    let key = key();
    let mut request = p::Request {
        request_id: 0,
        namespace: key.namespace.clone(),
        track: key.track.clone(),
        track_alias: Some(0),
        parameters: vec![],
        track_properties: vec![Property {
            kind: 101,
            value: PropertyValue::Bytes(b"old-codec".to_vec()),
        }],
    };
    let first = uuid::Uuid::new_v4();
    let publication =
        Publication::register(session.clone(), key.clone(), 0, first, &request).unwrap();
    state
        .inner
        .lock()
        .unwrap()
        .ingest(&key, first, stored(1, 0))
        .unwrap();
    let old_snapshot = state
        .inner
        .lock()
        .unwrap()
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
    drop(publication);
    request.track_properties = vec![Property {
        kind: 101,
        value: PropertyValue::Bytes(b"new-codec".to_vec()),
    }];
    let second = uuid::Uuid::new_v4();
    let _replacement = Publication::register(session, key.clone(), 1, second, &request).unwrap();
    assert_eq!(
        state.inner.lock().unwrap().snapshot(&key).unwrap().largest,
        None
    );
    assert!(state.snapshot().replay_groups.is_empty());
    let mut replacement_object = (*stored(1, 0)).clone();
    replacement_object.object.payload = b"new-camera-frame".to_vec();
    assert!(state
        .inner
        .lock()
        .unwrap()
        .ingest(&key, second, Arc::new(replacement_object))
        .unwrap());
    let snapshot = state
        .inner
        .lock()
        .unwrap()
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
    assert_eq!(snapshot.generation, second);
    assert_eq!(snapshot.properties, request.track_properties);
    assert_eq!(snapshot.objects[0].object.payload, b"new-camera-frame");
    assert_eq!(old_snapshot.generation, first);
    assert_eq!(
        old_snapshot.objects[0].object.payload,
        stored(1, 0).object.payload
    );
    assert_ne!(old_snapshot.properties, snapshot.properties);
}

#[test]
fn full_fin_queue_records_forced_disconnect() {
    let (mut registry, owner, key) = registry();
    let (sender, mut receiver) = mpsc::channel(1);
    registry.test_add_listener(&key, sender, uuid::Uuid::new_v4(), 0);
    registry.open_stream(&key, owner, 1, 7).unwrap();
    registry.ingest(&key, owner, stored(1, 0)).unwrap();
    registry.finish_stream(&key, owner, 1, 7);
    assert_eq!(registry.test_listener_count(&key), 0);
    assert_eq!(registry.test_cumulative().dropped_subscribers, 1);
    assert_eq!(registry.test_cumulative().slow_subscriber_disconnects, 1);
    assert!(receiver.try_recv().is_ok());
    assert!(matches!(
        receiver.try_recv(),
        Err(mpsc::error::TryRecvError::Disconnected)
    ));
}

#[tokio::test]
async fn duplicate_datagrams_preserve_global_and_track_ingress_totals() {
    let (server, _client, _se, _ce) = loopback().await;
    let state = Arc::new(StandardRelayState::default());
    let session = test_session(server, state.clone());
    let key = key();
    let owner = uuid::Uuid::new_v4();
    state.inner.lock().unwrap().test_publish(key.clone(), owner);
    session
        .aliases
        .lock()
        .unwrap()
        .insert(1, (Arc::new(key), owner));
    let mut object = object(1, 0);
    object.subgroup_id = None;
    let datagram = wire::Datagram {
        track_alias: 1,
        priority: Some(37),
        object,
        zero_object_id: false,
        end_of_group: false,
        status_present: false,
    };
    ingest_datagram(&session, datagram.clone()).unwrap();
    ingest_datagram(&session, datagram).unwrap();
    let snapshot = state.snapshot();
    assert_eq!(snapshot.ingested_objects, 1);
    assert_eq!(snapshot.track_stats[0].ingested_objects, 1);
}

#[tokio::test]
async fn fetch_cancel_during_open_uni_releases_global_slot() {
    let identity = wtransport::Identity::self_signed(["127.0.0.1"]).unwrap();
    let digest = identity.certificate_chain().as_slice()[0].hash();
    let se = wtransport::Endpoint::server(
        wtransport::ServerConfig::builder()
            .with_bind_address("127.0.0.1:0".parse().unwrap())
            .with_identity(identity)
            .build(),
    )
    .unwrap();
    let mut client_config = wtransport::ClientConfig::builder()
        .with_bind_address("127.0.0.1:0".parse().unwrap())
        .with_server_certificate_hashes([digest])
        .build();
    let mut transport = wtransport::config::QuicTransportConfig::default();
    transport.max_concurrent_uni_streams(3u32.into());
    client_config
        .quic_config_mut()
        .transport_config(Arc::new(transport));
    let ce = wtransport::Endpoint::client(client_config).unwrap();
    let url = format!("https://{}/moq", se.local_addr().unwrap());
    let (server, client) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(
            async { se.accept().await.await.unwrap().accept().await.unwrap() },
            ce.connect(url)
        )
    })
    .await
    .expect("connection setup");
    let client = client.unwrap();
    let mut occupied_streams = Vec::new();
    for _ in 0..2 {
        let mut occupied = server.open_uni().await.unwrap().await.unwrap();
        occupied.write_all(b"hold").await.unwrap();
        occupied_streams.push(occupied);
    }
    let state = Arc::new(StandardRelayState::default());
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
    let fetch = p::Fetch::Standalone {
        request_id: 0,
        namespace: key.namespace,
        track: key.track,
        start: Location {
            group_id: 1,
            object_id: 0,
        },
        end: Location {
            group_id: 1,
            object_id: 0,
        },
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

#[tokio::test]
async fn joining_fetch_rejects_replaced_publication_generation() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let (server, client, _se, _ce) = loopback().await;
        let state = Arc::new(StandardRelayState::default());
        let session = test_session(server.clone(), state.clone());
        let key = key();
        let old_generation = uuid::Uuid::new_v4();
        session.subscriptions.lock().unwrap().insert(
            0,
            Joining {
                key: key.clone(),
                generation: old_generation,
                location: Some(Location {
                    group_id: 1,
                    object_id: 0,
                }),
                forward: true,
            },
        );
        let new_generation = uuid::Uuid::new_v4();
        {
            let mut registry = state.inner.lock().unwrap();
            registry.test_publish(key.clone(), new_generation);
            registry.ingest(&key, new_generation, stored(1, 0)).unwrap();
        }
        let (mut request, mut response) = client.open_bi().await.unwrap().await.unwrap();
        request.write_all(b"s").await.unwrap();
        let (send, mut recv) = server.accept_bi().await.unwrap();
        recv.read_exact(&mut [0; 1]).await.unwrap();
        let fetch = p::Fetch::RelativeJoining {
            request_id: 2,
            joining_request_id: 0,
            joining_start_groups: 0,
            parameters: vec![],
        };
        let (result, bytes) = tokio::join!(
            fetch_request(session, send, recv, fetch),
            read_control(&mut response)
        );
        result.unwrap();
        assert_eq!(p::decode_request_error(&bytes.unwrap()).unwrap().code, 0x1b);
        assert_eq!(state.fetch_slots.available_permits(), 8);
    })
    .await
    .unwrap();
}
