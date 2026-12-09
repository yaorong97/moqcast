use super::support::{key, loopback, object, setup, start_relay};
use crate::moqt::{control::read_control, IO_TIMEOUT};
use moqcast_core::SessionRole;
use moqcast_transport::moqt::{self as wire, protocol as p, Location, Property, PropertyValue};
use std::time::Duration;
use wtransport::VarInt;

#[tokio::test]
async fn actual_loopback_publish_multiframe_fetch_without_initial_subscribe() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let (server, client, _server_endpoint, _client_endpoint) = loopback().await;
        let (state, handler) = start_relay(server, SessionRole::Publisher);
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
        let mut expected = [object(3, 0), object(3, 1), object(3, 2)];
        expected[2].payload = (0..120_000)
            .map(|i| (i % 251) as u8)
            .collect::<Vec<_>>()
            .into();
        for object in &expected {
            writer.write_object(object, &mut bytes).unwrap();
        }
        let mut objects = client.open_uni().await.unwrap().await.unwrap();
        for chunk in bytes[..18].chunks(3) {
            objects.write_all(chunk).await.unwrap();
        }
        objects.write_all(&bytes[18..]).await.unwrap();
        objects.finish().await.unwrap();
        // Wait on the actual ingest boundary, not an arbitrary sleep.
        loop {
            if state
                .inner
                .lock()
                .unwrap()
                .track_metadata(&key)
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
        let fetch = p::Fetch {
            request_id: 2,
            namespace: key.namespace.clone(),
            track: key.track.clone(),
            parameters: vec![p::Parameter {
                kind: wire::parameter::LOCATION_FILTER,
                value: p::ParameterValue::LocationFilter(p::LocationFilter::GroupRange {
                    start: Location {
                        group_id: 3,
                        object_id: 0,
                    },
                    end_group_delta: 0,
                }),
            }],
        };
        fetch_send
            .write_all(&p::encode_fetch(&fetch).unwrap())
            .await
            .unwrap();
        let ok = p::decode_fetch_ok(&read_control(&mut fetch_recv).await.unwrap()).unwrap();
        assert!(ok
            .parameters
            .iter()
            .any(|p| p.kind == wire::parameter::LARGEST_OBJECT
                && p.value
                    == p::ParameterValue::Location(Location {
                        group_id: 3,
                        object_id: 2
                    })));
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
        assert_eq!(received, expected);
        let stats = state.snapshot().unwrap();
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
async fn actual_loopback_subscriber_token_cannot_publish_and_auth_is_exact_tuple() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let (server, client, _server_endpoint, _client_endpoint) = loopback().await;
        let (_state, handler) = start_relay(server, SessionRole::Subscriber);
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
        let fetch = p::Fetch {
            request_id: 2,
            namespace,
            track: key.track,
            parameters: vec![],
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
        let (_state, handler) = start_relay(server, SessionRole::Publisher);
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
        let (_state, handler) = start_relay(server, SessionRole::Publisher);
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

        // Require an explicit protocol close. An unresponsive connection must
        // fail this test rather than being mistaken for a successful teardown.
        let error = tokio::time::timeout(Duration::from_secs(5), client.closed())
            .await
            .expect("incomplete object header must close the connection");
        let wtransport::error::ConnectionError::ApplicationClosed(close) = error else {
            panic!("expected application protocol close, got {error:?}");
        };
        assert_eq!(
            close.code(),
            VarInt::from_u32(wire::session_error::MALFORMED_OBJECT)
        );
        assert_eq!(close.reason(), b"invalid object stream");

        // Clean up.
        drop(objects);
        drop(client);
        let _ = handler.await.expect("connection handler did not panic");
    })
    .await
    .expect("test did not finish within 25s");
}
