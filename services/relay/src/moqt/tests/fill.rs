use super::support::{key, loopback, object, stored, test_session};
use crate::moqt::{
    control::read_control, fetch::MAX_FILL_TASKS_PER_SUBSCRIPTION, handle_request, MoqtRelayState,
};
use moqcast_transport::moqt::{self as wire, protocol as p};
use std::{sync::Arc, time::Duration};
use wtransport::{stream::RecvStream, VarInt};

fn fill() -> p::Parameter {
    p::Parameter {
        kind: wire::parameter::FILL_PARAMETERS,
        value: p::ParameterValue::Parameters(vec![p::Parameter {
            kind: wire::parameter::LOCATION_FILTER,
            value: p::ParameterValue::LocationFilter(p::LocationFilter::None),
        }]),
    }
}

async fn read_fill(connection: &wtransport::Connection, id: u64) {
    let mut stream = connection.accept_uni().await.unwrap();
    let mut reader = wire::FetchReader::new(wire::GroupOrder::Ascending, wire::Limits::default());
    let mut records = Vec::new();
    let mut buffer = [0; 256];
    while let Some(n) = stream.read(&mut buffer).await.unwrap() {
        records.extend(reader.push(&buffer[..n]).unwrap());
    }
    reader.finish().unwrap();
    assert_eq!(reader.request_id(), Some(id));
    let objects = records
        .into_iter()
        .filter_map(|r| match r {
            wire::FetchRecord::Object(o) => Some(o),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(objects, vec![object(5, 0), object(5, 1)]);
}

async fn ack(recv: &mut RecvStream) {
    p::decode_request_ok(&read_control(recv).await.unwrap()).unwrap();
}

#[tokio::test]
async fn fill_initial_update_pause_resume_and_publish_done_count() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let (server, client, _se, _ce) = loopback().await;
        let state = Arc::new(MoqtRelayState::default());
        let key = key();
        let owner = uuid::Uuid::new_v4();
        {
            let mut registry = state.inner.lock().unwrap();
            registry.test_publish(key.clone(), owner);
            for id in 0..2 {
                registry.ingest(&key, owner, stored(5, id)).unwrap();
            }
        }
        let session = test_session(server.clone(), state.clone());
        let (mut send, mut recv) = client.open_bi().await.unwrap().await.unwrap();
        send.write_all(
            &p::encode_subscribe(&p::Request {
                request_id: 0,
                namespace: key.namespace.clone(),
                track: key.track.clone(),
                track_alias: None,
                parameters: vec![
                    p::Parameter {
                        kind: wire::parameter::LOCATION_FILTER,
                        value: p::ParameterValue::LocationFilter(p::LocationFilter::NextObject),
                    },
                    fill(),
                ],
                track_properties: vec![],
            })
            .unwrap(),
        )
        .await
        .unwrap();
        let (server_send, server_recv) = server.accept_bi().await.unwrap();
        let handler = tokio::spawn(handle_request(session, server_send, server_recv));
        p::decode_subscribe_ok(&read_control(&mut recv).await.unwrap()).unwrap();
        read_fill(&client, 0).await;
        // A paused request with FILL_PARAMETERS opens no stream; resuming alone also opens none.
        for (id, paused, with_fill) in [(2, 1, true), (4, 0, false)] {
            let mut parameters = vec![p::Parameter {
                kind: wire::parameter::PAUSED,
                value: p::ParameterValue::Uint8(paused),
            }];
            if with_fill {
                parameters.push(fill());
            }
            send.write_all(&p::encode_request_update(id, &parameters).unwrap())
                .await
                .unwrap();
            ack(&mut recv).await;
            assert!(
                tokio::time::timeout(Duration::from_millis(50), client.accept_uni())
                    .await
                    .is_err()
            );
        }
        // Each explicit fill uses its update's Request ID and does not inherit an old fill request.
        send.write_all(&p::encode_request_update(6, &[fill()]).unwrap())
            .await
            .unwrap();
        ack(&mut recv).await;
        read_fill(&client, 6).await;
        // An inherited NextObject filter selects an empty fill range.
        send.write_all(
            &p::encode_request_update(
                8,
                &[p::Parameter {
                    kind: wire::parameter::FILL_PARAMETERS,
                    value: p::ParameterValue::Parameters(vec![]),
                }],
            )
            .unwrap(),
        )
        .await
        .unwrap();
        ack(&mut recv).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(50), client.accept_uni())
                .await
                .is_err()
        );
        // An invalid relative fill range resets only that fill stream.
        send.write_all(
            &p::encode_request_update(
                10,
                &[p::Parameter {
                    kind: wire::parameter::FILL_PARAMETERS,
                    value: p::ParameterValue::Parameters(vec![p::Parameter {
                        kind: wire::parameter::LOCATION_FILTER,
                        value: p::ParameterValue::LocationFilter(p::LocationFilter::RelativeStart(
                            1,
                        )),
                    }]),
                }],
            )
            .unwrap(),
        )
        .await
        .unwrap();
        ack(&mut recv).await;
        // A reset can arrive before the QUIC stream header, so verify continued
        // subscription operation with another fill instead of requiring that reset's header.
        send.write_all(&p::encode_request_update(12, &[fill()]).unwrap())
            .await
            .unwrap();
        ack(&mut recv).await;
        read_fill(&client, 12).await;
        // Invalid updates return a request error and preserve the established subscription.
        send.write_all(&[2, 8, 14, 1, 33, 4, 5, 2, 0, 0])
            .await
            .unwrap();
        assert_eq!(
            p::decode_request_error(&read_control(&mut recv).await.unwrap())
                .unwrap()
                .code,
            0x11
        );
        send.write_all(
            &p::encode_request_update(
                16,
                &[p::Parameter {
                    kind: wire::parameter::SUBGROUP_FILTER,
                    value: p::ParameterValue::Bytes(vec![0, 0]),
                }],
            )
            .unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(
            p::decode_request_error(&read_control(&mut recv).await.unwrap())
                .unwrap()
                .code,
            0x36
        );
        send.write_all(
            &p::encode_request_update(
                18,
                &[p::Parameter {
                    kind: wire::parameter::SUBSCRIBER_PRIORITY,
                    value: p::ParameterValue::Uint8(9),
                }],
            )
            .unwrap(),
        )
        .await
        .unwrap();
        ack(&mut recv).await;
        state
            .inner
            .lock()
            .unwrap()
            .unregister_publication(&key, owner);
        let done = p::decode_publish_done(&read_control(&mut recv).await.unwrap()).unwrap();
        assert_eq!(done.stream_count, 4);
        handler.await.unwrap().unwrap();
        client.close(VarInt::from_u32(0), b"complete");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cancelling_subscription_resets_an_open_fill() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let (se, mut config) = super::support::loopback_endpoints();
        let mut transport = wtransport::config::QuicTransportConfig::default();
        transport.stream_receive_window(1024u32.into());
        transport.max_concurrent_uni_streams(2u32.into());
        config
            .quic_config_mut()
            .transport_config(Arc::new(transport));
        let ce = wtransport::Endpoint::client(config).unwrap();
        let (server, client) = super::support::connect_loopback(&se, &ce).await;
        let state = Arc::new(MoqtRelayState::default());
        let key = key();
        let owner = uuid::Uuid::new_v4();
        {
            let mut registry = state.inner.lock().unwrap();
            registry.test_publish(key.clone(), owner);
            let mut large = (*stored(5, 0)).clone();
            large.object.payload = wire::StreamPayload::copy_from_slice(&vec![42; 128 * 1024]);
            registry.ingest(&key, owner, Arc::new(large)).unwrap();
        }
        let session = test_session(server.clone(), state.clone());
        let (mut send, mut recv) = client.open_bi().await.unwrap().await.unwrap();
        send.write_all(
            &p::encode_subscribe(&p::Request {
                request_id: 0,
                namespace: key.namespace,
                track: key.track,
                track_alias: None,
                parameters: vec![fill()],
                track_properties: vec![],
            })
            .unwrap(),
        )
        .await
        .unwrap();
        let (server_send, server_recv) = server.accept_bi().await.unwrap();
        let handler = tokio::spawn(handle_request(session, server_send, server_recv));
        p::decode_subscribe_ok(&read_control(&mut recv).await.unwrap()).unwrap();
        let mut stream = client.accept_uni().await.unwrap();
        let mut header = [0; 2];
        stream.read_exact(&mut header).await.unwrap();
        assert_eq!(header, [5, 0]);

        // The initial transfer holds the only available uni stream. Error
        // responses waiting for stream credit must count toward the same cap.
        let held = state.fetch_slots.clone().try_acquire_many_owned(7).unwrap();
        let limit = MAX_FILL_TASKS_PER_SUBSCRIPTION as u64;
        for id in 1..limit {
            send.write_all(&p::encode_request_update(id * 2, &[fill()]).unwrap())
                .await
                .unwrap();
            ack(&mut recv).await;
        }
        drop(held);
        let pause = |value| p::Parameter {
            kind: wire::parameter::PAUSED,
            value: p::ParameterValue::Uint8(value),
        };
        send.write_all(&p::encode_request_update(limit * 2, &[pause(1), fill()]).unwrap())
            .await
            .unwrap();
        ack(&mut recv).await;
        send.write_all(&p::encode_request_update(limit * 2 + 2, &[pause(0), fill()]).unwrap())
            .await
            .unwrap();
        let error = p::decode_request_error(&read_control(&mut recv).await.unwrap()).unwrap();
        assert_eq!(error.code, wire::request_error::INTERNAL_ERROR);
        assert_eq!(state.fetch_slots.available_permits(), 7);

        // The rejected resume must leave the subscription paused.
        send.write_all(&p::encode_request_update(limit * 2 + 4, &[fill()]).unwrap())
            .await
            .unwrap();
        ack(&mut recv).await;
        recv.stop(VarInt::from_u32(1));
        let _ = send.reset(VarInt::from_u32(1));
        handler.await.unwrap().unwrap();
        let mut buffer = [0; 2048];
        loop {
            match stream.read(&mut buffer).await {
                Ok(Some(_)) => {}
                Err(wtransport::error::StreamReadError::Reset(_)) => break,
                other => panic!("fill was not reset: {other:?}"),
            }
        }
        assert_eq!(state.fetch_slots.available_permits(), 8);
        client.close(VarInt::from_u32(0), b"complete");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn resumed_fill_inherits_the_resolved_subscription_start() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let (server, client, _se, _ce) = loopback().await;
        let state = Arc::new(MoqtRelayState::default());
        let key = key();
        let owner = uuid::Uuid::new_v4();
        {
            let mut registry = state.inner.lock().unwrap();
            registry.test_publish(key.clone(), owner);
            for id in 0..2 {
                registry.ingest(&key, owner, stored(5, id)).unwrap();
            }
        }
        let session = test_session(server.clone(), state.clone());
        let (mut send, mut recv) = client.open_bi().await.unwrap().await.unwrap();
        send.write_all(
            &p::encode_subscribe(&p::Request {
                request_id: 0,
                namespace: key.namespace.clone(),
                track: key.track.clone(),
                track_alias: None,
                parameters: vec![
                    p::Parameter {
                        kind: wire::parameter::PAUSED,
                        value: p::ParameterValue::Uint8(1),
                    },
                    p::Parameter {
                        kind: wire::parameter::LOCATION_FILTER,
                        value: p::ParameterValue::LocationFilter(p::LocationFilter::NextObject),
                    },
                    fill(),
                ],
                track_properties: vec![],
            })
            .unwrap(),
        )
        .await
        .unwrap();
        let (server_send, server_recv) = server.accept_bi().await.unwrap();
        let handler = tokio::spawn(handle_request(session, server_send, server_recv));
        p::decode_subscribe_ok(&read_control(&mut recv).await.unwrap()).unwrap();
        state
            .inner
            .lock()
            .unwrap()
            .ingest(&key, owner, stored(5, 2))
            .unwrap();
        // Let the paused event be consumed; no live stream is opened.
        assert!(
            tokio::time::timeout(Duration::from_millis(50), client.accept_uni())
                .await
                .is_err()
        );
        send.write_all(
            &p::encode_request_update(
                2,
                &[
                    p::Parameter {
                        kind: wire::parameter::PAUSED,
                        value: p::ParameterValue::Uint8(0),
                    },
                    p::Parameter {
                        kind: wire::parameter::FILL_PARAMETERS,
                        value: p::ParameterValue::Parameters(vec![]),
                    },
                ],
            )
            .unwrap(),
        )
        .await
        .unwrap();
        ack(&mut recv).await;
        let mut stream = client.accept_uni().await.unwrap();
        let mut reader =
            wire::FetchReader::new(wire::GroupOrder::Ascending, wire::Limits::default());
        let mut records = vec![];
        let mut buffer = [0; 256];
        while let Some(n) = stream.read(&mut buffer).await.unwrap() {
            records.extend(reader.push(&buffer[..n]).unwrap());
        }
        reader.finish().unwrap();
        assert_eq!(reader.request_id(), Some(2));
        assert_eq!(records, vec![wire::FetchRecord::Object(object(5, 2))]);
        recv.stop(VarInt::from_u32(1));
        let _ = send.reset(VarInt::from_u32(1));
        handler.await.unwrap().unwrap();
        client.close(VarInt::from_u32(0), b"complete");
    })
    .await
    .unwrap();
}
