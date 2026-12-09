use super::support::{
    connect_loopback, key, loopback, loopback_endpoints, namespace, object, setup, start_relay,
};
use crate::moqt::{
    control::read_control, handle_moqt_connection, handle_request, MoqtRelayState, Session,
};
use moqcast_core::SessionRole;
use moqcast_transport::moqt::{self as wire, protocol as p};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use wtransport::VarInt;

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

#[tokio::test]
async fn actual_loopback_self_subscribe_fragmented_update_and_cancel() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let (server, client, _server_endpoint, _client_endpoint) = loopback().await;
        let (state, handler) = start_relay(server, SessionRole::Publisher);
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
                kind: wire::parameter::SUBSCRIBER_PRIORITY,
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
        // `MoqtRelayState` so the publisher's
        // `state.created.notify_waiters()` lands on the
        // subscriber's rendezvous loop.
        let state = Arc::new(MoqtRelayState::default());
        let (server, config) = loopback_endpoints();
        let client = wtransport::Endpoint::client(config).unwrap();
        let (sub_server, sub_client) = connect_loopback(&server, &client).await;
        let sub_handler = tokio::spawn(handle_moqt_connection(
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
                kind: wire::parameter::RENDEZVOUS_TIMEOUT,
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
        let (pub_server, pub_client) = connect_loopback(&server, &client).await;
        let pub_handler = tokio::spawn(handle_moqt_connection(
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
/// `tracing::debug!(%error,"MOQT request ended")` on every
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
                // Drive `handle_request` directly to assert its result.
                let session = Arc::new(Session::new(
                    server.clone(),
                    Arc::new(MoqtRelayState::default()),
                    &namespace(),
                    SessionRole::Subscriber,
                ));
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
                        kind: wire::parameter::RENDEZVOUS_TIMEOUT,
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
            !logs.contains("MOQT request ended"),
            "must not log 'MOQT request ended' for a normal subscriber disconnect \
                 (stop_recv={stop_recv}); captured: {logs:?}"
        );
        assert!(
            !logs.contains("publisher rendezvous timed out"),
            "must not attempt the rendezvous-timeout reject after a peer close \
                 (stop_recv={stop_recv}); captured: {logs:?}"
        );
    }
}
