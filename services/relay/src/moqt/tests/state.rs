use super::support::{key, loopback, object, poison, setup, start_relay};
use crate::moqt::{control::read_control, MoqtRelayState, StateUnavailable};
use moqcast_core::SessionRole;
use moqcast_transport::moqt::{self as wire, protocol as p};
use std::time::Duration;
use wtransport::VarInt;

#[test]
fn fetch_global_slots_are_bounded_and_reusable() {
    let state = MoqtRelayState::default();
    let slots = (0..8)
        .map(|_| state.fetch_slots.clone().try_acquire_owned().unwrap())
        .collect::<Vec<_>>();
    assert!(state.fetch_slots.clone().try_acquire_owned().is_err());
    drop(slots);
    assert_eq!(state.fetch_slots.available_permits(), 8);
}

#[test]
fn poisoned_counters_remain_available() {
    let state = MoqtRelayState::default();
    state.counters().ingested_objects = 3;
    poison(&state.stats);
    state.counters().ingested_objects += 1;
    assert_eq!(state.snapshot().unwrap().ingested_objects, 4);
}

#[test]
fn poisoned_registry_rejects_stats_snapshot() {
    let state = MoqtRelayState::default();
    poison(&state.inner);
    let error = state.snapshot().unwrap_err();
    assert!(matches!(
        error.downcast_ref(),
        Some(StateUnavailable("track registry"))
    ));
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
        let snapshot = state.snapshot().unwrap();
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
        assert!(track.total_enqueued_fanout_objects >= 1);
        // The top-level aggregate must mirror the per-track value.
        // /stats and the admin overview reconcile through the same
        // byte basis, so any drift here means the admin overview
        // shows zero queued fanout totals even when traffic is flowing.
        assert_eq!(
            snapshot.total_enqueued_fanout_objects, track.total_enqueued_fanout_objects,
            "top-level total_enqueued_fanout_objects must equal the sum of \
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
            subscriber.total_enqueued_objects >= 1,
            "total_enqueued_objects should reflect the 3 objects fanned out"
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
