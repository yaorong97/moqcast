use super::support::*;
use crate::peer::{
    bridge::{connect_publisher, connect_subscriber},
    Direction, PeerManager,
};
use axum::http::StatusCode;
use moqcast_transport::moqt::{Object, ObjectStatus};
use std::{sync::Arc, time::Duration};

#[tokio::test]
async fn http_pull_forwards_and_stops_without_restarting_relay() {
    forward_and_stop(Direction::Pull).await;
}

#[tokio::test]
async fn http_push_forwards_and_stops_without_restarting_relay() {
    forward_and_stop(Direction::Push).await;
}

async fn forward_and_stop(direction: Direction) {
    bounded(async {
        let source = Relay::new();
        let destination = Relay::new();
        let local = if direction == Direction::Pull {
            &destination
        } else {
            &source
        };
        let remote = if direction == Direction::Pull {
            &source
        } else {
            &destination
        };
        let manager = Arc::new(PeerManager::new(local.address, None));
        let (base, _api) = api(manager).await;
        let client = reqwest::Client::new();
        let url = format!("{base}/video-rule");
        let rule = spec(direction, remote.url());
        let mut publisher = connect_publisher(&source.url(), &namespace(), None)
            .await
            .unwrap();
        let track = moqcast_core::TrackName("video".into());
        let object = Object {
            group_id: 1,
            object_id: 0,
            subgroup_id: Some(0),
            priority: 32,
            status: ObjectStatus::Normal,
            properties: vec![],
            payload: b"relay-forward-test".as_slice().into(),
        };
        publisher.publish(&track, &[]).await.unwrap();

        assert_eq!(
            client.put(&url).json(&rule).send().await.unwrap().status(),
            StatusCode::CREATED
        );
        wait_for_state(&client, &url, "forwarding").await;

        let mut viewer = connect_subscriber(&destination.url(), &namespace(), "video", None)
            .await
            .unwrap();
        publisher.send(&track, &object).await.unwrap();
        publisher.finish_subgroup(&track, 1, 0).await.unwrap();
        assert_eq!(viewer.next().await.unwrap().payload, object.payload);
        drop(viewer);
        assert_eq!(
            client.delete(&url).send().await.unwrap().status(),
            StatusCode::NO_CONTENT
        );
        assert_eq!(
            client.delete(&url).send().await.unwrap().status(),
            StatusCode::NO_CONTENT
        );
        assert_eq!(
            client.get(&url).send().await.unwrap().status(),
            StatusCode::NOT_FOUND
        );
        until(|| {
            source.state.snapshot().unwrap().active_subscribers == 0
                && destination.state.snapshot().unwrap().active_publishers == 0
        })
        .await;
        assert_eq!(source.state.snapshot().unwrap().active_publishers, 1);
        assert_eq!(
            client.put(&url).json(&rule).send().await.unwrap().status(),
            StatusCode::CREATED
        );
        wait_for_state(&client, &url, "forwarding").await;
        assert_eq!(
            client.delete(&url).send().await.unwrap().status(),
            StatusCode::NO_CONTENT
        );
        publisher.endpoint().close(0u32.into(), b"test complete");
    })
    .await;
}

#[tokio::test]
async fn failed_forwarding_retries_and_can_be_deleted_during_backoff() {
    bounded(async {
        let local = Relay::new();
        let manager = Arc::new(PeerManager::new(local.address, None));
        let (base, _api) = api(manager).await;
        let client = reqwest::Client::new();
        let url = format!("{base}/retry-rule");
        let rule = spec(Direction::Push, "https://127.0.0.1:1/moq".into());
        assert_eq!(
            client.put(&url).json(&rule).send().await.unwrap().status(),
            StatusCode::CREATED
        );
        let status = wait_for_state(&client, &url, "retrying").await;
        assert!(status["last_error"].as_str().is_some());
        // Observe another attempt, so this also verifies retry scheduling.
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let next = wait_for_state(&client, &url, "retrying").await;
                if next["attempts"].as_u64().unwrap() > status["attempts"].as_u64().unwrap() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("another forwarding attempt within deadline");
        assert_eq!(
            client.delete(&url).send().await.unwrap().status(),
            StatusCode::NO_CONTENT
        );
        tokio::time::sleep(Duration::from_millis(350)).await;
        assert_eq!(
            client.get(&url).send().await.unwrap().status(),
            StatusCode::NOT_FOUND
        );
        until(|| local.state.snapshot().unwrap().active_subscribers == 0).await;
    })
    .await;
}

#[tokio::test]
async fn pull_preserves_live_subgroups_properties_and_publication_end() {
    live_subgroups_and_publication_end(Direction::Pull).await;
}

#[tokio::test]
async fn push_preserves_live_subgroups_properties_and_publication_end() {
    live_subgroups_and_publication_end(Direction::Push).await;
}

fn object(group_id: u64, subgroup_id: u64, object_id: u64) -> Object {
    Object {
        group_id,
        object_id,
        subgroup_id: Some(subgroup_id),
        priority: 32,
        status: ObjectStatus::Normal,
        properties: vec![moqcast_transport::moqt::Property {
            kind: 100,
            value: moqcast_transport::moqt::PropertyValue::VarInt(7),
        }],
        payload: format!("{group_id}/{subgroup_id}/{object_id}")
            .into_bytes()
            .into(),
    }
}

async fn live_subgroups_and_publication_end(direction: Direction) {
    use moqcast_client::SubscriberEvent;
    use moqcast_transport::moqt::{Property, PropertyValue};
    bounded(async {
        let source = Relay::new();
        let destination = Relay::new();
        let (local, remote) = match direction {
            Direction::Pull => (&destination, &source),
            Direction::Push => (&source, &destination),
        };
        let (base, _api) = api(Arc::new(PeerManager::new(local.address, None))).await;
        let client = reqwest::Client::new();
        let url = format!("{base}/live");
        let track = moqcast_core::TrackName("video".into());
        let properties = vec![Property { kind: 14, value: PropertyValue::VarInt(32) },
            Property { kind: 101, value: PropertyValue::Bytes(b"opaque-track-metadata".to_vec()) }];
        let mut publisher = connect_publisher(&source.url(), &namespace(), None).await.unwrap();
        publisher.publish(&track, &properties).await.unwrap();
        assert_eq!(client.put(&url).json(&spec(direction, remote.url())).send().await.unwrap().status(), StatusCode::CREATED);
        wait_for_state(&client, &url, "forwarding").await;
        let mut viewer = connect_subscriber(&destination.url(), &namespace(), "video", None).await.unwrap();
        assert_eq!(viewer.track_properties("video").unwrap(), properties);

        // Far beyond the publisher's 32-open-stream limit, with multiple
        // objects and subgroups in every group. FIN must release each stream.
        for group in 1..=80 {
            for subgroup in 0..2 {
                for offset in 0..2 {
                    let sent = object(group, subgroup, subgroup * 2 + offset);
                    publisher.send(&track, &sent).await.unwrap();
                    match viewer.next_event().await.unwrap().unwrap() {
                        SubscriberEvent::Object { object, .. } => assert_eq!(object, sent),
                        event => panic!("expected object, got {event:?}"),
                    }
                }
                publisher.finish_subgroup(&track, group, subgroup).await.unwrap();
                assert!(matches!(viewer.next_event().await.unwrap(), Some(SubscriberEvent::SubgroupFin { group_id, subgroup_id, .. }) if group_id == group && subgroup_id == subgroup));
            }
        }
        // Ensure the reset follows a delivered object, so it cannot overtake
        // an unread stream header on any of the three network hops.
        let sent = object(81, 0, 0);
        publisher.send(&track, &sent).await.unwrap();
        assert_eq!(viewer.next().await.unwrap(), sent);
        publisher.reset_subgroup(&track, 81, 0, 42).unwrap();
        assert!(matches!(viewer.next_event().await.unwrap(), Some(SubscriberEvent::SubgroupReset { group_id: 81, subgroup_id: 0, .. })));
        assert!(publisher.send(&track, &sent).await.is_err(), "a reset subgroup must stay retired");
        // End immediately after writing a large tail. PUBLISH_DONE must wait
        // for objects/FIN even when the subscription control stream wins.
        let mut tail = object(82, 0, 0);
        tail.payload = vec![0x5a; 256 * 1024].into();
        publisher.send(&track, &tail).await.unwrap();
        publisher.finish().await.unwrap();
        assert_eq!(viewer.next().await.unwrap(), tail);
        assert!(matches!(viewer.next_event().await.unwrap(), Some(SubscriberEvent::SubgroupFin { group_id: 82, .. })));
        assert!(matches!(viewer.next_event().await.unwrap(), Some(SubscriberEvent::PublishDone { .. })));
        assert!(viewer.next().await.is_none());
        assert!(tokio::time::timeout(Duration::from_millis(20), publisher.connection().closed()).await.is_err(), "publication end must be observed while source connection stays open");
        until(|| destination.state.snapshot().unwrap().active_publishers == 0).await;
        let state = wait_for_state(&client, &url, "retrying").await;
        assert!(state["attempts"].as_u64().unwrap() >= 1);
        assert_eq!(state["forwarded_objects"].as_u64().unwrap(), 322);
        assert_eq!(client.delete(&url).send().await.unwrap().status(), StatusCode::NO_CONTENT);
    }).await;
}

#[tokio::test]
async fn pull_recovers_after_destination_restart_and_source_republication() {
    reconnect(Direction::Pull).await;
}

#[tokio::test]
async fn push_recovers_after_destination_restart_and_source_republication() {
    reconnect(Direction::Push).await;
}

async fn reconnect(direction: Direction) {
    bounded(async {
        let source = Relay::new();
        let mut destination = Relay::new();
        let (local_addr, remote_url) = match direction {
            Direction::Pull => (destination.address, source.url()),
            Direction::Push => (source.address, destination.url()),
        };
        let (base, _api) = api(Arc::new(PeerManager::new(local_addr, None))).await;
        let client = reqwest::Client::new();
        let url = format!("{base}/recovery");
        let track = moqcast_core::TrackName("video".into());
        let mut publisher = connect_publisher(&source.url(), &namespace(), None)
            .await
            .unwrap();
        let first = object(1, 0, 0);
        publisher.publish(&track, &[]).await.unwrap();
        assert_eq!(
            client
                .put(&url)
                .json(&spec(direction, remote_url))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::CREATED
        );
        let before = wait_for_state(&client, &url, "forwarding").await;
        let mut viewer = connect_subscriber(&destination.url(), &namespace(), "video", None)
            .await
            .unwrap();
        publisher.send(&track, &first).await.unwrap();
        publisher.finish_subgroup(&track, 1, 0).await.unwrap();
        assert_eq!(viewer.next().await.unwrap(), first);
        drop(viewer);
        // No new source objects: destination disconnect must still trigger retry.
        destination.stop().await;
        wait_for_state(&client, &url, "retrying").await;
        destination = Relay::bind(destination.address);
        let after = wait_for_state(&client, &url, "forwarding").await;
        assert!(after["attempts"].as_u64().unwrap() > before["attempts"].as_u64().unwrap());
        let mut viewer = connect_subscriber(&destination.url(), &namespace(), "video", None)
            .await
            .unwrap();
        let resumed = object(2, 0, 0);
        publisher.send(&track, &resumed).await.unwrap();
        publisher.finish_subgroup(&track, 2, 0).await.unwrap();
        assert_eq!(viewer.next().await.unwrap(), resumed);
        drop(viewer);
        // A source disappears and republishes the same namespace/track with
        // different properties. The unchanged rule must discover both anew.
        publisher.endpoint().close(0u32.into(), b"source failure");
        until(|| {
            source.state.snapshot().unwrap().active_publishers == 0
                && destination.state.snapshot().unwrap().active_publishers == 0
        })
        .await;
        wait_for_state(&client, &url, "retrying").await;
        let mut replacement = connect_publisher(&source.url(), &namespace(), None)
            .await
            .unwrap();
        let props = vec![moqcast_transport::moqt::Property {
            kind: 101,
            value: moqcast_transport::moqt::PropertyValue::Bytes(b"new generation".to_vec()),
        }];
        replacement.publish(&track, &props).await.unwrap();
        wait_for_state(&client, &url, "forwarding").await;
        let mut viewer = connect_subscriber(&destination.url(), &namespace(), "video", None)
            .await
            .unwrap();
        assert_eq!(viewer.track_properties("video").unwrap(), props);
        let second = object(3, 0, 0);
        replacement.send(&track, &second).await.unwrap();
        replacement.finish_subgroup(&track, 3, 0).await.unwrap();
        assert_eq!(viewer.next().await.unwrap(), second);
        assert_eq!(
            client.delete(&url).send().await.unwrap().status(),
            StatusCode::NO_CONTENT
        );
        until(|| {
            source.state.snapshot().unwrap().active_subscribers == 0
                && destination.state.snapshot().unwrap().active_publishers == 0
        })
        .await;
    })
    .await;
}
