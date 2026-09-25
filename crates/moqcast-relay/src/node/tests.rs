use super::{
    fanout::broadcast_object,
    moqt_session::SessionParams,
    publisher::{release_publisher, try_acquire_publisher},
    state::{RelayState, SubscriberHandle, SubscriberRegistry},
    stats::{stats_handler, RelayTrackStats},
    subscriber_queue::SubscriberQueue,
};
use axum::{extract::State, Json};
use moqcast_core::{
    dev_media_token, sign_media_token, MediaTokenClaims, Namespace, ObjectPriority, SessionRole,
    TrackName,
};
use moqcast_transport::MediaObject;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use uuid::Uuid;

#[tokio::test]
async fn stats_endpoint_keeps_its_flat_wire_contract() {
    let state = Arc::new(RelayState::default());
    {
        let mut stats = state.stats.lock().await;
        stats.publisher_connections = 1;
        stats.subscriber_connections = 2;
        stats.active_publishers = 3;
        stats.active_subscribers = 4;
        stats.ingested_objects = 5;
        stats.ingested_bytes = 6;
        stats.fanout_objects = 7;
        stats.fanout_bytes = 8;
        stats.replay_objects = 9;
        stats.replay_bytes = 10;
        stats.dropped_subscribers = 11;
        stats.queued_fanout_objects = 12;
        stats.subscriber_queue_dropped_delta = 13;
        stats.subscriber_queue_dropped_non_delta = 14;
        stats.slow_subscribers = 15;
        stats.slow_subscriber_disconnects = 16;
        stats.ingested_datagram_objects = 17;
        stats.ingested_datagram_bytes = 18;
        stats.fanout_datagram_objects = 19;
        stats.fanout_datagram_send_failures = 20;
        stats.fanout_stream_objects = 21;
        stats.tracks.insert(
            "tenant/demo/room/live_123/publisher/web_pub/track/camera/main/video".to_string(),
            RelayTrackStats {
                namespace: "tenant/demo/room/live_123/publisher/web_pub".to_string(),
                track: "camera/main/video".to_string(),
                ingested_objects: 22,
                ingested_bytes: 23,
                fanout_objects: 24,
                fanout_bytes: 25,
                queued_fanout_objects: 26,
                subscriber_queue_dropped_delta: 27,
                subscriber_queue_dropped_non_delta: 28,
                slow_subscribers: 29,
                ingested_datagram_objects: 30,
                ingested_datagram_bytes: 31,
                fanout_datagram_objects: 32,
                fanout_datagram_send_failures: 33,
                fanout_stream_objects: 34,
            },
        );
    }

    let Json(response) = stats_handler(State(state)).await;
    let encoded = serde_json::to_value(response).expect("serialize relay stats response");

    assert_eq!(
        encoded,
        serde_json::json!({
            "schema_version": 1,
            "publisher_connections": 1,
            "subscriber_connections": 2,
            "active_publishers": 3,
            "active_subscribers": 4,
            "ingested_objects": 5,
            "ingested_bytes": 6,
            "fanout_objects": 7,
            "fanout_bytes": 8,
            "replay_objects": 9,
            "replay_bytes": 10,
            "dropped_subscribers": 11,
            "queued_fanout_objects": 12,
            "subscriber_queue_dropped_delta": 13,
            "subscriber_queue_dropped_non_delta": 14,
            "slow_subscribers": 15,
            "slow_subscriber_disconnects": 16,
            "ingested_datagram_objects": 17,
            "ingested_datagram_bytes": 18,
            "fanout_datagram_objects": 19,
            "fanout_datagram_send_failures": 20,
            "fanout_stream_objects": 21,
            "replay_groups": [],
            "track_stats": [{
                "namespace": "tenant/demo/room/live_123/publisher/web_pub",
                "track": "camera/main/video",
                "ingested_objects": 22,
                "ingested_bytes": 23,
                "fanout_objects": 24,
                "fanout_bytes": 25,
                "queued_fanout_objects": 26,
                "subscriber_queue_dropped_delta": 27,
                "subscriber_queue_dropped_non_delta": 28,
                "slow_subscribers": 29,
                "ingested_datagram_objects": 30,
                "ingested_datagram_bytes": 31,
                "fanout_datagram_objects": 32,
                "fanout_datagram_send_failures": 33,
                "fanout_stream_objects": 34,
            }],
            "subscriber_stats": [],
        })
    );
}

#[test]
fn parses_dev_media_token_fields() {
    let namespace = Namespace {
        tenant_id: "demo".to_string(),
        room_id: moqcast_core::RoomId("live_123".to_string()),
        publisher_id: moqcast_core::UserId("web_pub".to_string()),
    };
    let raw_token = dev_media_token(Uuid::new_v4(), SessionRole::Publisher, &namespace);
    let token = SessionParams::parse(&format!("/moq?token={raw_token}"), None)
        .expect("parse token")
        .token;

    assert!(matches!(token.role, SessionRole::Publisher));
    assert_eq!(token.namespace.tenant_id, "demo");
    assert_eq!(token.namespace.room_id.0, "live_123");
    assert_eq!(token.namespace.publisher_id.0, "web_pub");
}

#[test]
fn rejects_role_mismatch_between_url_and_token() {
    let error = SessionParams::parse(
        "/moq?role=subscriber&token=mcdev.role=publisher;tenant=demo;room=live_123;publisher=web_pub;session=00000000-0000-0000-0000-000000000000",
        None,
    )
    .expect_err("reject role mismatch");

    assert!(error.to_string().contains("subscriber token"));
}

#[test]
fn signed_token_requires_matching_relay_secret() {
    let raw_token = sign_media_token(
        &MediaTokenClaims {
            session_id: Uuid::new_v4(),
            role: SessionRole::Publisher,
            tenant_id: "demo".to_string(),
            room_id: "live_123".to_string(),
            publisher_id: "web_pub".to_string(),
            exp: u64::MAX,
        },
        "shared-secret",
    )
    .expect("sign token");

    assert!(
        SessionParams::parse(&format!("/moq?token={raw_token}"), Some("shared-secret")).is_ok()
    );
    assert!(
        SessionParams::parse(&format!("/moq?token={raw_token}"), Some("wrong-secret")).is_err()
    );
}

fn namespace(room_id: &str, publisher_id: &str) -> Namespace {
    Namespace {
        tenant_id: "demo".to_string(),
        room_id: moqcast_core::RoomId(room_id.to_string()),
        publisher_id: moqcast_core::UserId(publisher_id.to_string()),
    }
}

#[tokio::test]
async fn publisher_lock_is_scoped_to_namespace() {
    let state = RelayState::default();
    let first = namespace("room-a", "publisher-a");
    let other_room = namespace("room-b", "publisher-a");
    let duplicate = namespace("room-a", "publisher-a");

    assert!(try_acquire_publisher(&state, &first).await);
    assert!(try_acquire_publisher(&state, &other_room).await);
    assert!(!try_acquire_publisher(&state, &duplicate).await);
    release_publisher(&state, &first).await;
    assert!(try_acquire_publisher(&state, &duplicate).await);
}

#[tokio::test]
async fn fanout_is_isolated_by_namespace() {
    let state = Arc::new(RelayState::default());
    let first_namespace = namespace("room-a", "publisher-a");
    let other_namespace = namespace("room-b", "publisher-b");
    let track = TrackName("camera/main/video".to_string());
    let first_queue = Arc::new(SubscriberQueue::new());
    let other_queue = Arc::new(SubscriberQueue::new());
    {
        let mut subscribers = state.subscribers.lock().await;
        subscribers.insert(
            1,
            SubscriberHandle {
                queue: Arc::clone(&first_queue),
                namespace: first_namespace.clone(),
                track: track.clone(),
                track_alias: 1,
                connected_at: Instant::now(),
            },
        );
        subscribers.insert(
            2,
            SubscriberHandle {
                queue: Arc::clone(&other_queue),
                namespace: other_namespace,
                track: track.clone(),
                track_alias: 1,
                connected_at: Instant::now(),
            },
        );
    }

    broadcast_object(
        &state,
        &first_namespace,
        MediaObject {
            header: moqcast_core::MediaObjectHeader {
                track,
                group_id: 1,
                object_id: 0,
                sequence: 1,
                timing: moqcast_core::MediaObjectTiming::legacy(1),
                duration_us: None,
                priority: ObjectPriority::VideoDelta,
                payload_kind: moqcast_core::PayloadKind::EncodedVideoChunk,
            },
            payload: vec![1, 2, 3],
        },
    )
    .await;

    assert!(first_queue.try_pop().await.is_some());
    assert!(other_queue.try_pop().await.is_none());
}

#[test]
fn subscriber_registry_removes_track_index_with_last_subscriber() {
    let namespace = namespace("room-a", "publisher-a");
    let track = TrackName("camera/main/video".to_string());
    let mut subscribers = SubscriberRegistry::default();
    subscribers.insert(
        1,
        SubscriberHandle {
            queue: Arc::new(SubscriberQueue::new()),
            namespace: namespace.clone(),
            track: track.clone(),
            track_alias: 1,
            connected_at: Instant::now(),
        },
    );

    assert_eq!(subscribers.len(), 1);
    assert_eq!(subscribers.for_track(&namespace, &track).len(), 1);
    assert!(subscribers.remove(&1).is_some());
    assert_eq!(subscribers.len(), 0);
    assert!(subscribers.for_track(&namespace, &track).is_empty());
}

#[tokio::test]
async fn keyframe_evicts_queued_deltas_from_previous_gop() {
    let queue = SubscriberQueue::new();
    let delta: Arc<[u8]> = Arc::from(vec![1_u8]);
    let audio: Arc<[u8]> = Arc::from(vec![2_u8]);
    let keyframe: Arc<[u8]> = Arc::from(vec![3_u8]);

    assert!(
        queue
            .push(delta, ObjectPriority::VideoDelta, false)
            .await
            .queued
    );
    assert!(queue.push(audio, ObjectPriority::Audio, true).await.queued);
    let result = queue
        .push(keyframe, ObjectPriority::VideoKeyframe, false)
        .await;

    assert!(result.queued);
    assert_eq!(result.dropped_delta, 1);
    assert_eq!(
        queue.try_pop().await.unwrap().priority,
        ObjectPriority::Audio
    );
    let queued_keyframe = queue.try_pop().await.unwrap();
    assert_eq!(queued_keyframe.priority, ObjectPriority::VideoKeyframe);
    assert!(queue.try_pop().await.is_none());
}

#[tokio::test]
async fn closing_subscriber_queue_wakes_waiting_consumer() {
    let queue = Arc::new(SubscriberQueue::new());
    let waiting_queue = Arc::clone(&queue);
    let waiter = tokio::spawn(async move { waiting_queue.pop().await });
    tokio::task::yield_now().await;

    queue.close().await;

    let result = tokio::time::timeout(Duration::from_secs(1), waiter)
        .await
        .expect("queue waiter should wake")
        .expect("queue waiter should not panic");
    assert!(result.is_none());
}

#[test]
fn video_delta_uses_reliable_stream_delivery() {
    let object = MediaObject {
        header: moqcast_core::MediaObjectHeader {
            track: TrackName("camera/main/video".to_string()),
            group_id: 1,
            object_id: 0,
            sequence: 1,
            timing: moqcast_core::MediaObjectTiming::legacy(1),
            duration_us: None,
            priority: ObjectPriority::VideoDelta,
            payload_kind: moqcast_core::PayloadKind::EncodedVideoChunk,
        },
        payload: vec![1, 2, 3],
    };

    assert_eq!(
        object.header.priority.delivery(),
        moqcast_core::ObjectDelivery::ReliableStream
    );
}
