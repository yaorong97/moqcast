use super::codec::APPLICATION_PAYLOAD_VERSION;
use super::*;
use moqcast_core::{Namespace, PayloadKind, TrackName};
#[test]
fn publish_and_subgroup_round_trip() {
    let req = Request {
        request_id: 0,
        namespace: Namespace {
            tenant_id: "demo".into(),
            room_id: moqcast_core::RoomId("room".into()),
            publisher_id: moqcast_core::UserId("pub".into()),
        },
        track: TrackName("camera/main/video".into()),
        track_alias: Some(2),
        parameters: Vec::new(),
        track_properties: Vec::new(),
    };
    assert_eq!(
        decode_request(&encode_publish(&req).unwrap()).unwrap(),
        (PUBLISH, req)
    );
    let object = SubgroupObject {
        track_alias: 2,
        group_id: 3,
        object_id: 4,
        priority: 32,
        payload: vec![1, 2],
    };
    assert_eq!(
        decode_subgroup(&encode_subgroup(&object).unwrap()).unwrap(),
        object
    );
}

#[test]
fn setup_and_object_datagram_round_trip() {
    let setup = Setup {
        implementation: "moqcast/0.1".into(),
    };
    assert_eq!(decode_setup(&encode_setup(&setup).unwrap()).unwrap(), setup);
    let datagram = ObjectDatagram {
        track_alias: 2,
        group_id: 8,
        object_id: 3,
        priority: 128,
        payload: vec![7, 8, 9],
    };
    assert_eq!(
        decode_object_datagram(&encode_object_datagram(&datagram).unwrap()).unwrap(),
        datagram
    );

    let fetch = JoiningFetch {
        request_id: 2,
        joining_request_id: 0,
        joining_start_groups: 0,
    };
    assert_eq!(
        decode_joining_fetch(&encode_joining_fetch(&fetch).unwrap()).unwrap(),
        fetch
    );
    let fetch_object = SubgroupObject {
        track_alias: 0,
        group_id: 8,
        object_id: 3,
        priority: 32,
        payload: vec![1, 2],
    };
    assert_eq!(
        decode_fetch_stream(&encode_fetch_stream(2, &[fetch_object.clone()]).unwrap()).unwrap(),
        (2, vec![fetch_object])
    );
}

#[test]
fn request_parameters_errors_and_fetch_variants_round_trip() {
    let parameter = Parameter {
        kind: 0x20,
        value: ParameterValue::Uint8(7),
    };
    let pair = KeyValuePair {
        kind: 0x07,
        value: KeyValueValue::Bytes(b"test/1".to_vec()),
    };
    let request = Request {
        request_id: 0,
        namespace: Namespace {
            tenant_id: "demo".into(),
            room_id: moqcast_core::RoomId("room".into()),
            publisher_id: moqcast_core::UserId("pub".into()),
        },
        track: TrackName("video".into()),
        track_alias: Some(9),
        parameters: vec![parameter.clone()],
        track_properties: vec![pair.clone()],
    };
    assert_eq!(
        decode_request(&encode_publish(&request).unwrap()).unwrap(),
        (PUBLISH, request)
    );
    let response =
        decode_request_response(&encode_request_ok(&[parameter], &[pair]).unwrap()).unwrap();
    assert!(matches!(response, RequestResponse::Ok { .. }));
    let error = RequestError {
        code: REQUEST_ERROR_DOES_NOT_EXIST,
        retry_interval: 0,
        reason: "missing".into(),
    };
    assert_eq!(
        decode_request_response(&encode_request_error(&error).unwrap()).unwrap(),
        RequestResponse::Error(error)
    );
    let done = PublishDone {
        status_code: PUBLISH_DONE_TRACK_ENDED,
        stream_count: 3,
        reason: "ended".into(),
    };
    assert_eq!(
        decode_publish_done(&encode_publish_done(&done).unwrap()).unwrap(),
        done
    );

    let fetch = Fetch::Standalone {
        request_id: 2,
        namespace: Namespace {
            tenant_id: "demo".into(),
            room_id: moqcast_core::RoomId("room".into()),
            publisher_id: moqcast_core::UserId("pub".into()),
        },
        track: TrackName("video".into()),
        start: Location {
            group_id: 1,
            object_id: 0,
        },
        end: Location {
            group_id: 2,
            object_id: 0,
        },
        parameters: vec![],
    };
    assert_eq!(decode_fetch(&encode_fetch(&fetch).unwrap()).unwrap(), fetch);
}

#[test]
fn request_id_allocator_uses_endpoint_parity() {
    let mut client = RequestIdAllocator::client();
    assert_eq!(client.next().unwrap(), 0);
    assert_eq!(client.next().unwrap(), 2);
    assert!(client.validate_peer(1).is_ok());
    assert!(client.validate_peer(2).is_err());
}

#[test]
fn namespace_encoding_is_the_structured_moqcast_shape() {
    let namespace = Namespace {
        tenant_id: "demo".into(),
        room_id: moqcast_core::RoomId("live_123".into()),
        publisher_id: moqcast_core::UserId("web_pub".into()),
    };
    let request = Request {
        request_id: 1,
        namespace: namespace.clone(),
        track: TrackName("camera/main/video".into()),
        track_alias: Some(3),
        parameters: Vec::new(),
        track_properties: Vec::new(),
    };
    let encoded = encode_publish(&request).unwrap();
    let decoded = decode_request(&encoded).unwrap();
    assert_eq!(decoded.1.namespace, namespace);
}

#[test]
fn application_payload_uses_versioned_header() {
    let payload = encode_application_payload(
        7,
        11,
        13,
        15,
        17,
        19,
        Some(23),
        PayloadKind::EncodedVideoChunk,
        &[1, 2, 3],
    )
    .unwrap();
    assert_eq!(payload[0], APPLICATION_PAYLOAD_VERSION);
    let decoded = decode_application_payload(&payload).unwrap();
    assert_eq!(decoded.sequence, 7);
    assert_eq!(decoded.capture_timestamp_us, 11);
    assert_eq!(decoded.encode_timestamp_us, 13);
    assert_eq!(decoded.send_timestamp_us, 15);
    assert_eq!(decoded.relay_ingest_timestamp_us, 17);
    assert_eq!(decoded.relay_fanout_timestamp_us, 19);
    assert_eq!(decoded.duration_us, Some(23));
    assert_eq!(decoded.payload, vec![1, 2, 3]);
}

#[test]
fn application_payload_rejects_legacy_versions() {
    let mut legacy = vec![0_u8; 58];
    legacy[0] = 2;
    assert!(decode_application_payload(&legacy).is_err());
}

#[test]
fn fetch_and_datagram_are_the_supported_fast_paths() {
    let object = SubgroupObject {
        track_alias: 2,
        group_id: 3,
        object_id: 4,
        priority: 32,
        payload: vec![1, 2],
    };
    assert_eq!(
        decode_subgroup(&encode_subgroup(&object).unwrap()).unwrap(),
        object
    );

    let datagram = ObjectDatagram {
        track_alias: 2,
        group_id: 8,
        object_id: 3,
        priority: 128,
        payload: vec![7, 8, 9],
    };
    assert_eq!(
        decode_object_datagram(&encode_object_datagram(&datagram).unwrap()).unwrap(),
        datagram
    );
}
