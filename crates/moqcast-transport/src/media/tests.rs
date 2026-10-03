use super::*;
use crate::moqt;
use moqcast_core::{ObjectPriority, PayloadKind, TrackName};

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
    assert_eq!(payload[0], 3);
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
fn encoded_frame_application_payload_round_trips() {
    let frame = EncodedFrame {
        track: TrackName("camera/main/video".into()),
        group_id: 7,
        object_id: 3,
        sequence: 99,
        capture_timestamp_us: 120_000,
        encode_timestamp_us: 123_000,
        send_timestamp_us: 124_000,
        relay_ingest_timestamp_us: 125_000,
        relay_fanout_timestamp_us: 126_000,
        duration_us: Some(33_333),
        priority: ObjectPriority::VideoKeyframe,
        payload_kind: PayloadKind::EncodedVideoChunk,
        payload: vec![1, 2, 3],
    };
    let object = moqt::SubgroupObject {
        track_alias: 2,
        group_id: frame.group_id,
        object_id: frame.object_id,
        priority: priority_to_moq(frame.priority),
        payload: frame.encode_payload().unwrap(),
    };
    assert_eq!(
        EncodedFrame::from_subgroup(frame.track.clone(), frame.priority, object).unwrap(),
        frame
    );
}
