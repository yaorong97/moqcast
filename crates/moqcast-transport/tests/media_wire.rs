use moqcast_core::{MediaObjectHeader, MediaObjectTiming, ObjectPriority, PayloadKind, TrackName};
use moqcast_transport::{media::MediaObject, moqt};
#[test]
fn application_bytes_are_transmitted_without_media_envelope() {
    let raw = vec![3, 0, 255, 128, 42];
    let media = MediaObject {
        header: MediaObjectHeader {
            track: TrackName("video".into()),
            group_id: 7,
            object_id: 3,
            sequence: 99,
            timing: MediaObjectTiming {
                capture_timestamp_us: 0,
                encode_timestamp_us: 0,
                send_timestamp_us: 0,
                relay_ingest_timestamp_us: 0,
                relay_fanout_timestamp_us: 0,
            },
            duration_us: None,
            priority: ObjectPriority::VideoKeyframe,
            payload_kind: PayloadKind::EncodedVideoChunk,
        },
        payload: raw.clone(),
    };
    let bytes = media.encode_subgroup(300).unwrap();
    let mut reader = moqt::SubgroupReader::new(moqt::Limits::default());
    let objects = reader.push(&bytes).unwrap();
    reader.finish().unwrap();
    assert_eq!(objects[0].payload, raw);
    assert_eq!(objects[0].group_id, 7);
    assert_eq!(reader.header().unwrap().track_alias, 300);
}
