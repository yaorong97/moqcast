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

fn timed_media(object_id: u64) -> MediaObject {
    MediaObject {
        header: MediaObjectHeader {
            track: TrackName("video".into()),
            group_id: 4,
            object_id,
            timing: MediaObjectTiming {
                capture_timestamp_us: 1_760_000_000_000_000,
                encode_timestamp_us: 1_760_000_000_004_000,
                send_timestamp_us: 1_760_000_000_005_000,
                relay_ingest_timestamp_us: 7,
                relay_fanout_timestamp_us: 8,
            },
            duration_us: Some(33_333),
            priority: ObjectPriority::VideoDelta,
            payload_kind: PayloadKind::EncodedVideoChunk,
        },
        payload: vec![9, 8, 7],
    }
}

#[test]
fn media_timing_round_trips_as_object_properties() {
    let media = timed_media(2);
    let expected = MediaObjectTiming {
        relay_ingest_timestamp_us: 0,
        relay_fanout_timestamp_us: 0,
        ..media.header.timing
    };

    let mut reader = moqt::SubgroupReader::new(moqt::Limits::default());
    let objects = reader.push(&media.encode_subgroup(1).unwrap()).unwrap();
    assert_eq!(
        objects[0].properties[0],
        moqt::Property {
            kind: moqcast_transport::media::LOC_TIMESTAMP_PROPERTY,
            value: moqt::PropertyValue::VarInt(1_760_000_000_000_000),
        }
    );
    let decoded = MediaObject::from_object(TrackName("video".into()), objects[0].clone());
    assert_eq!(decoded.header.location(), (4, 2));
    assert_eq!(decoded.header.timing, expected);
    assert_eq!(decoded.header.duration_us, Some(33_333));
    assert_eq!(decoded.payload, media.payload);

    let datagram = moqt::Datagram::decode(
        &media.encode_object_datagram(1).unwrap(),
        moqt::Limits::default(),
    )
    .unwrap();
    let decoded = MediaObject::from_object(TrackName("video".into()), datagram.object);
    assert_eq!(decoded.header.timing, expected);
    assert_eq!(decoded.header.duration_us, Some(33_333));
}

#[test]
fn unknown_properties_are_ignored_and_missing_timing_stays_unknown() {
    let mut object = timed_media(0).to_object();
    object.properties = vec![moqt::Property {
        kind: 0x3f01,
        value: moqt::PropertyValue::Bytes(vec![1, 2]),
    }];
    let decoded = MediaObject::from_object(TrackName("video".into()), object);
    assert_eq!(decoded.header.timing.capture_timestamp_us, 0);
    assert_eq!(decoded.header.duration_us, None);
}
