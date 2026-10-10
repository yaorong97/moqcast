//! Verify the boundary between opaque MOQT framing and MoqCast media semantics.

use moqcast_core::{MediaObjectHeader, MediaObjectTiming, ObjectPriority, PayloadKind, TrackName};
use moqcast_transport::{
    media::{decode_application_payload, priority_from_moq, priority_to_moq, MediaObject},
    moqt, TransportError,
};

fn media_object() -> MediaObject {
    MediaObject {
        header: MediaObjectHeader {
            track: TrackName("camera/main/video".into()),
            group_id: 7,
            object_id: 3,
            sequence: 0x0102_0304_0506_0708,
            timing: MediaObjectTiming {
                capture_timestamp_us: 11,
                encode_timestamp_us: 13,
                send_timestamp_us: 15,
                relay_ingest_timestamp_us: 17,
                relay_fanout_timestamp_us: 19,
            },
            duration_us: Some(23),
            priority: ObjectPriority::VideoKeyframe,
            payload_kind: PayloadKind::EncodedVideoChunk,
        },
        payload: vec![0, 255, 127],
    }
}

fn v3_bytes() -> Vec<u8> {
    // Fixed encoded-frame-v3 vector: version, kind, sequence, five timestamps,
    // duration, then codec bytes. Keep independent of the encoder under test.
    let hex = concat!(
        "0301",
        "0102030405060708",
        "000000000000000b",
        "000000000000000d",
        "000000000000000f",
        "0000000000000011",
        "0000000000000013",
        "0000000000000017",
        "00ff7f"
    );
    (0..hex.len())
        .step_by(2)
        .map(|offset| u8::from_str_radix(&hex[offset..offset + 2], 16).unwrap())
        .collect()
}

#[test]
fn media_mapping_preserves_v3_bytes_on_stream_datagram_and_fetch() {
    let media = media_object();
    // The existing root API remains the very same type.
    let _: &moqcast_transport::MediaObject = &media;
    let subgroup = media.to_subgroup(2).unwrap();
    assert_eq!(subgroup.payload, v3_bytes());
    assert_eq!(subgroup.priority, 32);

    let wire = moqt::encode_subgroup(&subgroup).unwrap();
    let mut expected = vec![0x40, 0x50, 2, 7, 32, 3, 61];
    expected.extend(v3_bytes());
    assert_eq!(wire, expected);
    assert_eq!(
        MediaObject::from_subgroup(
            media.header.track.clone(),
            moqt::decode_subgroup(&wire).unwrap()
        )
        .unwrap(),
        media
    );

    let datagram = media.to_object_datagram(2).unwrap();
    let wire = moqt::encode_object_datagram(&datagram).unwrap();
    let mut expected = vec![0, 2, 7, 3, 32];
    expected.extend(v3_bytes());
    assert_eq!(wire, expected);
    assert_eq!(
        MediaObject::from_object_datagram(
            media.header.track.clone(),
            moqt::decode_object_datagram(&wire).unwrap(),
        )
        .unwrap(),
        media
    );

    let wire = moqt::encode_fetch_stream(4, &[subgroup]).unwrap();
    let (request_id, mut objects) = moqt::decode_fetch_stream(&wire).unwrap();
    assert_eq!(request_id, 4);
    assert_eq!(objects.len(), 1);
    assert_eq!(
        MediaObject::from_subgroup(media.header.track.clone(), objects.remove(0)).unwrap(),
        media
    );
}

#[test]
fn payload_kind_and_unknown_duration_keep_their_wire_values() {
    for (kind, wire_kind) in [
        (PayloadKind::EncodedVideoChunk, 1),
        (PayloadKind::EncodedAudioBatch, 2),
        (PayloadKind::MetadataJson, 3),
    ] {
        let mut media = media_object();
        media.header.payload_kind = kind;
        media.header.duration_us = None;
        let payload = media.to_subgroup(2).unwrap().payload;
        assert_eq!(payload[1], wire_kind);
        assert_eq!(&payload[50..58], &[255; 8]);
        let decoded = decode_application_payload(&payload).unwrap();
        assert_eq!(decoded.payload_kind, kind);
        assert_eq!(decoded.duration_us, None);
        assert_eq!(decoded.payload, media.payload);
    }
}

#[test]
fn moqt_keeps_payloads_opaque_and_media_enforces_its_own_version() {
    for payload in [vec![0, 255], {
        let mut old_version = v3_bytes();
        old_version[0] = 2;
        old_version
    }] {
        let subgroup = moqt::SubgroupObject {
            track_alias: 2,
            group_id: 7,
            object_id: 3,
            priority: 211,
            payload: payload.clone(),
        };
        let decoded = moqt::decode_subgroup(&moqt::encode_subgroup(&subgroup).unwrap()).unwrap();
        assert_eq!(decoded, subgroup);
        let datagram = moqt::ObjectDatagram {
            track_alias: 2,
            group_id: 7,
            object_id: 3,
            priority: 211,
            payload,
        };
        assert_eq!(
            moqt::decode_object_datagram(&moqt::encode_object_datagram(&datagram).unwrap())
                .unwrap(),
            datagram
        );
        assert!(matches!(
            MediaObject::from_subgroup(TrackName("video".into()), decoded),
            Err(TransportError::Protocol(_))
        ));
    }
}

#[test]
fn media_rejects_truncated_headers_and_unknown_payload_kinds() {
    let mut bytes = v3_bytes();
    for len in 0..58 {
        assert!(decode_application_payload(&bytes[..len]).is_err());
    }
    bytes[1] = 255;
    assert!(matches!(
        decode_application_payload(&bytes),
        Err(TransportError::Protocol(_))
    ));
}

#[test]
fn media_priorities_keep_their_mapping_and_decode_ranges() {
    for (kind, wire) in [
        (ObjectPriority::Audio, 0),
        (ObjectPriority::VideoKeyframe, 32),
        (ObjectPriority::Metadata, 64),
        (ObjectPriority::VideoDelta, 128),
    ] {
        assert_eq!(priority_to_moq(kind), wire);
        assert_eq!(priority_from_moq(wire), kind);
        let mut media = media_object();
        media.header.priority = kind;
        assert_eq!(media.to_subgroup(2).unwrap().priority, wire);
        assert_eq!(media.to_object_datagram(2).unwrap().priority, wire);
    }
    for (wire, kind) in [
        (15, ObjectPriority::Audio),
        (16, ObjectPriority::VideoKeyframe),
        (63, ObjectPriority::VideoKeyframe),
        (95, ObjectPriority::Metadata),
        (96, ObjectPriority::VideoDelta),
        (255, ObjectPriority::VideoDelta),
    ] {
        assert_eq!(priority_from_moq(wire), kind);
    }
}

#[test]
fn incremental_media_decode_handles_every_split() {
    let media = media_object();
    let wire = media.encode_subgroup(300).unwrap();
    for split in 0..=wire.len() {
        let mut decoder = moqt::IncrementalSubgroupDecoder::new();
        let mut decoded = Vec::new();
        for chunk in [&wire[..split], &wire[split..]] {
            decoded.extend(
                decoder
                    .push_with(chunk, |subgroup| {
                        assert_eq!(subgroup.track_alias, 300);
                        MediaObject::from_subgroup_ref(media.header.track.clone(), subgroup)
                            .unwrap()
                    })
                    .unwrap(),
            );
        }
        assert_eq!(decoded, vec![(media.clone(), wire.len())]);
        decoder.finish().unwrap();
        decoder.finish().unwrap();
    }
}

#[test]
fn incremental_media_decode_handles_large_fragmented_payloads() {
    let mut media = media_object();
    media.payload = (0..120_000).map(|i| (i % 251) as u8).collect();
    let wire = media.encode_subgroup(1).unwrap();
    let mut decoder = moqt::IncrementalSubgroupDecoder::new();
    let mut decoded = Vec::new();
    for chunk in wire.chunks(16_384) {
        decoded.extend(
            decoder
                .push_with(chunk, |subgroup| {
                    MediaObject::from_subgroup_ref(media.header.track.clone(), subgroup).unwrap()
                })
                .unwrap(),
        );
    }
    assert_eq!(decoded, vec![(media, wire.len())]);
    assert!(decoder.push(&[]).unwrap().is_empty());
    decoder.finish().unwrap();
}

#[test]
fn incremental_complete_object_borrows_input_and_failure_is_sticky() {
    let media = media_object();
    let wire = media.encode_subgroup(1).unwrap();
    let mut decoder = moqt::IncrementalSubgroupDecoder::new();
    let decoded = decoder
        .push_with(&wire, |subgroup| {
            let offset = wire.len() - subgroup.payload.len();
            assert_eq!(subgroup.payload.as_ptr(), wire[offset..].as_ptr());
            MediaObject::from_subgroup_ref(media.header.track.clone(), subgroup).unwrap()
        })
        .unwrap();
    assert_eq!(decoded, vec![(media, wire.len())]);
    decoder.finish().unwrap();
    assert!(decoder.push(&[0]).is_err());
    assert!(decoder.push(&wire).is_err());
    assert!(decoder.push(&[]).is_err());
    assert!(decoder.finish().is_err());
    decoder.clear();
    assert!(decoder.push(&wire).is_err());
    assert!(decoder.finish().is_err());
}

#[test]
fn incremental_finish_rejects_every_truncated_prefix_including_empty_stream() {
    let wire = media_object().encode_subgroup(300).unwrap();
    for end in 0..wire.len() {
        let mut decoder = moqt::IncrementalSubgroupDecoder::new();
        assert!(decoder.push(&wire[..end]).unwrap().is_empty());
        assert!(matches!(
            decoder.finish(),
            Err(TransportError::IncompleteFrame)
        ));
        assert!(decoder.finish().is_err());
        assert!(decoder.push(&wire[end..]).is_err());
        decoder.clear();
        assert!(decoder.push(&wire).is_err());
    }
}

#[test]
fn incremental_rejects_second_header_or_trailing_bytes_at_every_split() {
    let wire = media_object().encode_subgroup(300).unwrap();
    // A complete second object, a partial second header, and arbitrary junk.
    for tail in [wire.as_slice(), &wire[..1], &[0], &[255, 255]] {
        let joined = [wire.as_slice(), tail].concat();
        for split in 0..=joined.len() {
            let mut decoder = moqt::IncrementalSubgroupDecoder::new();
            let mut calls = 0;
            let mut failed = false;
            for chunk in [&joined[..split], &joined[split..]] {
                let calls_before = calls;
                match decoder.push_with(chunk, |_| calls += 1) {
                    Ok(decoded) => {
                        assert!(!failed);
                        assert!(decoded.len() <= 1);
                    }
                    Err(TransportError::Protocol(_)) => {
                        assert_eq!(calls, calls_before);
                        failed = true;
                    }
                    Err(error) => panic!("unexpected error: {error}"),
                }
            }
            assert!(failed, "trailing bytes accepted at split {split}");
            assert!(calls <= 1);
            assert!(decoder.finish().is_err());
            assert!(decoder.push(&[]).is_err());
            assert!(decoder.push(&wire).is_err());
        }
    }
}

#[test]
fn incremental_protocol_errors_and_clear_cannot_restart_decoding() {
    let wire = media_object().encode_subgroup(300).unwrap();
    let mut invalid = moqt::IncrementalSubgroupDecoder::new();
    assert!(matches!(
        invalid.push(&[0]),
        Err(TransportError::Protocol(_))
    ));
    invalid.clear();
    assert!(invalid.push(&wire).is_err());
    assert!(invalid.finish().is_err());

    for prefix in [0, 1, wire.len() - 1] {
        let mut pending = moqt::IncrementalSubgroupDecoder::new();
        assert!(pending.push(&wire[..prefix]).unwrap().is_empty());
        pending.clear();
        assert!(pending.push(&wire).is_err());
        assert!(pending.finish().is_err());
    }

    let mut completed = moqt::IncrementalSubgroupDecoder::new();
    assert_eq!(completed.push(&wire).unwrap().len(), 1);
    completed.clear();
    completed.finish().unwrap();
    assert!(completed.push(&[]).unwrap().is_empty());
    assert!(completed.push(&wire).is_err());
    assert!(completed.finish().is_err());
}

#[test]
fn incremental_accepts_zero_length_opaque_payload() {
    let object = moqt::SubgroupObject {
        track_alias: 1,
        group_id: 2,
        object_id: 3,
        priority: 32,
        payload: Vec::new(),
    };
    let wire = moqt::encode_subgroup(&object).unwrap();
    for split in 0..=wire.len() {
        let mut decoder = moqt::IncrementalSubgroupDecoder::new();
        let mut decoded = decoder.push(&wire[..split]).unwrap();
        decoded.extend(decoder.push(&wire[split..]).unwrap());
        assert_eq!(decoded, vec![(object.clone(), wire.len())]);
        decoder.finish().unwrap();
    }
}
