//! Generic, application-independent IETF MOQT draft-23 wire codec.
//! Binary names, properties and payloads are opaque. Parsers are incremental
//! and bounded; authorization and stream lifecycle belong to endpoints.
mod codes;
mod control;
mod datagram;
mod discovery;
mod fetch;
mod negotiation;
mod parameters;
mod payload;
pub mod protocol;
mod subgroup;
mod wire;

pub use codes::{
    datagram_type, error_detail, fetch_flags, group_order, location_filter_type, parameter,
    priority, property, publish_done, request_error, session_error, setup_option, stream_error,
    subgroup_type, wire_limits, FETCH_STREAM_TYPE, PADDING_STREAM_TYPE,
};
pub use control::*;
pub use datagram::*;
pub use discovery::*;
pub use fetch::*;
pub use negotiation::*;
pub use parameters::{business_namespace, LocationFilter, Parameter, ParameterValue};
pub use payload::StreamPayload;
pub use protocol::*;
pub use subgroup::*;
pub use wire::*;

#[cfg(test)]
fn test_object(id: u64) -> Object {
    Object {
        group_id: 2,
        object_id: id,
        subgroup_id: Some(3),
        priority: 128,
        status: ObjectStatus::Normal,
        properties: vec![],
        payload: bytes::Bytes::from_static(&[0xaa]),
    }
}

#[cfg(test)]
fn test_header() -> SubgroupHeader {
    SubgroupHeader {
        track_alias: 1,
        group_id: 2,
        subgroup_id: SubgroupIdMode::Explicit(3),
        priority: Some(128),
        properties: true,
        end_of_group: false,
        first_object: false,
    }
}

#[cfg(test)]
fn test_hex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inherited_priority_and_failed_readers_are_sticky() {
        let mut h = test_header();
        h.priority = None;
        let mut w = SubgroupWriter::new(h, Limits::default()).unwrap();
        let mut bytes = w.header_bytes().to_vec();
        let mut o = test_object(4);
        o.priority = 7;
        w.write_object(&o, &mut bytes).unwrap();
        let mut r = SubgroupReader::new(Limits::default());
        r.set_default_priority(7);
        assert_eq!(r.push(&bytes).unwrap(), vec![o.clone()]);
        r.finish().unwrap();
        assert!(r.push(&[]).is_err());
        o.subgroup_id = None;
        let d = Datagram {
            track_alias: 1,
            object: o.clone(),
            priority: None,
            zero_object_id: false,
            end_of_group: false,
            status_present: false,
        };
        assert_eq!(
            Datagram::decode_with_priority(
                &d.encode(Limits::default()).unwrap(),
                Limits::default(),
                7
            )
            .unwrap(),
            d
        );
        let mut r = SubgroupReader::new(Limits::default());
        assert!(r.push(&[0]).is_err());
        assert!(r.push(&bytes).is_err());
        assert!(r.finish().is_err());
        let mut r = FetchReader::new(GroupOrder::Ascending, Limits::default());
        assert!(r.push(&[0]).is_err());
        assert!(r.push(&[5, 0]).is_err());
        assert!(r.finish().is_err());
        let mut r = ControlReader::new(Limits::default());
        assert!(r.push(&[1]).is_err());
        assert!(r.push(&[3, 0, 0]).is_err());
        assert!(r.finish().is_err());
    }

    #[test]
    fn shared_rust_web_literal_fixture_manifest() {
        let manifest = include_str!("../../../tests/fixtures/moqt-standard-draft23.json");
        assert!(
            manifest.contains("d02aa279326b524113cbb622571f241e54b28cfcd3421f97d38ad13b0eed0fe7")
        );
        let vector = |name: &str| -> Vec<u8> {
            let line = manifest
                .lines()
                .find(|line| line.contains(&format!("\"name\": \"{name}\"")))
                .unwrap();
            test_hex(
                line.split(r#""hex": ""#)
                    .nth(1)
                    .unwrap()
                    .split('"')
                    .next()
                    .unwrap(),
            )
        };
        for (name, value) in [
            ("vi64-128", 128),
            ("vi64-max-u64", u64::MAX),
            ("vi64-nonminimal-one", 1),
        ] {
            let bytes = vector(name);
            assert_eq!(decode_varint(&bytes), Ok((value, bytes.len())));
        }
        let props =
            decode_properties(&vector("property-absolute-parity"), Limits::default()).unwrap();
        assert_eq!(props.len(), 3);
        assert_eq!(props[2].value, PropertyValue::VarInt(128));
        let bytes = vector("subgroup-multiple-objects");
        for split in 0..=bytes.len() {
            let mut r = SubgroupReader::new(Limits::default());
            let mut records = r.push(&bytes[..split]).unwrap();
            records.extend(r.push(&bytes[split..]).unwrap());
            r.finish().unwrap();
            assert_eq!(records.len(), 2);
            assert_eq!(records[0].object_id, 4);
            assert_eq!(records[1].object_id, 5);
        }
        for name in ["fetch-first-then-implicit", "fetch-absolute-range"] {
            let bytes = vector(name);
            for split in 0..=bytes.len() {
                let mut r = FetchReader::new(GroupOrder::Ascending, Limits::default());
                let mut records = r.push(&bytes[..split]).unwrap();
                records.extend(r.push(&bytes[split..]).unwrap());
                r.finish().unwrap();
                assert_eq!(
                    records.len(),
                    if name == "fetch-first-then-implicit" {
                        2
                    } else {
                        1
                    }
                );
            }
        }
        assert_eq!(
            Datagram::decode(&vector("datagram-end-of-track"), Limits::default())
                .unwrap()
                .object
                .status,
            ObjectStatus::EndOfTrack
        );
        for name in ["request-ok-no-request-id", "request-error-no-request-id"] {
            let bytes = vector(name);
            assert_eq!(
                ControlMessage::decode(&bytes, Limits::default())
                    .unwrap()
                    .encode()
                    .unwrap(),
                bytes
            );
        }
        assert!(SubgroupReader::new(Limits::default())
            .push(&vector("reserved-subgroup-mode"))
            .is_err());
        for name in [
            "datagram-status-and-end-of-group",
            "datagram-empty-properties",
        ] {
            assert!(Datagram::decode(&vector(name), Limits::default()).is_err());
        }
        assert!(FetchReader::new(GroupOrder::Ascending, Limits::default())
            .push(&vector("fetch-missing-first-identifiers"))
            .is_err());
    }
}
