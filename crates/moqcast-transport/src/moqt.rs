//! Generic, application-independent IETF MOQT draft-23 wire codec.
//! Binary names, properties and payloads are opaque. Parsers are incremental
//! and bounded; authorization and stream lifecycle belong to endpoints.
mod codes;
mod control;
mod discovery;
mod negotiation;
mod payload;
pub mod protocol;
mod stream;
mod wire;
pub use codes::{
    datagram_type, error_detail, fetch_flags, group_order, location_filter_type, parameter,
    priority, property, publish_done, request_error, session_error, setup_option, stream_error,
    subgroup_type, wire_limits, FETCH_STREAM_TYPE, PADDING_STREAM_TYPE,
};
pub use control::*;
pub use discovery::*;
pub use negotiation::*;
pub use payload::StreamPayload;
pub use protocol::*;
pub use stream::*;
pub use wire::*;

#[cfg(test)]
mod tests {
    use super::*;

    fn object(id: u64) -> Object {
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

    fn copy_stream_payload(payload: bytes::Bytes) -> StreamPayload {
        StreamPayload::copy_from_slice(&payload)
    }

    #[test]
    fn stream_payload_counts_owned_vec_capacity_without_copying() {
        let mut bytes = Vec::with_capacity(4096);
        bytes.extend_from_slice(b"payload");
        let capacity = bytes.capacity();
        let pointer = bytes.as_ptr();
        let payload = StreamPayload::from(bytes);

        assert_eq!(payload.len(), 7);
        assert_eq!(payload.estimated_storage_bytes(), capacity);
        assert_eq!(payload.chunks().next().unwrap().as_ptr(), pointer);
        assert_eq!(
            StreamPayload::from(Vec::with_capacity(4096)).estimated_storage_bytes(),
            0
        );
    }

    #[test]
    fn datagram_storage_decode_keeps_an_independent_payload() {
        let limits = Limits::default();
        let mut object = object(4);
        object.subgroup_id = None;
        let datagram = Datagram {
            track_alias: 42,
            object,
            priority: None,
            zero_object_id: false,
            end_of_group: true,
            status_present: false,
        };
        let bytes = datagram.encode(limits).unwrap();
        let mut input = vec![0; 4096];
        input.extend_from_slice(&bytes);
        let stored = Datagram::decode_for_storage(&input[4096..], limits).unwrap();
        assert_eq!(stored.object.payload.estimated_storage_bytes(), 1);
        assert_ne!(
            stored.object.payload.chunks().next().unwrap().as_ptr(),
            input.last().unwrap()
        );
        assert_eq!(stored.track_alias, datagram.track_alias);
        assert_eq!(stored.priority, datagram.priority);
        assert_eq!(stored.end_of_group, datagram.end_of_group);
        assert_eq!(
            stored.object.map_payload(|payload| payload.to_bytes()),
            datagram.object
        );
        assert_eq!(
            Datagram::decode_for_storage(
                &bytes,
                Limits {
                    max_payload: 0,
                    ..limits
                }
            ),
            Err(Error::Limit("payload"))
        );
    }

    fn header() -> SubgroupHeader {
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

    fn hex(s: &str) -> Vec<u8> {
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect()
    }

    #[test]
    fn normative_vi64_examples_and_all_boundaries() {
        // Hand-transcribed from pinned draft-23 §8.1 Table 2, not sibling code.
        for (bytes, value) in [
            ("25", 37),
            ("8025", 37),
            ("bbbd", 15293),
            ("ed7f3e7d", 226442877),
            ("faa1a0e403d8", 2893212287960),
            ("fc8998abc66bc0", 151288809941952),
            ("fefa318fa8e3ca11", 70423237261249041),
            ("ffffffffffffffffff", u64::MAX),
        ] {
            let bytes = hex(bytes);
            assert_eq!(decode_varint(&bytes), Ok((value, bytes.len())));
            for split in 0..bytes.len() {
                assert_eq!(decode_varint(&bytes[..split]), Err(Error::Incomplete))
            }
        }
        for value in [
            0,
            1,
            127,
            128,
            16383,
            16384,
            (1 << 21) - 1,
            1 << 21,
            (1 << 28) - 1,
            1 << 28,
            (1 << 35) - 1,
            1 << 35,
            (1 << 42) - 1,
            1 << 42,
            (1 << 49) - 1,
            1 << 49,
            (1 << 56) - 1,
            1 << 56,
            u64::MAX,
        ] {
            let mut out = vec![];
            encode_varint(value, &mut out);
            assert_eq!(decode_varint(&out), Ok((value, out.len())))
        }
    }

    #[test]
    fn opaque_properties_vectors_duplicates_and_overflow() {
        // Derived directly from §1.4.3 Figure 2: type2=int9,type5=bytes ff00.
        let p = vec![
            Property {
                kind: 2,
                value: PropertyValue::VarInt(9),
            },
            Property {
                kind: 5,
                value: PropertyValue::Bytes(vec![255, 0]),
            },
        ];
        assert_eq!(encode_properties(&p).unwrap(), hex("02090302ff00"));
        assert_eq!(
            decode_properties(&hex("02090302ff00"), Limits::default()).unwrap(),
            p
        );
        let p = vec![
            Property {
                kind: 1,
                value: PropertyValue::Bytes(vec![]),
            },
            Property {
                kind: 1,
                value: PropertyValue::Bytes(vec![0]),
            },
        ];
        assert_eq!(
            decode_properties(&encode_properties(&p).unwrap(), Limits::default()).unwrap(),
            p
        );
        assert!(encode_properties(&[Property {
            kind: 2,
            value: PropertyValue::Bytes(vec![])
        }])
        .is_err());
        let mut b = vec![];
        encode_varint(u64::MAX, &mut b);
        b.push(0);
        b.extend([1, 0]);
        assert!(decode_properties(&b, Limits::default()).is_err());
        let mut b = vec![1];
        encode_varint(65536, &mut b);
        assert!(decode_properties(&b, Limits::default()).is_err());
    }

    #[test]
    fn subgroup_shared_vector_every_split() {
        // Derived §11.4.2 Figures 24-25. Shared independently with Web codec.
        let mut writer = SubgroupWriter::new(header(), Limits::default()).unwrap();
        let mut bytes = writer.header_bytes().to_vec();
        let first = object(4);
        writer.write_object(&first, &mut bytes).unwrap();
        let mut second = object(5);
        second.payload.clear();
        writer.write_object(&second, &mut bytes).unwrap();
        assert_eq!(bytes, hex("1501020380040001aa00000000"));
        for split in 0..=bytes.len() {
            let mut reader = SubgroupReader::new(Limits::default());
            let mut records = reader.push(&bytes[..split]).unwrap();
            records.extend(reader.push(&bytes[split..]).unwrap());
            reader.finish().unwrap();
            assert_eq!(records, vec![first.clone(), second.clone()]);
            assert_eq!(reader.header(), Some(&header()))
        }
        for split in 0..=bytes.len() {
            let mut reader = ChunkedSubgroupReader::new(Limits::default());
            let input = bytes::Bytes::copy_from_slice(&bytes);
            let mut records = reader.push(input.slice(..split)).unwrap();
            records.extend(reader.push(input.slice(split..)).unwrap());
            assert_eq!(
                records,
                [
                    first.clone().map_payload(copy_stream_payload),
                    second.clone().map_payload(copy_stream_payload)
                ]
            );
            assert_eq!(reader.header(), Some(&header()));
            reader.finish().unwrap();
        }
        let mut reader = SubgroupReader::new(Limits::default());
        let mut objects = vec![];
        for byte in &bytes {
            objects.extend(reader.push(&[*byte]).unwrap())
        }
        reader.finish().unwrap();
        assert_eq!(objects.len(), 2);
    }

    #[test]
    fn chunked_subgroup_releases_input_and_replays_owned_blocks() {
        use bytes::Bytes;
        let mut first = object(66_000);
        first.properties = vec![Property {
            kind: 3,
            value: PropertyValue::Bytes(vec![0xf1; 259]),
        }];
        first.payload = (0..40_000)
            .map(|i| (i % 251) as u8)
            .collect::<Vec<_>>()
            .into();
        let mut writer = SubgroupWriter::new(header(), Limits::default()).unwrap();
        let mut encoded = writer.header_bytes().to_vec();
        writer.write_object(&first, &mut encoded).unwrap();
        let prefix_len = encoded.len() - first.payload.len();
        let mut reader = ChunkedSubgroupReader::new(Limits::default());
        for byte in &encoded[..prefix_len] {
            assert!(reader
                .push(Bytes::copy_from_slice(&[*byte]))
                .unwrap()
                .is_empty());
        }
        let input = Bytes::from(encoded.clone());
        let mut actual = Vec::new();
        for start in (prefix_len..encoded.len()).step_by(1200) {
            let end = (start + 1200).min(encoded.len());
            actual.extend(reader.push(input.slice(start..end)).unwrap());
            assert!(input.is_unique(), "no input allocation retained");
        }
        reader.finish().unwrap();
        let [record] = actual.as_slice() else {
            panic!("expected one complete object")
        };
        assert_eq!(*record, first.clone().map_payload(copy_stream_payload));
        assert_eq!(
            record.payload.chunks().map(Bytes::len).collect::<Vec<_>>(),
            [16_384, 16_384, 7_232],
        );
        let pointers = record
            .payload
            .chunks()
            .map(|chunk| chunk.as_ptr())
            .collect::<Vec<_>>();

        let live = SubgroupWriter::new(header(), Limits::default())
            .unwrap()
            .write_object_chunks(record)
            .unwrap();
        assert_eq!(
            live[1..]
                .iter()
                .map(|chunk| chunk.as_ptr())
                .collect::<Vec<_>>(),
            pointers
        );
        assert_eq!(live.concat(), encoded[header().encode().len()..]);
        let mut writer = FetchWriter::new(9, GroupOrder::Ascending, Limits::default());
        let mut fetch = writer.header_bytes().to_vec();
        let chunks = writer.write_object_chunks(record).unwrap();
        assert_eq!(
            chunks[1..]
                .iter()
                .map(|chunk| chunk.as_ptr())
                .collect::<Vec<_>>(),
            pointers
        );
        for chunk in chunks {
            fetch.extend_from_slice(&chunk);
        }
        let mut reader = FetchReader::new(GroupOrder::Ascending, Limits::default());
        assert_eq!(reader.push(&fetch).unwrap(), [FetchRecord::Object(first)]);
        reader.finish().unwrap();
    }

    #[test]
    fn chunked_subgroup_compacts_tiny_fragments_and_requires_complete_payload() {
        use bytes::Bytes;
        let mut first = object(4);
        first.payload = vec![0xab; 96].into();
        let mut writer = SubgroupWriter::new(header(), Limits::default()).unwrap();
        let mut encoded = writer.header_bytes().to_vec();
        writer.write_object(&first, &mut encoded).unwrap();
        let mut reader = ChunkedSubgroupReader::new(Limits::default());
        let mut truncated = ChunkedSubgroupReader::new(Limits::default());
        for byte in &encoded[..encoded.len() - 1] {
            let chunk = Bytes::copy_from_slice(&[*byte]);
            assert!(reader.push(chunk.clone()).unwrap().is_empty());
            assert!(truncated.push(chunk).unwrap().is_empty());
        }
        assert!(truncated.finish().is_err());
        let result = reader.push(Bytes::from_static(&[0xab])).unwrap();
        assert_eq!(result[0].payload.chunks().count(), 1);
        assert_eq!(result, [first.map_payload(copy_stream_payload)]);
        reader.finish().unwrap();
    }

    #[test]
    fn shared_subgroup_payload_survives_later_pushes_and_reader_drop() {
        let mut writer = SubgroupWriter::new(header(), Limits::default()).unwrap();
        let mut first = object(4);
        first.payload = vec![0xa5; 120_000].into();
        let mut second = object(5);
        second.payload = vec![0x5a; 120_000].into();

        let mut encoded = writer.header_bytes().to_vec();
        writer.write_object(&first, &mut encoded).unwrap();
        let mut reader = SubgroupReader::new_shared(Limits::default());
        let mut decoded = Vec::new();
        for chunk in encoded.chunks(16_384) {
            decoded.extend(reader.push(chunk).unwrap());
        }
        assert_eq!(decoded.len(), 1);
        let cached = decoded.pop().unwrap();

        encoded.clear();
        writer.write_object(&second, &mut encoded).unwrap();
        for chunk in encoded.chunks(16_384) {
            decoded.extend(reader.push(chunk).unwrap());
        }
        reader.finish().unwrap();
        drop(reader);
        assert_eq!(cached, first);
        assert_eq!(decoded, vec![second]);
    }

    #[test]
    fn subgroup_property_error_preserves_output_and_delta_state() {
        let mut writer = SubgroupWriter::new(header(), Limits::default()).unwrap();
        let mut encoded = writer.header_bytes().to_vec();
        writer.write_object(&object(4), &mut encoded).unwrap();
        let valid_prefix = encoded.clone();
        let mut invalid = object(5);
        invalid.properties.push(Property {
            kind: 1,
            value: PropertyValue::VarInt(3),
        });
        assert!(writer.write_object(&invalid, &mut encoded).is_err());
        assert_eq!(encoded, valid_prefix);
        let retry = object(5);
        writer.write_object(&retry, &mut encoded).unwrap();
        let mut reader = SubgroupReader::new(Limits::default());
        assert_eq!(reader.push(&encoded).unwrap(), vec![object(4), retry]);
        reader.finish().unwrap();
    }

    #[test]
    fn every_subgroup_header_variant() {
        for properties in [false, true] {
            for end in [false, true] {
                for first in [false, true] {
                    for priority in [None, Some(255)] {
                        for mode in [
                            SubgroupIdMode::Zero,
                            SubgroupIdMode::FirstObject,
                            SubgroupIdMode::Explicit(u64::MAX),
                        ] {
                            let h = SubgroupHeader {
                                track_alias: u64::MAX,
                                group_id: u64::MAX,
                                subgroup_id: mode,
                                priority,
                                properties,
                                end_of_group: end,
                                first_object: first,
                            };
                            let mut o = object(u64::MAX);
                            o.group_id = u64::MAX;
                            o.subgroup_id = Some(match mode {
                                SubgroupIdMode::Zero => 0,
                                SubgroupIdMode::FirstObject => o.object_id,
                                SubgroupIdMode::Explicit(v) => v,
                            });
                            o.priority = priority.unwrap_or(128);
                            let mut w = SubgroupWriter::new(h.clone(), Limits::default()).unwrap();
                            let mut bytes = w.header_bytes().to_vec();
                            w.write_object(&o, &mut bytes).unwrap();
                            for split in 0..=bytes.len() {
                                let mut r = SubgroupReader::new(Limits::default());
                                let mut v = r.push(&bytes[..split]).unwrap();
                                v.extend(r.push(&bytes[split..]).unwrap());
                                r.finish().unwrap();
                                assert_eq!(v, vec![o.clone()]);
                                assert_eq!(r.header(), Some(&h))
                            }
                        }
                    }
                }
            }
        }
        for kind in [0, 5, 0x16, 0x17, 0x1e, 0x36, 0x56, 0x76, 0x7f, 0x80] {
            assert!(SubgroupReader::new(Limits::default())
                .push(&[kind, 0, 0, 0])
                .is_err())
        }
    }

    #[test]
    fn subgroup_status_deltas_malformed_and_limits() {
        let mut w = SubgroupWriter::new(header(), Limits::default()).unwrap();
        let mut bytes = w.header_bytes().to_vec();
        let mut a = object(4);
        a.properties = vec![Property {
            kind: 2,
            value: PropertyValue::VarInt(9),
        }];
        w.write_object(&a, &mut bytes).unwrap();
        let first_boundary = bytes.len();
        let mut b = object(17);
        b.payload.clear();
        b.status = ObjectStatus::EndOfGroup;
        w.write_object(&b, &mut bytes).unwrap();
        assert!(w.write_object(&object(18), &mut bytes).is_err());
        let mut r = SubgroupReader::new(Limits::default());
        assert_eq!(r.push(&bytes).unwrap(), vec![a, b]);
        r.finish().unwrap();
        for split in 0..bytes.len() {
            let mut r = SubgroupReader::new(Limits::default());
            let _ = r.push(&bytes[..split]);
            assert_eq!(
                r.finish().is_ok(),
                split == first_boundary,
                "FIN offset {split}"
            );
        }
        let mut b = header().encode();
        b.extend([0, 0, 0, 1]);
        assert!(SubgroupReader::new(Limits::default()).push(&b).is_err());
        let mut b = header().encode();
        b.extend([0, 2, 2, 9, 0, 3]);
        assert!(SubgroupReader::new(Limits::default()).push(&b).is_err());
        let mut b = header().encode();
        encode_varint(u64::MAX, &mut b);
        b.extend([0, 1, 1, 0, 0, 1, 1]);
        assert!(SubgroupReader::new(Limits::default()).push(&b).is_err());
        let limits = Limits {
            max_payload: 1,
            ..Limits::default()
        };
        let mut b = header().encode();
        b.extend([0, 0, 2]);
        assert!(SubgroupReader::new(limits).push(&b).is_err());
        let limits = Limits {
            max_buffer: 2,
            ..Limits::default()
        };
        assert!(SubgroupReader::new(limits).push(&[0; 3]).is_err());
    }

    #[test]
    fn every_datagram_variant_status_properties() {
        for status_present in [false, true] {
            for end in [false, true] {
                if status_present && end {
                    continue;
                }
                for zero in [false, true] {
                    for priority in [None, Some(42)] {
                        for props in [false, true] {
                            let mut o = object(if zero { 0 } else { 9 });
                            o.subgroup_id = None;
                            o.priority = priority.unwrap_or(128);
                            if props {
                                o.properties = vec![Property {
                                    kind: 0x39,
                                    value: PropertyValue::Bytes(vec![255, 0]),
                                }]
                            }
                            if status_present {
                                o.payload.clear()
                            }
                            let d = Datagram {
                                track_alias: u64::MAX,
                                object: o,
                                priority,
                                zero_object_id: zero,
                                end_of_group: end,
                                status_present,
                            };
                            let bytes = d.encode(Limits::default()).unwrap();
                            assert_eq!(Datagram::decode(&bytes, Limits::default()).unwrap(), d);
                        }
                    }
                }
            }
        }
        for kind in [
            0x10, 0x1f, 0x22, 0x23, 0x26, 0x27, 0x2a, 0x2b, 0x2e, 0x2f, 0x30, 0x80,
        ] {
            assert!(Datagram::decode(&[kind, 0, 0, 0, 0], Limits::default()).is_err())
        }
        assert!(Datagram::decode(&[1, 0, 0, 0, 0, 0], Limits::default()).is_err());
        for status in [ObjectStatus::EndOfGroup, ObjectStatus::EndOfTrack] {
            let mut o = object(8);
            o.subgroup_id = None;
            o.payload.clear();
            o.status = status;
            let d = Datagram {
                track_alias: 1,
                object: o,
                priority: Some(128),
                zero_object_id: false,
                end_of_group: false,
                status_present: true,
            };
            let mut bytes = d.encode(Limits::default()).unwrap();
            assert_eq!(Datagram::decode(&bytes, Limits::default()).unwrap(), d);
            bytes.push(0);
            assert!(Datagram::decode(&bytes, Limits::default()).is_err())
        }
    }

    #[test]
    fn fetch_state_ranges_descending_every_split() {
        for order in [GroupOrder::Ascending, GroupOrder::Descending] {
            let mut a = object(4);
            a.subgroup_id = Some(0);
            let mut b = a.clone();
            b.object_id = 5;
            b.properties = vec![Property {
                kind: 2,
                value: PropertyValue::VarInt(9),
            }];
            let range = FetchRecord::EndOfRange {
                kind: RangeKind::Unknown,
                location: Location {
                    group_id: 2,
                    object_id: 10,
                },
            };
            let mut c = b.clone();
            c.group_id = if order == GroupOrder::Ascending { 3 } else { 1 };
            c.object_id = 0;
            c.subgroup_id = None;
            let records = vec![
                FetchRecord::Object(a),
                FetchRecord::Object(b),
                range,
                FetchRecord::Object(c),
            ];
            let mut w = FetchWriter::new(u64::MAX, order, Limits::default());
            let mut bytes = w.header_bytes().to_vec();
            for rec in &records {
                w.write_record(rec, &mut bytes).unwrap()
            }
            for split in 0..=bytes.len() {
                let mut r = FetchReader::new(order, Limits::default());
                let mut decoded = r.push(&bytes[..split]).unwrap();
                decoded.extend(r.push(&bytes[split..]).unwrap());
                r.finish().unwrap();
                assert_eq!(decoded, records);
                assert_eq!(r.request_id(), Some(u64::MAX))
            }
            let mut r = FetchReader::new(order, Limits::default());
            let mut decoded = vec![];
            for byte in bytes {
                decoded.extend(r.push(&[byte]).unwrap())
            }
            r.finish().unwrap();
            assert_eq!(decoded, records);
        }
    }

    #[test]
    fn all_fetch_flag_variants_and_range_state() {
        for flags in 0u64..128 {
            let mut first = vec![0x1f, 2, 3, 4, 128, 1, 0xaa]; // Explicit subgroup=3.
            let mut record = vec![];
            encode_varint(flags, &mut record);
            if flags & 8 != 0 {
                record.push(0)
            }
            if flags & 0x40 == 0 && flags & 3 == 3 {
                record.push(9)
            }
            if flags & 4 != 0 {
                record.push(1)
            }
            if flags & 0x10 != 0 {
                record.push(17)
            }
            if flags & 0x20 != 0 {
                record.extend([2, 2, 9])
            }
            record.extend([1, 0xbb]);
            first.extend(record);
            let mut bytes = vec![5, 0];
            bytes.extend(first);
            for split in 0..=bytes.len() {
                let mut r = FetchReader::new(GroupOrder::Ascending, Limits::default());
                let mut v = r.push(&bytes[..split]).unwrap();
                v.extend(r.push(&bytes[split..]).unwrap());
                r.finish().unwrap();
                assert_eq!(v.len(), 2);
                let FetchRecord::Object(last) = &v[1] else {
                    panic!()
                };
                assert_eq!(last.group_id, if flags & 8 != 0 { 3 } else { 2 });
                assert_eq!(
                    last.object_id,
                    if flags & 4 != 0 {
                        if flags & 8 != 0 {
                            1
                        } else {
                            7
                        }
                    } else {
                        5
                    }
                );
                assert_eq!(
                    last.subgroup_id,
                    if flags & 0x40 != 0 {
                        None
                    } else {
                        Some(match flags & 3 {
                            0 => 0,
                            1 => 3,
                            2 => 4,
                            3 => 9,
                            _ => unreachable!(),
                        })
                    }
                );
                assert_eq!(last.priority, if flags & 0x10 != 0 { 17 } else { 128 });
                assert_eq!(last.properties.len(), usize::from(flags & 0x20 != 0));
                assert_eq!(last.payload, vec![0xbb]);
            }
            let mut w = FetchWriter::new(0, GroupOrder::Ascending, Limits::default());
            let mut serialized = Vec::new();
            w.write_serialized(&bytes[2..9], &mut serialized).unwrap();
            w.write_serialized(&bytes[9..], &mut serialized).unwrap();
            assert_eq!(serialized, bytes[2..]);
        }
        // Range-only first record uses ABSOLUTE IDs, and must not manufacture a prior priority.
        let bytes = hex("0500808c0204");
        let mut r = FetchReader::new(GroupOrder::Ascending, Limits::default());
        assert_eq!(
            r.push(&bytes).unwrap(),
            vec![FetchRecord::EndOfRange {
                kind: RangeKind::NonExistent,
                location: Location {
                    group_id: 2,
                    object_id: 4
                }
            }]
        );
        assert!(r.push(&[0, 1, 0]).is_err());
        let mut r = FetchReader::new(GroupOrder::Ascending, Limits::default());
        let bytes = hex("05001f0203048001aa808c02080101bb");
        let v = r.push(&bytes).unwrap();
        assert_eq!(v.len(), 3);
        if let FetchRecord::Object(o) = &v[2] {
            assert_eq!(o.object_id, 9);
            assert_eq!(o.subgroup_id, Some(3));
            assert_eq!(o.priority, 128)
        } else {
            panic!()
        }
    }

    #[test]
    fn fetch_malformed_overflow_and_transactional_writer() {
        for flags in [0, 4, 8, 0x0c, 0x0d, 0x0e, 0x80, 0x8d, 0x10d] {
            let mut bytes = vec![5, 0];
            encode_varint(flags, &mut bytes);
            bytes.extend([0; 20]);
            assert!(FetchReader::new(GroupOrder::Ascending, Limits::default())
                .push(&bytes)
                .is_err())
        }
        let mut bytes = vec![5, 0, 0x1c];
        encode_varint(u64::MAX, &mut bytes);
        bytes.extend([0, 0, 1, 1, 8, 0, 1, 1]);
        assert!(FetchReader::new(GroupOrder::Ascending, Limits::default())
            .push(&bytes)
            .is_err());
        let mut bytes = vec![5, 0, 0x1c, 0, 0, 0, 1, 1, 8, 0, 1, 1];
        assert!(FetchReader::new(GroupOrder::Descending, Limits::default())
            .push(&bytes)
            .is_err());
        bytes.clear();
        let mut w = FetchWriter::new(0, GroupOrder::Ascending, Limits::default());
        let mut out = vec![99];
        let mut o = object(1);
        o.status = ObjectStatus::EndOfTrack;
        assert!(w.write_record(&FetchRecord::Object(o), &mut out).is_err());
        assert_eq!(out, vec![99]);
        let mut o = object(1);
        o.subgroup_id = Some(0);
        let mut invalid = o.clone();
        invalid.properties.push(Property {
            kind: 1,
            value: PropertyValue::VarInt(3),
        });
        assert!(w
            .write_record(&FetchRecord::Object(invalid), &mut out)
            .is_err());
        assert_eq!(out, vec![99]);
        w.write_record(&FetchRecord::Object(o), &mut out).unwrap();
        assert_eq!(out[1], 0x1c);
    }

    #[test]
    fn control_full_u64_framing_every_split_and_limits() {
        let messages = vec![
            ControlMessage {
                kind: 0x2f00,
                payload: hex("0501ff"),
            },
            ControlMessage {
                kind: 3,
                payload: vec![0, 0, 0, 0],
            },
        ];
        let bytes = messages
            .iter()
            .flat_map(|m| m.encode().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(&bytes[..4], &[0xaf, 0, 3, 5]);
        for split in 0..=bytes.len() {
            let mut r = ControlReader::new(Limits::default());
            let mut out = r.push(&bytes[..split]).unwrap();
            out.extend(r.push(&bytes[split..]).unwrap());
            r.finish().unwrap();
            assert_eq!(out, messages)
        }
        assert!(ControlMessage {
            kind: 1,
            payload: vec![]
        }
        .encode()
        .is_err());
        assert!(ControlMessage {
            kind: 3,
            payload: vec![0; 65536]
        }
        .encode()
        .is_err());
        assert!(ControlMessage::decode(&[3, 0, 0, 0], Limits::default()).is_err());
        let mut r = ControlReader::new(Limits::default());
        r.push(&[3, 0x80]).unwrap();
        assert!(r.finish().is_err());
        assert!(validate_request_id(u64::MAX, true).is_ok());
        assert!(validate_request_id(0, false).is_ok());
        assert!(validate_request_id(1, false).is_err());
    }

    #[test]
    fn inherited_priority_and_failed_readers_are_sticky() {
        let mut h = header();
        h.priority = None;
        let mut w = SubgroupWriter::new(h, Limits::default()).unwrap();
        let mut bytes = w.header_bytes().to_vec();
        let mut o = object(4);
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
    fn fetch_fin_at_every_offset_and_ranges_preserve_actual_fields() {
        // §11.4.4.2: absolute range locations; references after a range use
        // range location but the last actual subgroup and priority.
        let records = vec![
            FetchRecord::Object(object(4)),
            FetchRecord::EndOfRange {
                kind: RangeKind::Unknown,
                location: Location {
                    group_id: 2,
                    object_id: 9,
                },
            },
            FetchRecord::Object(object(10)),
        ];
        let mut w = FetchWriter::new(0, GroupOrder::Ascending, Limits::default());
        let mut bytes = w.header_bytes().to_vec();
        let mut boundaries = vec![bytes.len()];
        for record in &records {
            w.write_record(record, &mut bytes).unwrap();
            boundaries.push(bytes.len());
        }
        for split in 0..=bytes.len() {
            let mut r = FetchReader::new(GroupOrder::Ascending, Limits::default());
            r.push(&bytes[..split]).unwrap();
            assert_eq!(
                r.finish().is_ok(),
                boundaries.contains(&split),
                "FIN offset {split}"
            )
        }
        let mut w = FetchWriter::new(0, GroupOrder::Ascending, Limits::default());
        let mut out = vec![];
        w.write_serialized(&hex("1f0203040701aa"), &mut out)
            .unwrap();
        w.write_serialized(&hex("810c0209"), &mut out).unwrap();
        let last = w.write_serialized(&hex("0101bb"), &mut out).unwrap();
        let FetchRecord::Object(last) = last else {
            panic!()
        };
        assert_eq!(last.object_id, 10);
        assert_eq!(last.priority, 7);
        assert_eq!(last.subgroup_id, Some(3));
        let before = out.clone();
        assert!(w.write_serialized(&hex("8000"), &mut out).is_err());
        assert_eq!(out, before);
    }

    #[test]
    fn core_lifecycle_opaque_names() {
        let blocked = PublishSkipped {
            suffix: vec![vec![255]],
            track: vec![0, 255],
        };
        assert_eq!(
            PublishSkipped::decode(&blocked.encode().unwrap()).unwrap(),
            blocked
        );
        let message = GoAway {
            uri: b"https://example.test/".to_vec(),
            timeout: u64::MAX,
        };
        let bytes = message.encode().unwrap();
        assert_eq!(GoAway::decode(&bytes).unwrap(), message);
        assert!(GoAway {
            uri: vec![0; 8193],
            timeout: 0,
        }
        .encode()
        .is_err());
        assert!(PublishSkipped {
            suffix: vec![vec![1; 4096]],
            track: vec![0]
        }
        .encode()
        .is_err());
        assert!(PublishSkipped {
            suffix: vec![vec![]],
            track: vec![]
        }
        .encode()
        .is_err());
        assert!(
            PublishSkipped::decode(&protocol::encode_control(0xf, &[1, 0, 0]).unwrap()).is_err()
        );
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
            hex(line
                .split(r#""hex": ""#)
                .nth(1)
                .unwrap()
                .split('"')
                .next()
                .unwrap())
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

    #[test]
    fn draft23_literal_fetch_deltas_ranges_and_end_indicators() {
        let bytes = [
            5, 0, 0x1c, 8, 0, 7, 1, 0x41, 4, 0, 1, 0x42, 0x80, 0x80, 0x0c, 0, 0, 1, 0x43, 0x80,
            0x81,
        ];
        for split in 0..=bytes.len() {
            let mut reader = FetchReader::new(GroupOrder::Ascending, Limits::default());
            let mut records = reader.push(&bytes[..split]).unwrap();
            records.extend(reader.push(&bytes[split..]).unwrap());
            reader.finish().unwrap();
            assert!(matches!(&records[1], FetchRecord::Object(o) if o.object_id == 2));
            assert_eq!(records[2], FetchRecord::EndOfGroup);
            assert!(
                matches!(&records[3], FetchRecord::Object(o) if o.group_id == 9 && o.object_id == 0)
            );
            assert_eq!(records[4], FetchRecord::EndOfTrack);
        }
        for (flags, kind) in [
            (0x8c, RangeKind::NonExistent),
            (0x10c, RangeKind::Unknown),
            (0x20c, RangeKind::TimedOut),
            (0x40c, RangeKind::Gone),
        ] {
            let mut bytes = vec![5, 0];
            encode_varint(flags, &mut bytes);
            bytes.extend([8, 3]);
            encode_varint(flags, &mut bytes);
            bytes.extend([0, 0]); // Range deltas use +1; ordinary objects use +2.
            let mut reader = FetchReader::new(GroupOrder::Ascending, Limits::default());
            assert_eq!(
                reader.push(&bytes).unwrap(),
                vec![
                    FetchRecord::EndOfRange {
                        kind,
                        location: Location {
                            group_id: 8,
                            object_id: 3
                        }
                    },
                    FetchRecord::EndOfRange {
                        kind,
                        location: Location {
                            group_id: 8,
                            object_id: 4
                        }
                    }
                ]
            );
            reader.finish().unwrap();
        }
    }
}
