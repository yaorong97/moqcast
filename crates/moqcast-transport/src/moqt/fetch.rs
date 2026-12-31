//! MOQT draft-23 FETCH stream framing (§11.4.3).
use super::wire::*;
use super::{fetch_flags, StreamPayload, FETCH_STREAM_TYPE};
use bytes::Bytes;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GroupOrder {
    Ascending,
    Descending,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangeKind {
    NonExistent,
    Unknown,
    TimedOut,
    Gone,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FetchRecord {
    Object(Object),
    EndOfRange { kind: RangeKind, location: Location },
    EndOfGroup,
    EndOfTrack,
}

#[derive(Default, Clone)]
struct FetchState {
    location: Option<Location>,
    subgroup: Option<u64>,
    priority: Option<u8>,
}

fn fetch_record(
    c: &mut Cursor<'_>,
    state: &FetchState,
    order: GroupOrder,
    limits: Limits,
) -> Result<(FetchRecord, FetchState)> {
    let flags = c.int()?;
    if matches!(flags, fetch_flags::END_OF_GROUP | fetch_flags::END_OF_TRACK) {
        let mut next = state.clone();
        let prior = next
            .location
            .as_mut()
            .ok_or(Error::Protocol("end without prior object"))?;
        prior.object_id = u64::MAX;
        return Ok((
            if flags == fetch_flags::END_OF_GROUP {
                FetchRecord::EndOfGroup
            } else {
                FetchRecord::EndOfTrack
            },
            next,
        ));
    }
    if matches!(
        flags,
        fetch_flags::RANGE_NON_EXISTENT
            | fetch_flags::RANGE_UNKNOWN
            | fetch_flags::RANGE_TIMED_OUT
            | fetch_flags::RANGE_GONE
    ) {
        let group = c.int()?;
        let object = c.int()?;
        let location = match state.location {
            None => Location {
                group_id: group,
                object_id: object,
            },
            Some(p) => Location {
                group_id: match order {
                    GroupOrder::Ascending => p.group_id.checked_add(group),
                    GroupOrder::Descending => p.group_id.checked_sub(group),
                }
                .ok_or(Error::DeltaOverflow("range delta overflow"))?,
                object_id: if group == 0 {
                    p.object_id
                        .checked_add(object)
                        .and_then(|v| v.checked_add(1))
                        .ok_or(Error::DeltaOverflow("range delta overflow"))?
                } else {
                    object
                },
            },
        };
        let mut next = state.clone();
        next.location = Some(location);
        return Ok((
            FetchRecord::EndOfRange {
                kind: match flags {
                    fetch_flags::RANGE_NON_EXISTENT => RangeKind::NonExistent,
                    fetch_flags::RANGE_UNKNOWN => RangeKind::Unknown,
                    fetch_flags::RANGE_TIMED_OUT => RangeKind::TimedOut,
                    _ => RangeKind::Gone,
                },
                location,
            },
            next,
        ));
    }
    if flags >= fetch_flags::END_OF_GROUP {
        return Err(Error::Protocol("invalid fetch flags"));
    }
    let prior = state.location;
    if prior.is_none() && flags & fetch_flags::LOCATION != fetch_flags::LOCATION {
        return Err(Error::Protocol("first fetch object needs group/object"));
    }
    let group_id = if flags & fetch_flags::GROUP_DELTA != 0 {
        let delta = c.int()?;
        match prior {
            None => delta,
            Some(p) => {
                let amount = delta
                    .checked_add(1)
                    .ok_or(Error::DeltaOverflow("group delta overflow"))?;
                match order {
                    GroupOrder::Ascending => p.group_id.checked_add(amount),
                    GroupOrder::Descending => p.group_id.checked_sub(amount),
                }
                .ok_or(Error::DeltaOverflow("group delta overflow"))?
            }
        }
    } else {
        prior
            .ok_or(Error::Protocol("missing prior group"))?
            .group_id
    };
    let subgroup_id = if flags & fetch_flags::NO_SUBGROUP != 0 {
        None
    } else {
        Some(match flags & fetch_flags::SUBGROUP_MASK {
            fetch_flags::SUBGROUP_ZERO => 0,
            fetch_flags::SUBGROUP_PREVIOUS => state
                .subgroup
                .ok_or(Error::Protocol("missing prior subgroup"))?,
            fetch_flags::SUBGROUP_INCREMENT => state
                .subgroup
                .ok_or(Error::Protocol("missing prior subgroup"))?
                .checked_add(1)
                .ok_or(Error::DeltaOverflow("subgroup overflow"))?,
            fetch_flags::SUBGROUP_EXPLICIT => c.int()?,
            _ => unreachable!(),
        })
    };
    let object_id = if flags & fetch_flags::OBJECT_DELTA != 0 {
        let delta = c.int()?;
        if flags & fetch_flags::GROUP_DELTA != 0 {
            delta
        } else {
            prior
                .ok_or(Error::Protocol("missing prior object"))?
                .object_id
                .checked_add(delta)
                .and_then(|v| v.checked_add(2))
                .ok_or(Error::DeltaOverflow("object overflow"))?
        }
    } else {
        prior
            .ok_or(Error::Protocol("missing prior object"))?
            .object_id
            .checked_add(1)
            .ok_or(Error::DeltaOverflow("object overflow"))?
    };
    let priority = if flags & fetch_flags::PRIORITY != 0 {
        c.byte()?
    } else {
        state
            .priority
            .ok_or(Error::Protocol("missing prior priority"))?
    };
    let properties = if flags & fetch_flags::PROPERTIES != 0 {
        c.properties(limits)?
    } else {
        Vec::new()
    };
    let n = c.size(limits.max_payload)?;
    let payload = Bytes::copy_from_slice(c.take(n)?);
    let object = Object {
        group_id,
        object_id,
        subgroup_id,
        priority,
        status: ObjectStatus::Normal,
        properties,
        payload,
    };
    let next = FetchState {
        location: Some(object.location()),
        subgroup: subgroup_id,
        priority: Some(priority),
    };
    Ok((FetchRecord::Object(object), next))
}

pub struct FetchReader {
    limits: Limits,
    order: GroupOrder,
    buffer: Vec<u8>,
    request_id: Option<u64>,
    state: FetchState,
    closed: bool,
    failed: bool,
}

impl FetchReader {
    pub fn new(order: GroupOrder, limits: Limits) -> Self {
        Self {
            limits,
            order,
            buffer: Vec::new(),
            request_id: None,
            state: FetchState::default(),
            closed: false,
            failed: false,
        }
    }

    pub fn request_id(&self) -> Option<u64> {
        self.request_id
    }

    pub fn push(&mut self, input: &[u8]) -> Result<Vec<FetchRecord>> {
        if self.closed || self.failed {
            return Err(Error::Protocol("reader closed"));
        }
        let result = self.push_inner(input);
        if result.is_err() {
            self.failed = true
        }
        result
    }

    fn push_inner(&mut self, input: &[u8]) -> Result<Vec<FetchRecord>> {
        if self
            .buffer
            .len()
            .checked_add(input.len())
            .filter(|n| *n <= self.limits.max_buffer)
            .is_none()
        {
            return Err(Error::Limit("stream buffer"));
        }
        self.buffer.extend_from_slice(input);
        let mut used = 0;
        let mut out = Vec::new();
        loop {
            let mut c = Cursor::new(&self.buffer[used..]);
            if self.request_id.is_none() {
                let parsed = (|| {
                    if c.int()? != FETCH_STREAM_TYPE {
                        return Err(Error::Protocol("invalid fetch header"));
                    }
                    c.int()
                })();
                match parsed {
                    Ok(id) => {
                        self.request_id = Some(id);
                        used += c.pos;
                        continue;
                    }
                    Err(Error::Incomplete) => break,
                    Err(e) => return Err(e),
                }
            }
            if c.rest().is_empty() {
                break;
            }
            if out.len() >= self.limits.max_items {
                return Err(Error::Limit("records per push"));
            }
            match fetch_record(&mut c, &self.state, self.order, self.limits) {
                Ok((record, state)) => {
                    used += c.pos;
                    self.state = state;
                    out.push(record)
                }
                Err(Error::Incomplete) => break,
                Err(e) => return Err(e),
            }
        }
        self.buffer.drain(..used);
        Ok(out)
    }

    pub fn finish(&mut self) -> Result<()> {
        if self.closed || self.failed {
            return Err(Error::Protocol("reader closed"));
        }
        self.closed = true;
        if self.request_id.is_none() || !self.buffer.is_empty() {
            return Err(Error::Protocol("FIN in serialized fetch"));
        }
        Ok(())
    }
}

pub struct FetchWriter {
    bytes: Vec<u8>,
    limits: Limits,
    order: GroupOrder,
    state: FetchState,
}

impl FetchWriter {
    pub fn new(request_id: u64, order: GroupOrder, limits: Limits) -> Self {
        let mut bytes = Vec::new();
        encode_varint(FETCH_STREAM_TYPE, &mut bytes);
        encode_varint(request_id, &mut bytes);
        Self {
            bytes,
            limits,
            order,
            state: FetchState::default(),
        }
    }

    pub fn header_bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub fn write_record(&mut self, record: &FetchRecord, out: &mut Vec<u8>) -> Result<()> {
        if matches!(record, FetchRecord::EndOfGroup | FetchRecord::EndOfTrack) {
            let mut location = self
                .state
                .location
                .ok_or(Error::Protocol("end without prior object"))?;
            encode_varint(
                if matches!(record, FetchRecord::EndOfGroup) {
                    fetch_flags::END_OF_GROUP
                } else {
                    fetch_flags::END_OF_TRACK
                },
                out,
            );
            location.object_id = u64::MAX;
            self.state.location = Some(location);
            return Ok(());
        }
        if let FetchRecord::EndOfRange { kind, location } = record {
            let mut bytes = Vec::new();
            encode_varint(
                match kind {
                    RangeKind::NonExistent => fetch_flags::RANGE_NON_EXISTENT,
                    RangeKind::Unknown => fetch_flags::RANGE_UNKNOWN,
                    RangeKind::TimedOut => fetch_flags::RANGE_TIMED_OUT,
                    RangeKind::Gone => fetch_flags::RANGE_GONE,
                },
                &mut bytes,
            );
            let (group, object) = match self.state.location {
                None => (location.group_id, location.object_id),
                Some(p) => {
                    let group = match self.order {
                        GroupOrder::Ascending => location.group_id.checked_sub(p.group_id),
                        GroupOrder::Descending => p.group_id.checked_sub(location.group_id),
                    }
                    .ok_or(Error::Protocol("range out of order"))?;
                    let object = if group == 0 {
                        location
                            .object_id
                            .checked_sub(p.object_id)
                            .and_then(|v| v.checked_sub(1))
                            .ok_or(Error::Protocol("range out of order"))?
                    } else {
                        location.object_id
                    };
                    (group, object)
                }
            };
            encode_varint(group, &mut bytes);
            encode_varint(object, &mut bytes);
            out.extend(bytes);
            self.state.location = Some(*location);
            return Ok(());
        }
        let FetchRecord::Object(object) = record else {
            unreachable!()
        };
        self.write_object_header(object, object.payload.len(), out)?;
        out.extend_from_slice(&object.payload);
        Ok(())
    }

    /// Encode a FETCH object's fields and borrow its media bytes by reference.
    pub fn write_object_chunks(&mut self, object: &Object<StreamPayload>) -> Result<Vec<Bytes>> {
        let mut header = Vec::new();
        self.write_object_header(object, object.payload.len(), &mut header)?;
        Ok(object.payload.with_header(header.into()))
    }

    fn write_object_header<P>(
        &mut self,
        object: &Object<P>,
        len: usize,
        out: &mut Vec<u8>,
    ) -> Result<()> {
        validate_object_len(object, len, self.limits)?;
        if object.status != ObjectStatus::Normal {
            return Err(Error::Protocol("fetch cannot carry status"));
        }
        let (group_delta, object_delta) = match self.state.location {
            None => (Some(object.group_id), Some(object.object_id)),
            Some(p) if p.group_id == object.group_id => {
                let delta = if p.object_id.checked_add(1) == Some(object.object_id) {
                    None
                } else {
                    Some(
                        object
                            .object_id
                            .checked_sub(p.object_id)
                            .and_then(|v| v.checked_sub(2))
                            .ok_or(Error::Protocol("fetch objects out of order"))?,
                    )
                };
                (None, delta)
            }
            Some(p) => {
                let delta = match self.order {
                    GroupOrder::Ascending => object.group_id.checked_sub(p.group_id),
                    GroupOrder::Descending => p.group_id.checked_sub(object.group_id),
                }
                .and_then(|n| n.checked_sub(1))
                .ok_or(Error::Protocol("fetch groups out of order"))?;
                (Some(delta), Some(object.object_id))
            }
        };
        let (mode, subgroup) = match object.subgroup_id {
            None => (fetch_flags::NO_SUBGROUP, None),
            Some(0) => (fetch_flags::SUBGROUP_ZERO, None),
            Some(id) if self.state.subgroup == Some(id) => (fetch_flags::SUBGROUP_PREVIOUS, None),
            Some(id) if self.state.subgroup.and_then(|p| p.checked_add(1)) == Some(id) => {
                (fetch_flags::SUBGROUP_INCREMENT, None)
            }
            Some(id) => (fetch_flags::SUBGROUP_EXPLICIT, Some(id)),
        };
        let priority = self.state.priority != Some(object.priority);
        let flags = mode
            | (u64::from(group_delta.is_some()) * fetch_flags::GROUP_DELTA)
            | (u64::from(object_delta.is_some()) * fetch_flags::OBJECT_DELTA)
            | (u64::from(priority) * fetch_flags::PRIORITY)
            | (u64::from(!object.properties.is_empty()) * fetch_flags::PROPERTIES);
        let start = out.len();
        encode_varint(flags, out);
        if let Some(delta) = group_delta {
            encode_varint(delta, out);
        }
        if let Some(id) = subgroup {
            encode_varint(id, out);
        }
        if let Some(delta) = object_delta {
            encode_varint(delta, out);
        }
        if priority {
            out.push(object.priority);
        }
        if flags & fetch_flags::PROPERTIES != 0 {
            if let Err(error) = write_properties(&object.properties, self.limits, out) {
                out.truncate(start);
                return Err(error);
            }
        }
        encode_varint(len as u64, out);
        self.state = FetchState {
            location: Some(object.location()),
            subgroup: object.subgroup_id,
            priority: Some(object.priority),
        };
        Ok(())
    }

    /// Append a caller-selected header variant (§11.4.4), validating the
    /// complete serialized record and returning its decoded fields before
    /// committing writer state. This supports all noncanonical legal flags.
    pub fn write_serialized(
        &mut self,
        serialized: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<FetchRecord> {
        let mut c = Cursor::new(serialized);
        let (record, state) = fetch_record(&mut c, &self.state, self.order, self.limits)?;
        if !c.rest().is_empty() {
            return Err(Error::Protocol("trailing fetch record"));
        }
        out.extend_from_slice(serialized);
        self.state = state;
        Ok(record)
    }
}

#[cfg(test)]
mod tests {
    use super::super::{test_hex, test_object};
    use super::*;

    #[test]
    fn fetch_state_ranges_descending_every_split() {
        for order in [GroupOrder::Ascending, GroupOrder::Descending] {
            let mut a = test_object(4);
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
        let bytes = test_hex("0500808c0204");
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
        let bytes = test_hex("05001f0203048001aa808c02080101bb");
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
        let bytes = vec![5, 0, 0x1c, 0, 0, 0, 1, 1, 8, 0, 1, 1];
        assert!(FetchReader::new(GroupOrder::Descending, Limits::default())
            .push(&bytes)
            .is_err());
        let mut w = FetchWriter::new(0, GroupOrder::Ascending, Limits::default());
        let mut out = vec![99];
        let mut o = test_object(1);
        o.status = ObjectStatus::EndOfTrack;
        assert!(w.write_record(&FetchRecord::Object(o), &mut out).is_err());
        assert_eq!(out, vec![99]);
        let mut o = test_object(1);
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
    fn fetch_fin_at_every_offset_and_ranges_preserve_actual_fields() {
        // §11.4.4.2: absolute range locations; references after a range use
        // range location but the last actual subgroup and priority.
        let records = vec![
            FetchRecord::Object(test_object(4)),
            FetchRecord::EndOfRange {
                kind: RangeKind::Unknown,
                location: Location {
                    group_id: 2,
                    object_id: 9,
                },
            },
            FetchRecord::Object(test_object(10)),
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
        w.write_serialized(&test_hex("1f0203040701aa"), &mut out)
            .unwrap();
        w.write_serialized(&test_hex("810c0209"), &mut out).unwrap();
        let last = w.write_serialized(&test_hex("0101bb"), &mut out).unwrap();
        let FetchRecord::Object(last) = last else {
            panic!()
        };
        assert_eq!(last.object_id, 10);
        assert_eq!(last.priority, 7);
        assert_eq!(last.subgroup_id, Some(3));
        let before = out.clone();
        assert!(w.write_serialized(&test_hex("8000"), &mut out).is_err());
        assert_eq!(out, before);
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
