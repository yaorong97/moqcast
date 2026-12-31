//! MOQT draft-23 object datagram codec (§11.3).
use super::wire::*;
use super::{datagram_type, priority, StreamPayload};
use bytes::Bytes;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Datagram<P = Bytes> {
    pub track_alias: u64,
    pub object: Object<P>,
    pub priority: Option<u8>,
    pub zero_object_id: bool,
    pub end_of_group: bool,
    pub status_present: bool,
}

impl Datagram {
    pub fn encode(&self, limits: Limits) -> Result<Vec<u8>> {
        validate_object(&self.object, limits)?;
        if self
            .priority
            .is_some_and(|priority| priority != self.object.priority)
        {
            return Err(Error::Protocol("datagram priority differs from object"));
        }
        if self.object.subgroup_id.is_some() {
            return Err(Error::Protocol("datagram has subgroup"));
        }
        if self.zero_object_id && self.object.object_id != 0 {
            return Err(Error::Protocol("omitted nonzero object id"));
        }
        if self.status_present && (self.end_of_group || !self.object.payload.is_empty()) {
            return Err(Error::Protocol("invalid status datagram"));
        }
        if !self.status_present && self.object.status != ObjectStatus::Normal {
            return Err(Error::Protocol("missing datagram status"));
        }
        let kind = if self.object.properties.is_empty() {
            0
        } else {
            datagram_type::PROPERTIES
        } | if self.end_of_group {
            datagram_type::END_OF_GROUP
        } else {
            0
        } | if self.zero_object_id {
            datagram_type::ZERO_OBJECT_ID
        } else {
            0
        } | if self.priority.is_none() {
            datagram_type::OMIT_PRIORITY
        } else {
            0
        } | if self.status_present {
            datagram_type::STATUS
        } else {
            0
        };
        let mut out = Vec::new();
        encode_varint(kind, &mut out);
        encode_varint(self.track_alias, &mut out);
        encode_varint(self.object.group_id, &mut out);
        if !self.zero_object_id {
            encode_varint(self.object.object_id, &mut out)
        }
        if let Some(p) = self.priority {
            out.push(p)
        }
        if kind & datagram_type::PROPERTIES != 0 {
            write_properties(&self.object.properties, limits, &mut out)?
        }
        if self.status_present {
            encode_varint(self.object.status.value(), &mut out)
        } else {
            out.extend_from_slice(&self.object.payload)
        }
        Ok(out)
    }

    /// Decode with the default publisher priority of 128. Applications that
    /// established a different priority must use `decode_with_priority`.
    pub fn decode(input: &[u8], limits: Limits) -> Result<Self> {
        Self::decode_with_priority(input, limits, priority::DEFAULT_PUBLISHER)
    }

    pub fn decode_with_priority(
        input: &[u8],
        limits: Limits,
        default_priority: u8,
    ) -> Result<Self> {
        Self::decode_payload(input, limits, default_priority, Bytes::copy_from_slice)
    }

    /// Decode a datagram for caching, with the default publisher priority of 128.
    pub fn decode_for_storage(input: &[u8], limits: Limits) -> Result<Datagram<StreamPayload>> {
        Self::decode_payload(
            input,
            limits,
            priority::DEFAULT_PUBLISHER,
            StreamPayload::copy_from_slice,
        )
    }

    fn decode_payload<P>(
        input: &[u8],
        limits: Limits,
        default_priority: u8,
        copy_payload: impl FnOnce(&[u8]) -> P,
    ) -> Result<Datagram<P>> {
        if input.len() > limits.max_buffer {
            return Err(Error::Limit("datagram"));
        }
        let mut c = Cursor::new(input);
        let kind = c.int()?;
        if kind & !datagram_type::TYPE_MASK != 0
            || kind & datagram_type::CONFLICTING_FLAGS == datagram_type::CONFLICTING_FLAGS
        {
            return Err(Error::Protocol("invalid datagram type"));
        }
        let track_alias = c.int()?;
        let group_id = c.int()?;
        let object_id = if kind & datagram_type::ZERO_OBJECT_ID != 0 {
            0
        } else {
            c.int()?
        };
        let priority = if kind & datagram_type::OMIT_PRIORITY != 0 {
            None
        } else {
            Some(c.byte()?)
        };
        let properties = if kind & datagram_type::PROPERTIES != 0 {
            let p = c.properties(limits)?;
            if p.is_empty() {
                return Err(Error::Protocol("empty datagram properties"));
            }
            p
        } else {
            Vec::new()
        };
        let status = if kind & datagram_type::STATUS != 0 {
            ObjectStatus::from_value(c.int()?)?
        } else {
            ObjectStatus::Normal
        };
        let payload: &[u8] = if kind & datagram_type::STATUS != 0 {
            if !c.rest().is_empty() {
                return Err(Error::Protocol("trailing status datagram bytes"));
            }
            &[]
        } else {
            c.rest()
        };
        let object = Object {
            group_id,
            object_id,
            subgroup_id: None,
            priority: priority.unwrap_or(default_priority),
            status,
            properties,
            payload,
        };
        validate_object_len(&object, payload.len(), limits)?;
        Ok(Datagram {
            track_alias,
            object: object.map_payload(copy_payload),
            priority,
            zero_object_id: kind & datagram_type::ZERO_OBJECT_ID != 0,
            end_of_group: kind & datagram_type::END_OF_GROUP != 0,
            status_present: kind & datagram_type::STATUS != 0,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::super::test_object;
    use super::*;

    #[test]
    fn datagram_storage_decode_keeps_an_independent_payload() {
        let limits = Limits::default();
        let mut object = test_object(4);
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
                            let mut o = test_object(if zero { 0 } else { 9 });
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
            let mut o = test_object(8);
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
}
