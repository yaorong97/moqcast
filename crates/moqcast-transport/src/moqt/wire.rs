use super::session_error;
use super::StreamPayload;
use bytes::Bytes;
use thiserror::Error;

pub type Namespace = Vec<Vec<u8>>;
pub type TrackName = Vec<u8>;
pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum Error {
    #[error("incomplete MOQT input")]
    Incomplete,
    #[error("MOQT protocol violation: {0}")]
    Protocol(&'static str),
    #[error("MOQT invalid parameter: {0}")]
    InvalidParameter(&'static str),
    #[error("MOQT delta overflow: {0}")]
    DeltaOverflow(&'static str),
    #[error("MOQT invalid namespace: {0}")]
    InvalidNamespace(&'static str),
    #[error("MOQT invalid field: {0}")]
    InvalidField(&'static str),
    #[error("MOQT resource limit exceeded: {0}")]
    Limit(&'static str),
}
impl Error {
    /// Draft-23 session error code; callers supply the control/data parse category.
    pub fn session_error_code(&self, malformed: u32) -> u32 {
        match self {
            Self::InvalidParameter(_) => session_error::INVALID_PARAMETER,
            Self::DeltaOverflow(_) => session_error::DELTA_ENCODING_OVERFLOW,
            Self::InvalidNamespace(_) => session_error::INVALID_TRACK_NAMESPACE,
            Self::InvalidField(_) => session_error::INVALID_FIELD,
            Self::Limit(_) => session_error::FIELD_LENGTH_EXCEEDED,
            Self::Incomplete | Self::Protocol(_) => malformed,
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    pub max_payload: usize,
    pub max_properties: usize,
    pub max_buffer: usize,
    pub max_items: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            max_payload: 16 * 1024 * 1024,
            max_properties: 65535,
            max_buffer: 17 * 1024 * 1024,
            max_items: 4096,
        }
    }
}
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Location {
    pub group_id: u64,
    pub object_id: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PropertyValue {
    VarInt(u64),
    Bytes(Vec<u8>),
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Property {
    pub kind: u64,
    pub value: PropertyValue,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObjectStatus {
    Normal,
    EndOfGroup,
    EndOfTrack,
}
impl ObjectStatus {
    pub fn value(self) -> u64 {
        match self {
            Self::Normal => 0,
            Self::EndOfGroup => 3,
            Self::EndOfTrack => 4,
        }
    }
    pub fn from_value(value: u64) -> Result<Self> {
        match value {
            0 => Ok(Self::Normal),
            3 => Ok(Self::EndOfGroup),
            4 => Ok(Self::EndOfTrack),
            _ => Err(Error::Protocol("invalid object status")),
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Object<P = Bytes> {
    pub group_id: u64,
    pub object_id: u64,
    pub subgroup_id: Option<u64>,
    pub priority: u8,
    pub status: ObjectStatus,
    pub properties: Vec<Property>,
    pub payload: P,
}
impl<P> Object<P> {
    pub fn location(&self) -> Location {
        Location {
            group_id: self.group_id,
            object_id: self.object_id,
        }
    }
    pub fn map_payload<T>(self, map: impl FnOnce(P) -> T) -> Object<T> {
        Object {
            group_id: self.group_id,
            object_id: self.object_id,
            subgroup_id: self.subgroup_id,
            priority: self.priority,
            status: self.status,
            properties: self.properties,
            payload: map(self.payload),
        }
    }
}

/// Draft-23 §8.1 vi64, deliberately not QUIC's variable-length integer.
pub fn encode_varint(value: u64, out: &mut Vec<u8>) {
    let len = (1..=8).find(|n| value < (1u64 << (7 * n))).unwrap_or(9);
    if len == 9 {
        out.push(255);
        out.extend_from_slice(&value.to_be_bytes());
        return;
    }
    let prefix = if len == 1 { 0 } else { 255u8 << (9 - len) };
    out.push(prefix | ((value >> (8 * (len - 1))) as u8));
    out.extend_from_slice(&value.to_be_bytes()[9 - len..]);
}
pub fn decode_varint(input: &[u8]) -> Result<(u64, usize)> {
    let first = *input.first().ok_or(Error::Incomplete)?;
    let ones = first.leading_ones() as usize;
    let len = ones + 1;
    if input.len() < len {
        return Err(Error::Incomplete);
    }
    let mut value = if ones == 8 {
        0
    } else {
        (first & (127u8 >> ones)) as u64
    };
    for byte in &input[1..len] {
        value = (value << 8) | u64::from(*byte);
    }
    Ok((value, len))
}
pub(crate) struct Cursor<'a> {
    pub input: &'a [u8],
    pub pos: usize,
}
impl<'a> Cursor<'a> {
    pub fn new(input: &'a [u8]) -> Self {
        Self { input, pos: 0 }
    }
    pub fn rest(&self) -> &'a [u8] {
        &self.input[self.pos..]
    }
    pub fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self
            .pos
            .checked_add(n)
            .ok_or(Error::Limit("length overflow"))?;
        if end > self.input.len() {
            return Err(Error::Incomplete);
        }
        let bytes = &self.input[self.pos..end];
        self.pos = end;
        Ok(bytes)
    }
    pub fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    pub fn int(&mut self) -> Result<u64> {
        let (v, n) = decode_varint(self.rest())?;
        self.pos += n;
        Ok(v)
    }
    pub fn size(&mut self, max: usize) -> Result<usize> {
        let n = self.int()?;
        if n > max as u64 {
            return Err(Error::Limit("declared length"));
        }
        usize::try_from(n).map_err(|_| Error::Limit("length overflow"))
    }
    pub fn properties(&mut self, limits: Limits) -> Result<Vec<Property>> {
        let n = self.size(limits.max_properties)?;
        decode_properties(self.take(n)?, limits).map_err(|e| {
            if e == Error::Incomplete {
                Error::Protocol("truncated property block")
            } else {
                e
            }
        })
    }
}
/// Opaque parity-encoded key/value pairs (§1.4.3). Equal types are preserved:
/// duplicate legality is property/setup-option-specific, not generic wire syntax.
pub fn encode_properties(properties: &[Property]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    let mut previous = 0;
    for property in properties {
        let delta = property
            .kind
            .checked_sub(previous)
            .ok_or(Error::Protocol("properties not ascending"))?;
        encode_varint(delta, &mut out);
        match (&property.value, property.kind & 1) {
            (PropertyValue::VarInt(v), 0) => encode_varint(*v, &mut out),
            (PropertyValue::Bytes(v), 1) => {
                if v.len() > 65535 {
                    return Err(Error::Protocol("property value exceeds 65535"));
                }
                encode_varint(v.len() as u64, &mut out);
                out.extend_from_slice(v);
            }
            _ => return Err(Error::Protocol("property parity mismatch")),
        }
        previous = property.kind;
    }
    Ok(out)
}
pub fn decode_properties(input: &[u8], limits: Limits) -> Result<Vec<Property>> {
    if input.len() > limits.max_properties {
        return Err(Error::Limit("properties"));
    }
    let mut c = Cursor::new(input);
    let mut out = Vec::new();
    let mut previous = 0u64;
    while !c.rest().is_empty() {
        if out.len() >= limits.max_items {
            return Err(Error::Limit("property count"));
        }
        let kind = previous
            .checked_add(c.int()?)
            .ok_or(Error::Protocol("property type overflow"))?;
        let value = if kind & 1 == 0 {
            PropertyValue::VarInt(c.int()?)
        } else {
            let n = c.int()?;
            if n > 65535 {
                return Err(Error::Protocol("property value exceeds 65535"));
            }
            let n = usize::try_from(n).map_err(|_| Error::Limit("property length"))?;
            PropertyValue::Bytes(c.take(n)?.to_vec())
        };
        out.push(Property { kind, value });
        previous = kind;
    }
    Ok(out)
}
pub(crate) fn write_properties(
    properties: &[Property],
    limits: Limits,
    out: &mut Vec<u8>,
) -> Result<()> {
    if properties.len() > limits.max_items {
        return Err(Error::Limit("property count"));
    }
    let bytes = encode_properties(properties)?;
    if bytes.len() > limits.max_properties {
        return Err(Error::Limit("properties"));
    }
    encode_varint(bytes.len() as u64, out);
    out.extend(bytes);
    Ok(())
}
pub(crate) fn validate_object(object: &Object, limits: Limits) -> Result<()> {
    validate_object_len(object, object.payload.len(), limits)
}
pub(crate) fn validate_object_len<P>(object: &Object<P>, len: usize, limits: Limits) -> Result<()> {
    if len > limits.max_payload {
        return Err(Error::Limit("payload"));
    }
    if object.status != ObjectStatus::Normal && (len != 0 || !object.properties.is_empty()) {
        return Err(Error::Protocol("non-normal object has payload/properties"));
    }
    Ok(())
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Datagram<P = Bytes> {
    pub track_alias: u64,
    pub object: Object<P>,
    pub priority: Option<u8>,
    pub zero_object_id: bool,
    pub end_of_group: bool,
    pub status_present: bool,
}
// OBJECT_DATAGRAM type bits (§11.2).
const DATAGRAM_PROPERTIES: u64 = 0x01;
const DATAGRAM_END_OF_GROUP: u64 = 0x02;
const DATAGRAM_ZERO_OBJECT_ID: u64 = 0x04;
const DATAGRAM_OMIT_PRIORITY: u64 = 0x08;
const DATAGRAM_STATUS: u64 = 0x20;
const DATAGRAM_TYPE_MASK: u64 = DATAGRAM_PROPERTIES
    | DATAGRAM_END_OF_GROUP
    | DATAGRAM_ZERO_OBJECT_ID
    | DATAGRAM_OMIT_PRIORITY
    | DATAGRAM_STATUS;
const DATAGRAM_CONFLICTING_FLAGS: u64 = DATAGRAM_END_OF_GROUP | DATAGRAM_STATUS;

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
            DATAGRAM_PROPERTIES
        } | if self.end_of_group {
            DATAGRAM_END_OF_GROUP
        } else {
            0
        } | if self.zero_object_id {
            DATAGRAM_ZERO_OBJECT_ID
        } else {
            0
        } | if self.priority.is_none() {
            DATAGRAM_OMIT_PRIORITY
        } else {
            0
        } | if self.status_present {
            DATAGRAM_STATUS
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
        if kind & DATAGRAM_PROPERTIES != 0 {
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
        Self::decode_with_priority(input, limits, 128)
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
        Self::decode_payload(input, limits, 128, StreamPayload::copy_from_slice)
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
        if kind & !DATAGRAM_TYPE_MASK != 0
            || kind & DATAGRAM_CONFLICTING_FLAGS == DATAGRAM_CONFLICTING_FLAGS
        {
            return Err(Error::Protocol("invalid datagram type"));
        }
        let track_alias = c.int()?;
        let group_id = c.int()?;
        let object_id = if kind & DATAGRAM_ZERO_OBJECT_ID != 0 {
            0
        } else {
            c.int()?
        };
        let priority = if kind & DATAGRAM_OMIT_PRIORITY != 0 {
            None
        } else {
            Some(c.byte()?)
        };
        let properties = if kind & DATAGRAM_PROPERTIES != 0 {
            let p = c.properties(limits)?;
            if p.is_empty() {
                return Err(Error::Protocol("empty datagram properties"));
            }
            p
        } else {
            Vec::new()
        };
        let status = if kind & DATAGRAM_STATUS != 0 {
            ObjectStatus::from_value(c.int()?)?
        } else {
            ObjectStatus::Normal
        };
        let payload: &[u8] = if kind & DATAGRAM_STATUS != 0 {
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
            zero_object_id: kind & DATAGRAM_ZERO_OBJECT_ID != 0,
            end_of_group: kind & DATAGRAM_END_OF_GROUP != 0,
            status_present: kind & DATAGRAM_STATUS != 0,
        })
    }
}
