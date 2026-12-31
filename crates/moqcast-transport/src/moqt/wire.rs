use super::{session_error, wire_limits};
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
                if v.len() > wire_limits::MAX_PROPERTY_VALUE_BYTES {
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
            if n > wire_limits::MAX_PROPERTY_VALUE_BYTES as u64 {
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

#[cfg(test)]
mod tests {
    use super::super::test_hex;
    use super::*;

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
            let bytes = test_hex(bytes);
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
        assert_eq!(encode_properties(&p).unwrap(), test_hex("02090302ff00"));
        assert_eq!(
            decode_properties(&test_hex("02090302ff00"), Limits::default()).unwrap(),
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
}
