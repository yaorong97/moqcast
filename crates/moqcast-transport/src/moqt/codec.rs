use super::*;
use crate::TransportError;
use moqcast_core::Namespace;

pub(super) const APPLICATION_PAYLOAD_VERSION: u8 = 3;
pub(super) const APPLICATION_NO_DURATION: u64 = u64::MAX;

pub(super) fn encode_request_common(request: &Request) -> Result<Vec<u8>, TransportError> {
    let mut body = Vec::new();
    varint(request.request_id, &mut body)?;
    encode_namespace(&request.namespace, &mut body)?;
    bytes_prefixed(request.track.0.as_bytes(), &mut body)?;
    Ok(body)
}

pub(super) fn encode_location(
    location: Location,
    output: &mut Vec<u8>,
) -> Result<(), TransportError> {
    varint(location.group_id, output)?;
    varint(location.object_id, output)
}

pub(super) fn decode_location(c: &mut VarintCursor<'_>) -> Result<Location, TransportError> {
    Ok(Location {
        group_id: c.varint()?,
        object_id: c.varint()?,
    })
}

fn parameter_encoding(kind: u64) -> Result<ParameterEncoding, TransportError> {
    // draft-18 §10.2.2 through §10.2.14
    match kind {
        0x02 | 0x04 | 0x06 | 0x08 | 0x0a | 0x32 => Ok(ParameterEncoding::VarInt),
        0x03 | 0x21 => Ok(ParameterEncoding::Bytes),
        0x09 => Ok(ParameterEncoding::Location),
        0x10 | 0x20 | 0x22 => Ok(ParameterEncoding::Uint8),
        0x34 => Ok(ParameterEncoding::Namespace),
        _ => Err(TransportError::Protocol(format!(
            "unknown MOQT parameter {kind:#x}"
        ))),
    }
}

enum ParameterEncoding {
    VarInt,
    Uint8,
    Location,
    Bytes,
    Namespace,
}

pub(super) fn encode_parameters(
    parameters: &[Parameter],
    output: &mut Vec<u8>,
) -> Result<(), TransportError> {
    varint(parameters.len() as u64, output)?;
    let mut previous = 0;
    for (index, parameter) in parameters.iter().enumerate() {
        if index > 0 && parameter.kind <= previous {
            return Err(TransportError::Protocol(
                "MOQT parameters must be in ascending type order".into(),
            ));
        }
        varint(
            parameter
                .kind
                .checked_sub(previous)
                .ok_or_else(|| TransportError::Protocol("parameter type underflow".into()))?,
            output,
        )?;
        match (parameter_encoding(parameter.kind)?, &parameter.value) {
            (ParameterEncoding::VarInt, ParameterValue::VarInt(value)) => varint(*value, output)?,
            (ParameterEncoding::Uint8, ParameterValue::Uint8(value)) => output.push(*value),
            (ParameterEncoding::Location, ParameterValue::Location(value)) => {
                encode_location(*value, output)?
            }
            (ParameterEncoding::Bytes, ParameterValue::Bytes(value)) => {
                bytes_prefixed(value, output)?
            }
            (ParameterEncoding::Namespace, ParameterValue::Namespace(value)) => {
                encode_namespace(value, output)?
            }
            _ => {
                return Err(TransportError::Protocol(format!(
                    "invalid value for MOQT parameter {:#x}",
                    parameter.kind
                )))
            }
        }
        previous = parameter.kind;
    }
    Ok(())
}

pub(super) fn decode_parameters(
    c: &mut VarintCursor<'_>,
) -> Result<Vec<Parameter>, TransportError> {
    let count = c.varint()? as usize;
    let mut parameters = Vec::with_capacity(count);
    let mut previous = 0_u64;
    for index in 0..count {
        let delta = c.varint()?;
        let kind = previous
            .checked_add(delta)
            .ok_or_else(|| TransportError::Protocol("parameter type overflow".into()))?;
        if index > 0 && kind <= previous {
            return Err(TransportError::Protocol(
                "MOQT parameters are not ascending".into(),
            ));
        }
        let value = match parameter_encoding(kind)? {
            ParameterEncoding::VarInt => ParameterValue::VarInt(c.varint()?),
            ParameterEncoding::Uint8 => ParameterValue::Uint8(c.byte()?),
            ParameterEncoding::Location => ParameterValue::Location(decode_location(c)?),
            ParameterEncoding::Bytes => ParameterValue::Bytes(c.bytes_prefixed()?.to_vec()),
            ParameterEncoding::Namespace => ParameterValue::Namespace(decode_namespace(c)?),
        };
        parameters.push(Parameter { kind, value });
        previous = kind;
    }
    Ok(parameters)
}

pub(super) fn encode_key_value_pairs(
    pairs: &[KeyValuePair],
    output: &mut Vec<u8>,
) -> Result<(), TransportError> {
    let mut previous = 0;
    for (index, pair) in pairs.iter().enumerate() {
        if index > 0 && pair.kind <= previous {
            return Err(TransportError::Protocol(
                "key-value types must be ascending".into(),
            ));
        }
        varint(
            pair.kind
                .checked_sub(previous)
                .ok_or_else(|| TransportError::Protocol("key-value type underflow".into()))?,
            output,
        )?;
        match (&pair.value, pair.kind & 1) {
            (KeyValueValue::VarInt(value), 0) => varint(*value, output)?,
            (KeyValueValue::Bytes(value), 1) => bytes_prefixed(value, output)?,
            _ => {
                return Err(TransportError::Protocol(format!(
                    "invalid key-value encoding for type {:#x}",
                    pair.kind
                )))
            }
        }
        previous = pair.kind;
    }
    Ok(())
}

pub(super) fn decode_key_value_pairs(
    c: &mut VarintCursor<'_>,
) -> Result<Vec<KeyValuePair>, TransportError> {
    let mut pairs = Vec::new();
    let mut previous = 0_u64;
    while !c.remaining().is_empty() {
        let delta = c.varint()?;
        let kind = previous
            .checked_add(delta)
            .ok_or_else(|| TransportError::Protocol("key-value type overflow".into()))?;
        if !pairs.is_empty() && kind <= previous {
            return Err(TransportError::Protocol(
                "key-value types are not ascending".into(),
            ));
        }
        let value = if kind & 1 == 1 {
            KeyValueValue::Bytes(c.bytes_prefixed()?.to_vec())
        } else {
            KeyValueValue::VarInt(c.varint()?)
        };
        pairs.push(KeyValuePair { kind, value });
        previous = kind;
    }
    Ok(pairs)
}
pub(super) fn encode_namespace(
    namespace: &Namespace,
    output: &mut Vec<u8>,
) -> Result<(), TransportError> {
    varint(6, output)?;
    for field in [
        "tenant",
        namespace.tenant_id.as_str(),
        "room",
        namespace.room_id.0.as_str(),
        "publisher",
        namespace.publisher_id.0.as_str(),
    ] {
        bytes_prefixed(field.as_bytes(), output)?;
    }
    Ok(())
}
pub(super) fn decode_namespace(c: &mut VarintCursor<'_>) -> Result<Namespace, TransportError> {
    if c.varint()? != 6 {
        return Err(TransportError::Protocol(
            "MoqCast requires a six-field MOQT namespace".into(),
        ));
    }
    let mut fields = Vec::new();
    for _ in 0..6 {
        fields.push(
            String::from_utf8(c.bytes_prefixed()?.to_vec())
                .map_err(|_| TransportError::Protocol("namespace is not UTF-8".into()))?,
        );
    }
    if fields[0] != "tenant" || fields[2] != "room" || fields[4] != "publisher" {
        return Err(TransportError::Protocol(
            "invalid MoqCast namespace labels".into(),
        ));
    }
    Ok(Namespace {
        tenant_id: fields[1].clone(),
        room_id: moqcast_core::RoomId(fields[3].clone()),
        publisher_id: moqcast_core::UserId(fields[5].clone()),
    })
}
pub(super) fn encode_control(kind: u64, body: &[u8]) -> Result<Vec<u8>, TransportError> {
    if body.len() > u16::MAX as usize {
        return Err(TransportError::FrameTooLarge(body.len()));
    }
    let mut output = Vec::new();
    varint(kind, &mut output)?;
    output.extend_from_slice(&(body.len() as u16).to_be_bytes());
    output.extend_from_slice(body);
    Ok(output)
}
pub(super) fn decode_control(input: &[u8]) -> Result<(u64, &[u8]), TransportError> {
    let mut c = VarintCursor::new(input);
    let kind = c.varint()?;
    let len = u16::from_be_bytes(
        c.bytes_len(2)?
            .try_into()
            .map_err(|_| TransportError::Protocol("message length".into()))?,
    ) as usize;
    let body = c.bytes_len(len)?;
    if !c.remaining().is_empty() {
        return Err(TransportError::Protocol("trailing control bytes".into()));
    }
    Ok((kind, body))
}
pub(super) fn bytes_prefixed(bytes: &[u8], output: &mut Vec<u8>) -> Result<(), TransportError> {
    varint(bytes.len() as u64, output)?;
    output.extend_from_slice(bytes);
    Ok(())
}
pub(super) fn varint(value: u64, output: &mut Vec<u8>) -> Result<(), TransportError> {
    if value >= (1 << 62) {
        return Err(TransportError::Protocol(
            "MOQT varint exceeds 62 bits".into(),
        ));
    }
    let (len, tag) = if value < 64 {
        (1, 0)
    } else if value < 16384 {
        (2, 0x40)
    } else if value < 1_073_741_824 {
        (4, 0x80)
    } else {
        (8, 0xc0)
    };
    let bytes = value.to_be_bytes();
    output.extend_from_slice(&bytes[8 - len..]);
    let at = output.len() - len;
    output[at] |= tag;
    Ok(())
}
pub(super) struct VarintCursor<'a> {
    input: &'a [u8],
    pub(super) offset: usize,
}
impl<'a> VarintCursor<'a> {
    pub(super) fn new(input: &'a [u8]) -> Self {
        Self { input, offset: 0 }
    }
    pub(super) fn remaining(&self) -> &'a [u8] {
        &self.input[self.offset..]
    }
    pub(super) fn bytes_len(&mut self, len: usize) -> Result<&'a [u8], TransportError> {
        let end = self
            .offset
            .checked_add(len)
            .ok_or_else(|| TransportError::Protocol("offset overflow".into()))?;
        if end > self.input.len() {
            return Err(TransportError::IncompleteFrame);
        }
        let result = &self.input[self.offset..end];
        self.offset = end;
        Ok(result)
    }
    pub(super) fn byte(&mut self) -> Result<u8, TransportError> {
        Ok(self.bytes_len(1)?[0])
    }
    pub(super) fn varint(&mut self) -> Result<u64, TransportError> {
        let first = self.byte()?;
        let len = 1usize << (first >> 6);
        let mut value = (first & 0x3f) as u64;
        for byte in self.bytes_len(len - 1)? {
            value = (value << 8) | *byte as u64;
        }
        Ok(value)
    }
    pub(super) fn bytes_prefixed(&mut self) -> Result<&'a [u8], TransportError> {
        let len = self.varint()? as usize;
        self.bytes_len(len)
    }
}
