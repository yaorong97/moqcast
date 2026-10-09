use super::codec::*;
use super::*;
use crate::TransportError;

#[derive(Default)]
pub struct IncrementalSubgroupDecoder {
    buffer: Vec<u8>,
    offset: usize,
}

impl IncrementalSubgroupDecoder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push(&mut self, bytes: &[u8]) -> Result<Vec<(SubgroupObject, usize)>, TransportError> {
        self.buffer.extend_from_slice(bytes);
        let mut decoded = Vec::new();
        loop {
            match decode_subgroup_prefix(&self.buffer[self.offset..]) {
                Ok((object, consumed)) => {
                    self.offset += consumed;
                    decoded.push((object, consumed));
                }
                Err(TransportError::IncompleteFrame) => break,
                Err(error) => {
                    self.clear();
                    return Err(error);
                }
            }
        }
        if self.offset >= 64 * 1024 || self.offset.saturating_mul(2) >= self.buffer.len() {
            self.buffer.drain(..self.offset);
            self.offset = 0;
        }
        if self.buffer.len().saturating_sub(self.offset) > 16 * 1024 * 1024 {
            self.clear();
            return Err(TransportError::Protocol(
                "subgroup stream exceeds 16 MiB".into(),
            ));
        }
        Ok(decoded)
    }

    pub fn clear(&mut self) {
        self.buffer.clear();
        self.offset = 0;
    }
}

/// Serializes a cached group on one standard draft-18 FETCH stream. Every
/// object is encoded explicitly; subsequent objects can still be decoded
/// independently of the previous object's optional fields.
pub fn encode_fetch_stream(
    request_id: u64,
    objects: &[SubgroupObject],
) -> Result<Vec<u8>, TransportError> {
    let mut output = Vec::new();
    varint(FETCH_HEADER, &mut output)?;
    varint(request_id, &mut output)?;
    for object in objects {
        // subgroup ID present (0x03), absolute group (0x08), object (0x04)
        // and priority (0x10): 0x1f.  This is the normal first-object form
        // defined by section 11.4.4, not an application-specific marker.
        varint(0x1f, &mut output)?;
        varint(object.group_id, &mut output)?;
        varint(object.object_id, &mut output)?; // subgroup ID = first object ID
        varint(object.object_id, &mut output)?;
        output.push(object.priority);
        varint(object.payload.len() as u64, &mut output)?;
        output.extend_from_slice(&object.payload);
    }
    Ok(output)
}

pub fn decode_fetch_stream(input: &[u8]) -> Result<(u64, Vec<SubgroupObject>), TransportError> {
    let mut c = VarintCursor::new(input);
    if c.varint()? != FETCH_HEADER {
        return Err(TransportError::Protocol("expected FETCH_HEADER".into()));
    }
    let request_id = c.varint()?;
    let mut objects = Vec::new();
    while !c.remaining().is_empty() {
        if c.varint()? != 0x1f {
            return Err(TransportError::Protocol(
                "this MOQT subset supports only explicit FETCH objects".into(),
            ));
        }
        let group_id = c.varint()?;
        let subgroup_id = c.varint()?;
        let object_id = c.varint()?;
        if subgroup_id != object_id {
            return Err(TransportError::Protocol(
                "this MOQT subset expects one object per FETCH subgroup".into(),
            ));
        }
        let priority = c.byte()?;
        let payload_len = c.varint()? as usize;
        let payload = c.bytes_len(payload_len)?.to_vec();
        objects.push(SubgroupObject {
            track_alias: 0,
            group_id,
            object_id,
            priority,
            payload,
        });
    }
    Ok((request_id, objects))
}

/// Standard OBJECT_DATAGRAM using type 0: explicit object ID and publisher
/// priority, no properties or status. Its trailing bytes are the opaque MOQT
/// application payload.
pub fn encode_object_datagram(object: &ObjectDatagram) -> Result<Vec<u8>, TransportError> {
    let mut output = Vec::new();
    varint(OBJECT_DATAGRAM, &mut output)?;
    varint(object.track_alias, &mut output)?;
    varint(object.group_id, &mut output)?;
    varint(object.object_id, &mut output)?;
    output.push(object.priority);
    output.extend_from_slice(&object.payload);
    Ok(output)
}

pub fn decode_object_datagram(input: &[u8]) -> Result<ObjectDatagram, TransportError> {
    let mut c = VarintCursor::new(input);
    if c.varint()? != OBJECT_DATAGRAM {
        return Err(TransportError::Protocol(
            "unsupported OBJECT_DATAGRAM type".into(),
        ));
    }
    let track_alias = c.varint()?;
    let group_id = c.varint()?;
    let object_id = c.varint()?;
    let priority = c.byte()?;
    let payload = c.remaining().to_vec();
    if payload.is_empty() {
        return Err(TransportError::Protocol(
            "OBJECT_DATAGRAM has no payload".into(),
        ));
    }
    Ok(ObjectDatagram {
        track_alias,
        group_id,
        object_id,
        priority,
        payload,
    })
}

pub fn encode_subgroup(object: &SubgroupObject) -> Result<Vec<u8>, TransportError> {
    // Subgroup ID mode = 0, no properties, explicit priority, and
    // FIRST_OBJECT.  A one-object stream needs no application-specific
    // subgroup identifier; this is the standard 0x50 header form.
    let mut output = Vec::new();
    varint(SUBGROUP_HEADER_BASE, &mut output)?;
    varint(object.track_alias, &mut output)?;
    varint(object.group_id, &mut output)?;
    output.push(object.priority);
    varint(object.object_id, &mut output)?; // first Object ID Delta is absolute
    varint(object.payload.len() as u64, &mut output)?;
    output.extend_from_slice(&object.payload);
    Ok(output)
}

pub fn decode_subgroup(input: &[u8]) -> Result<SubgroupObject, TransportError> {
    let (object, consumed) = decode_subgroup_prefix(input)?;
    if consumed != input.len() {
        return Err(TransportError::Protocol(
            "this MOQT subset permits exactly one object per subgroup stream".into(),
        ));
    }
    Ok(object)
}

pub fn decode_subgroup_prefix(input: &[u8]) -> Result<(SubgroupObject, usize), TransportError> {
    let mut c = VarintCursor::new(input);
    let stream_type = c.varint()?;
    if stream_type != SUBGROUP_HEADER_BASE {
        return Err(TransportError::Protocol(format!(
            "unsupported subgroup header {stream_type:#x}"
        )));
    }
    let track_alias = c.varint()?;
    let group_id = c.varint()?;
    let priority = c.byte()?;
    let object_id = c.varint()?;
    let payload_len = c.varint()? as usize;
    let payload = c.bytes_len(payload_len)?.to_vec();
    Ok((
        SubgroupObject {
            track_alias,
            group_id,
            object_id,
            priority,
            payload,
        },
        c.offset,
    ))
}

/// Appends opaque object framing without allocating or copying its payload.
/// The caller must append exactly `payload_len` bytes after this header.
pub fn append_subgroup_header(
    output: &mut Vec<u8>,
    track_alias: u64,
    group_id: u64,
    object_id: u64,
    priority: u8,
    payload_len: usize,
) -> Result<(), TransportError> {
    varint(SUBGROUP_HEADER_BASE, output)?;
    varint(track_alias, output)?;
    varint(group_id, output)?;
    output.push(priority);
    varint(object_id, output)?;
    varint(payload_len as u64, output)
}

/// Appends a datagram header; the caller supplies the trailing opaque payload.
pub fn append_object_datagram_header(
    output: &mut Vec<u8>,
    track_alias: u64,
    group_id: u64,
    object_id: u64,
    priority: u8,
) -> Result<(), TransportError> {
    varint(OBJECT_DATAGRAM, output)?;
    varint(track_alias, output)?;
    varint(group_id, output)?;
    varint(object_id, output)?;
    output.push(priority);
    Ok(())
}

/// Starts a FETCH stream. Object headers and opaque payloads follow.
pub fn append_fetch_header(output: &mut Vec<u8>, request_id: u64) -> Result<(), TransportError> {
    varint(FETCH_HEADER, output)?;
    varint(request_id, output)
}

/// Appends an explicit FETCH object header without copying its payload.
pub fn append_fetch_object_header(
    output: &mut Vec<u8>,
    group_id: u64,
    object_id: u64,
    priority: u8,
    payload_len: usize,
) -> Result<(), TransportError> {
    varint(0x1f, output)?;
    varint(group_id, output)?;
    varint(object_id, output)?;
    varint(object_id, output)?;
    output.push(priority);
    varint(payload_len as u64, output)
}
