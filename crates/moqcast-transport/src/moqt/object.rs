use super::codec::*;
use super::*;
use crate::TransportError;

#[derive(Default)]
pub struct IncrementalSubgroupDecoder {
    buffer: Vec<u8>,
    frame_len: Option<usize>,
}

impl IncrementalSubgroupDecoder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push(&mut self, bytes: &[u8]) -> Result<Vec<(SubgroupObject, usize)>, TransportError> {
        self.push_with(bytes, |object| SubgroupObject {
            track_alias: object.track_alias,
            group_id: object.group_id,
            object_id: object.object_id,
            priority: object.priority,
            payload: object.payload.to_vec(),
        })
    }

    /// Converts a borrowed wire object before the backing buffer is reused.
    /// Media consumers can decode directly into their final payload allocation.
    pub fn push_with<T>(
        &mut self,
        mut bytes: &[u8],
        mut convert: impl FnMut(SubgroupObjectRef<'_>) -> T,
    ) -> Result<Vec<(T, usize)>, TransportError> {
        let mut decoded = Vec::new();
        while !bytes.is_empty() {
            if self.buffer.is_empty() {
                match subgroup_frame_len(bytes) {
                    Ok(len) if bytes.len() >= len => {
                        let (object, consumed) = decode_subgroup_prefix_ref(&bytes[..len])?;
                        decoded.push((convert(object), consumed));
                        bytes = &bytes[len..];
                        continue;
                    }
                    Ok(len) => {
                        // Reserve once, before copying any payload. Reuse this
                        // allocation for subsequent fragmented objects.
                        self.buffer.reserve_exact(len);
                        self.frame_len = Some(len);
                    }
                    Err(TransportError::IncompleteFrame) => {}
                    Err(error) => {
                        self.clear();
                        return Err(error);
                    }
                }
            }
            if self.frame_len.is_none() {
                // Only a fragmented header takes this byte-at-a-time path
                // (at most five QUIC varints plus the priority byte).
                self.buffer.push(bytes[0]);
                bytes = &bytes[1..];
                match subgroup_frame_len(&self.buffer) {
                    Ok(len) => {
                        self.buffer.reserve_exact(len - self.buffer.len());
                        self.frame_len = Some(len);
                    }
                    Err(TransportError::IncompleteFrame) => continue,
                    Err(error) => {
                        self.clear();
                        return Err(error);
                    }
                }
            }
            let len = self.frame_len.expect("complete subgroup header");
            let take = (len - self.buffer.len()).min(bytes.len());
            self.buffer.extend_from_slice(&bytes[..take]);
            bytes = &bytes[take..];
            if self.buffer.len() == len {
                let (object, consumed) = decode_subgroup_prefix_ref(&self.buffer)?;
                decoded.push((convert(object), consumed));
                // Never append the next object's bytes to this buffer, so
                // clearing it requires no tail compaction or payload move.
                self.clear();
            }
        }
        Ok(decoded)
    }

    pub fn clear(&mut self) {
        self.buffer.clear();
        self.frame_len = None;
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

/// A payload view valid only while its input buffer is borrowed.
#[derive(Debug, Clone, Copy)]
pub struct SubgroupObjectRef<'a> {
    pub track_alias: u64,
    pub group_id: u64,
    pub object_id: u64,
    pub priority: u8,
    pub payload: &'a [u8],
}

pub fn decode_subgroup_prefix(input: &[u8]) -> Result<(SubgroupObject, usize), TransportError> {
    let (object, consumed) = decode_subgroup_prefix_ref(input)?;
    Ok((
        SubgroupObject {
            track_alias: object.track_alias,
            group_id: object.group_id,
            object_id: object.object_id,
            priority: object.priority,
            payload: object.payload.to_vec(),
        },
        consumed,
    ))
}

const MAX_SUBGROUP_FRAME_LEN: usize = 16 * 1024 * 1024;

fn subgroup_frame_len(input: &[u8]) -> Result<usize, TransportError> {
    let (_, header_len, payload_len) = decode_subgroup_header(input)?;
    header_len
        .checked_add(payload_len)
        .filter(|len| *len <= MAX_SUBGROUP_FRAME_LEN)
        .ok_or_else(|| TransportError::Protocol("subgroup stream exceeds 16 MiB".into()))
}

fn decode_subgroup_header(
    input: &[u8],
) -> Result<(SubgroupObjectRef<'_>, usize, usize), TransportError> {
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
    let payload_len = usize::try_from(c.varint()?)
        .map_err(|_| TransportError::Protocol("subgroup payload length overflow".into()))?;
    Ok((
        SubgroupObjectRef {
            track_alias,
            group_id,
            object_id,
            priority,
            payload: &[],
        },
        c.offset,
        payload_len,
    ))
}

fn decode_subgroup_prefix_ref(
    input: &[u8],
) -> Result<(SubgroupObjectRef<'_>, usize), TransportError> {
    let (mut object, header_len, payload_len) = decode_subgroup_header(input)?;
    let end = header_len
        .checked_add(payload_len)
        .ok_or_else(|| TransportError::Protocol("subgroup payload length overflow".into()))?;
    object.payload = input
        .get(header_len..end)
        .ok_or(TransportError::IncompleteFrame)?;
    Ok((object, end))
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

#[cfg(test)]
mod incremental_buffer_tests {
    use super::*;

    fn wire(payload_len: usize) -> Vec<u8> {
        encode_subgroup(&SubgroupObject {
            track_alias: 300,
            group_id: 70000,
            object_id: 4,
            priority: 32,
            payload: vec![7; payload_len],
        })
        .unwrap()
    }

    #[test]
    fn fragmented_payload_reserves_once_and_reuses_allocation() {
        let wire = wire(120_000);
        let mut decoder = IncrementalSubgroupDecoder::new();
        assert!(decoder.push(&wire[..64]).unwrap().is_empty());
        let capacity = decoder.buffer.capacity();
        let ptr = decoder.buffer.as_ptr();
        assert!(capacity >= wire.len());
        let mut decoded = Vec::new();
        for chunk in wire[64..].chunks(4096) {
            decoded.extend(decoder.push(chunk).unwrap());
            assert_eq!(decoder.buffer.capacity(), capacity);
            assert_eq!(decoder.buffer.as_ptr(), ptr);
        }
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].1, wire.len());
        assert_eq!(decoded[0].0.payload, vec![7; 120_000]);
        assert!(decoder.buffer.is_empty());
        assert!(decoder.push(&wire[..64]).unwrap().is_empty());
        assert_eq!(decoder.buffer.as_ptr(), ptr);
        assert_eq!(decoder.buffer.capacity(), capacity);
    }

    #[test]
    fn next_complete_frame_borrows_input_after_fragment_completion() {
        let wire = wire(120_000);
        let mut decoder = IncrementalSubgroupDecoder::new();
        assert!(decoder.push(&wire[..wire.len() - 3]).unwrap().is_empty());
        let input = [&wire[wire.len() - 3..], wire.as_slice()].concat();
        let mut count = 0;
        let decoded = decoder
            .push_with(&input, |object| {
                count += 1;
                if count == 2 {
                    assert_eq!(
                        object.payload.as_ptr(),
                        input[3 + wire.len() - 120_000..].as_ptr()
                    );
                }
                object.payload.len()
            })
            .unwrap();
        assert_eq!(decoded, vec![(120_000, wire.len()); 2]);
        assert!(decoder.buffer.is_empty());
    }

    #[test]
    fn oversized_announced_frame_is_rejected_before_payload_allocation() {
        let mut header = Vec::new();
        append_subgroup_header(&mut header, 1, 0, 0, 32, MAX_SUBGROUP_FRAME_LEN).unwrap();
        let mut decoder = IncrementalSubgroupDecoder::new();
        assert!(decoder.push(&header).is_err());
        assert_eq!(decoder.buffer.capacity(), 0);
        assert!(decoder.frame_len.is_none());
        // Also exercise a varint/header split across reads and recovery.
        for byte in &header[..header.len() - 1] {
            assert!(decoder.push(&[*byte]).unwrap().is_empty());
        }
        assert!(decoder.push(&header[header.len() - 1..]).is_err());
        assert!(decoder.buffer.capacity() < 128);
        assert_eq!(decoder.push(&wire(3)).unwrap().len(), 1);
    }
}
