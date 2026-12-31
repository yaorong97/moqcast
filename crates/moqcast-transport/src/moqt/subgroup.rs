//! MOQT draft-23 subgroup stream framing (§11.4.2).
use super::wire::*;
use super::{priority, subgroup_type, StreamPayload};
use bytes::{Buf, Bytes, BytesMut};

// Only framing fields use this cursor. The payload itself never passes through it.
struct Fields<B>(B);

impl<B: Buf> Fields<B> {
    fn int(&mut self) -> Result<u64> {
        let contiguous = self.0.chunk();
        let first = *contiguous.first().ok_or(Error::Incomplete)?;
        let size = first.leading_ones() as usize + 1;
        if size <= contiguous.len() {
            let (value, _) = decode_varint(contiguous)?;
            self.0.advance(size);
            Ok(value)
        } else if size <= self.0.remaining() {
            let mut scratch = [0; 9];
            self.0.copy_to_slice(&mut scratch[..size]);
            Ok(decode_varint(&scratch[..size])?.0)
        } else {
            Err(Error::Incomplete)
        }
    }

    fn byte(&mut self) -> Result<u8> {
        if !self.0.has_remaining() {
            return Err(Error::Incomplete);
        }
        Ok(self.0.get_u8())
    }

    fn size(&mut self, max: usize) -> Result<usize> {
        let n = self.int()?;
        if n > max as u64 {
            return Err(Error::Limit("declared length"));
        }
        Ok(n as usize)
    }

    fn properties(&mut self, limits: Limits) -> Result<Vec<Property>> {
        let n = self.size(limits.max_properties)?;
        if self.0.remaining() < n {
            return Err(Error::Incomplete);
        }
        let result = if let Some(bytes) = self.0.chunk().get(..n) {
            let result = decode_properties(bytes, limits);
            self.0.advance(n);
            result
        } else {
            decode_properties(&self.0.copy_to_bytes(n), limits)
        };
        result.map_err(|e| match e {
            Error::Incomplete => Error::Protocol("truncated property block"),
            e => e,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubgroupIdMode {
    Zero,
    FirstObject,
    Explicit(u64),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubgroupHeader {
    pub track_alias: u64,
    pub group_id: u64,
    pub subgroup_id: SubgroupIdMode,
    pub priority: Option<u8>,
    pub properties: bool,
    pub end_of_group: bool,
    pub first_object: bool,
}

impl SubgroupHeader {
    pub fn encode(&self) -> Vec<u8> {
        let mode = match self.subgroup_id {
            SubgroupIdMode::Zero => subgroup_type::ID_ZERO,
            SubgroupIdMode::FirstObject => subgroup_type::ID_FIRST_OBJECT,
            SubgroupIdMode::Explicit(_) => subgroup_type::ID_EXPLICIT,
        };
        let kind = subgroup_type::HEADER
            | mode
            | if self.properties {
                subgroup_type::PROPERTIES
            } else {
                0
            }
            | if self.end_of_group {
                subgroup_type::END_OF_GROUP
            } else {
                0
            }
            | if self.priority.is_none() {
                subgroup_type::OMIT_PRIORITY
            } else {
                0
            }
            | if self.first_object {
                subgroup_type::FIRST_OBJECT
            } else {
                0
            };
        let mut out = Vec::new();
        encode_varint(kind, &mut out);
        encode_varint(self.track_alias, &mut out);
        encode_varint(self.group_id, &mut out);
        if let SubgroupIdMode::Explicit(id) = self.subgroup_id {
            encode_varint(id, &mut out)
        }
        if let Some(p) = self.priority {
            out.push(p)
        }
        out
    }

    fn parse(c: &mut Fields<impl Buf>) -> Result<Self> {
        let kind = c.int()?;
        if kind & !subgroup_type::TYPE_MASK != 0
            || kind & subgroup_type::HEADER == 0
            || kind & subgroup_type::ID_MASK == subgroup_type::ID_MASK
        {
            return Err(Error::Protocol("invalid subgroup type"));
        }
        let track_alias = c.int()?;
        let group_id = c.int()?;
        let subgroup_id = match kind & subgroup_type::ID_MASK {
            subgroup_type::ID_ZERO => SubgroupIdMode::Zero,
            subgroup_type::ID_FIRST_OBJECT => SubgroupIdMode::FirstObject,
            subgroup_type::ID_EXPLICIT => SubgroupIdMode::Explicit(c.int()?),
            _ => unreachable!(),
        };
        let priority = if kind & subgroup_type::OMIT_PRIORITY != 0 {
            None
        } else {
            Some(c.byte()?)
        };
        Ok(Self {
            track_alias,
            group_id,
            subgroup_id,
            priority,
            properties: kind & subgroup_type::PROPERTIES != 0,
            end_of_group: kind & subgroup_type::END_OF_GROUP != 0,
            first_object: kind & subgroup_type::FIRST_OBJECT != 0,
        })
    }
}

#[derive(Default)]
struct SubgroupState {
    header: Option<SubgroupHeader>,
    previous: Option<u64>,
    subgroup: Option<u64>,
    terminal: bool,
}

impl SubgroupState {
    fn set_header(&mut self, header: SubgroupHeader) {
        self.subgroup = match header.subgroup_id {
            SubgroupIdMode::Zero => Some(0),
            SubgroupIdMode::Explicit(id) => Some(id),
            SubgroupIdMode::FirstObject => None,
        };
        self.header = Some(header);
    }

    fn parse_object(
        &self,
        header: &SubgroupHeader,
        c: &mut Fields<impl Buf>,
        limits: Limits,
        default_priority: u8,
    ) -> Result<(Object<()>, usize)> {
        let delta = c.int()?;
        let object_id = match self.previous {
            None => delta,
            Some(p) => p
                .checked_add(delta)
                .and_then(|n| n.checked_add(1))
                .ok_or(Error::DeltaOverflow("object id overflow"))?,
        };
        let properties = if header.properties {
            c.properties(limits)?
        } else {
            Vec::new()
        };
        let len = c.size(limits.max_payload)?;
        let status = if len == 0 {
            ObjectStatus::from_value(c.int()?)?
        } else {
            ObjectStatus::Normal
        };
        let object = Object {
            group_id: header.group_id,
            object_id,
            subgroup_id: Some(self.subgroup.unwrap_or(object_id)),
            priority: header.priority.unwrap_or(default_priority),
            status,
            properties,
            payload: (),
        };
        validate_object_len(&object, len, limits)?;
        Ok((object, len))
    }

    fn commit<P>(&mut self, object: &Object<P>) {
        self.previous = Some(object.object_id);
        self.subgroup = object.subgroup_id;
        self.terminal = object.status != ObjectStatus::Normal;
    }
}

/// A bounded transactional parser. A partially received object never advances
/// delta state. Errors poison the reader, so callers cannot resume malformed input.
pub struct SubgroupReader {
    limits: Limits,
    buffer: BytesMut,
    backing_capacity: usize,
    share_payload: bool,
    state: SubgroupState,
    default_priority: u8,
    closed: bool,
    failed: bool,
}

impl SubgroupReader {
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            buffer: BytesMut::new(),
            backing_capacity: 0,
            share_payload: false,
            state: SubgroupState::default(),
            default_priority: priority::DEFAULT_PUBLISHER,
            closed: false,
            failed: false,
        }
    }

    /// Share the receive allocation with large payloads that are kept as `Bytes`.
    /// Use `new` if the consumer needs to convert each payload into an owned vector.
    pub fn new_shared(limits: Limits) -> Self {
        Self {
            share_payload: true,
            ..Self::new(limits)
        }
    }

    pub fn header(&self) -> Option<&SubgroupHeader> {
        self.state.header.as_ref()
    }

    /// Resolve a DEFAULT_PRIORITY header using the establishing control message.
    /// Set before decoding objects (the header may already have been parsed).
    pub fn set_default_priority(&mut self, priority: u8) {
        self.default_priority = priority;
    }

    pub fn push(&mut self, input: &[u8]) -> Result<Vec<Object>> {
        if self.closed || self.failed {
            return Err(Error::Protocol("reader closed"));
        }
        let result = self.push_inner(input);
        if result.is_err() {
            self.failed = true
        }
        result
    }

    fn push_inner(&mut self, input: &[u8]) -> Result<Vec<Object>> {
        let Some(needed) = self
            .buffer
            .len()
            .checked_add(input.len())
            .filter(|n| *n <= self.limits.max_buffer)
        else {
            return Err(Error::Limit("stream buffer"));
        };
        // Track the full allocation: advancing or splitting reduces the capacity
        // reported by BytesMut without shrinking the backing allocation.
        if !self.buffer.try_reclaim(input.len()) {
            let capacity = needed.max(
                self.buffer
                    .capacity()
                    .saturating_mul(2)
                    .min(self.limits.max_buffer),
            );
            let mut buffer = BytesMut::with_capacity(capacity);
            buffer.extend_from_slice(&self.buffer);
            self.backing_capacity = buffer.capacity();
            self.buffer = buffer;
        }
        self.buffer.extend_from_slice(input);
        let mut out = Vec::new();
        loop {
            let mut c = Fields(&self.buffer[..]);
            let Some(header) = self.state.header.as_ref() else {
                match SubgroupHeader::parse(&mut c) {
                    Ok(header) => {
                        self.state.set_header(header);
                        let consumed = self.buffer.len() - c.0.len();
                        self.buffer.advance(consumed);
                        continue;
                    }
                    Err(Error::Incomplete) => break,
                    Err(e) => return Err(e),
                }
            };
            if c.0.is_empty() {
                break;
            }
            if self.state.terminal {
                return Err(Error::Protocol("object after terminal status"));
            }
            if out.len() >= self.limits.max_items {
                return Err(Error::Limit("objects per push"));
            }
            match self
                .state
                .parse_object(header, &mut c, self.limits, self.default_priority)
            {
                Ok((object, len)) if len <= c.0.len() => {
                    let start = self.buffer.len() - c.0.len();
                    let payload = start..start + len;
                    let bytes = if payload.is_empty() {
                        self.buffer.advance(payload.end);
                        Bytes::new()
                    } else if self.share_payload
                        && self.backing_capacity <= payload.len().saturating_mul(2)
                    {
                        self.buffer.split_to(payload.end).freeze().slice(payload)
                    } else {
                        // A small cached slice would otherwise retain the entire allocation.
                        let end = payload.end;
                        let bytes = Bytes::copy_from_slice(&self.buffer[payload]);
                        self.buffer.advance(end);
                        bytes
                    };
                    self.state.commit(&object);
                    out.push(object.map_payload(|()| bytes));
                }
                Ok(_) | Err(Error::Incomplete) => break,
                Err(e) => return Err(e),
            }
        }
        Ok(out)
    }

    pub fn finish(&mut self) -> Result<()> {
        if self.failed || self.closed {
            return Err(Error::Protocol("reader closed"));
        }
        self.closed = true;
        if self.state.header.is_none() || !self.buffer.is_empty() {
            return Err(Error::Protocol("FIN in serialized subgroup"));
        }
        if self.state.previous.is_none() {
            return Err(Error::Protocol("empty subgroup FIN"));
        }
        Ok(())
    }
}

/// Parses ordered transport chunks into independently owned payload blocks.
pub struct ChunkedSubgroupReader {
    limits: Limits,
    state: SubgroupState,
    prefix: Vec<u8>,
    pending: Option<PendingObject>,
    closed: bool,
}

struct PendingObject {
    object: Object<()>,
    prefix_len: usize,
    remaining: usize,
    payload: StreamPayload,
    block: BytesMut,
}

const PAYLOAD_BLOCK_BYTES: usize = 16 * 1024;

impl PendingObject {
    fn push(&mut self, mut chunk: &[u8]) {
        // Bytes does not expose the size of a shared transport allocation.
        // Pack into our own blocks to bound retained memory without reallocating
        // earlier payload or reserving the full declared length up front.
        while !chunk.is_empty() {
            if self.block.is_empty() {
                self.block = BytesMut::with_capacity(self.remaining.min(PAYLOAD_BLOCK_BYTES));
            }
            let room = self.block.capacity() - self.block.len();
            let n = chunk.len().min(room);
            let (part, rest) = chunk.split_at(n);
            self.block.extend_from_slice(part);
            self.remaining -= n;
            chunk = rest;
            if n == room || self.remaining == 0 {
                self.payload
                    .push_owned_block(std::mem::take(&mut self.block));
            }
        }
    }

    fn received(&self) -> usize {
        self.prefix_len + self.payload.len() + self.block.len()
    }

    fn complete(self) -> Object<StreamPayload> {
        self.object.map_payload(|()| self.payload)
    }
}

impl ChunkedSubgroupReader {
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            state: SubgroupState::default(),
            prefix: Vec::new(),
            pending: None,
            closed: false,
        }
    }

    pub fn header(&self) -> Option<&SubgroupHeader> {
        self.state.header.as_ref()
    }

    pub fn push(&mut self, input: Bytes) -> Result<Vec<Object<StreamPayload>>> {
        if self.closed {
            return Err(Error::Protocol("reader closed"));
        }
        let result = self.push_inner(input);
        if result.is_err() {
            self.closed = true;
        }
        result
    }

    fn push_inner(&mut self, mut input: Bytes) -> Result<Vec<Object<StreamPayload>>> {
        let buffered = self
            .pending
            .as_ref()
            .map_or(self.prefix.len(), PendingObject::received);
        if buffered.saturating_add(input.len()) > self.limits.max_buffer {
            return Err(Error::Limit("stream buffer"));
        }
        let mut out = Vec::new();
        while !input.is_empty() {
            if self.state.header.is_some() && out.len() >= self.limits.max_items {
                return Err(Error::Limit("objects per push"));
            }
            if let Some(pending) = self.pending.as_mut() {
                let n = pending.remaining.min(input.len());
                pending.push(&input[..n]);
                input.advance(n);
                if let Some(pending) = self.pending.take_if(|pending| pending.remaining == 0) {
                    let object = pending.complete();
                    self.state.commit(&object);
                    out.push(object);
                }
                continue;
            }

            let mut fields = Fields(self.prefix.as_slice().chain(input.as_ref()));
            if let Some(header) = self.state.header.as_ref() {
                if self.state.terminal {
                    return Err(Error::Protocol("object after terminal status"));
                }
                match self.state.parse_object(
                    header,
                    &mut fields,
                    self.limits,
                    priority::DEFAULT_PUBLISHER,
                ) {
                    Ok((object, n)) => {
                        let prefix_len = self.prefix.len() + input.len() - fields.0.remaining();
                        input.advance(prefix_len - self.prefix.len());
                        self.prefix.clear();
                        if n == 0 {
                            self.state.commit(&object);
                            out.push(object.map_payload(|()| StreamPayload::default()));
                        } else {
                            self.pending = Some(PendingObject {
                                object,
                                prefix_len,
                                remaining: n,
                                payload: StreamPayload::default(),
                                block: BytesMut::new(),
                            });
                        }
                    }
                    Err(Error::Incomplete) => {
                        self.prefix.extend_from_slice(&input);
                        break;
                    }
                    Err(e) => return Err(e),
                }
            } else {
                match SubgroupHeader::parse(&mut fields) {
                    Ok(header) => {
                        input.advance(input.len() - fields.0.remaining());
                        self.prefix.clear();
                        self.state.set_header(header);
                    }
                    Err(Error::Incomplete) => {
                        self.prefix.extend_from_slice(&input);
                        break;
                    }
                    Err(e) => return Err(e),
                }
            }
        }
        Ok(out)
    }

    pub fn finish(&mut self) -> Result<()> {
        if std::mem::replace(&mut self.closed, true) {
            return Err(Error::Protocol("reader closed"));
        }
        if self.state.header.is_none() || !self.prefix.is_empty() || self.pending.is_some() {
            return Err(Error::Protocol("FIN in serialized subgroup"));
        }
        if self.state.previous.is_none() {
            return Err(Error::Protocol("empty subgroup FIN"));
        }
        Ok(())
    }
}

pub struct SubgroupWriter {
    header: SubgroupHeader,
    bytes: Vec<u8>,
    limits: Limits,
    previous: Option<u64>,
    subgroup: Option<u64>,
    terminal: bool,
}

impl SubgroupWriter {
    pub fn new(header: SubgroupHeader, limits: Limits) -> Result<Self> {
        let bytes = header.encode();
        let subgroup = match header.subgroup_id {
            SubgroupIdMode::Zero => Some(0),
            SubgroupIdMode::Explicit(id) => Some(id),
            SubgroupIdMode::FirstObject => None,
        };
        Ok(Self {
            header,
            bytes,
            limits,
            previous: None,
            subgroup,
            terminal: false,
        })
    }

    pub fn header_bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub fn write_object(&mut self, object: &Object, out: &mut Vec<u8>) -> Result<()> {
        self.write_object_header(object, object.payload.len(), out)?;
        out.extend_from_slice(&object.payload);
        Ok(())
    }

    /// Encode an object as its wire fields followed by its shared payload.
    /// The subgroup header is separate and must already have been sent.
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
        if self.terminal {
            return Err(Error::Protocol("object after terminal status"));
        }
        if object.group_id != self.header.group_id
            || object.subgroup_id != Some(self.subgroup.unwrap_or(object.object_id))
        {
            return Err(Error::Protocol("object does not match subgroup"));
        }
        if self.header.priority.is_some_and(|p| p != object.priority) {
            return Err(Error::Protocol("object priority differs from header"));
        }
        if !self.header.properties && !object.properties.is_empty() {
            return Err(Error::Protocol("properties not enabled"));
        }
        let delta = match self.previous {
            None => object.object_id,
            Some(p) => object
                .object_id
                .checked_sub(p)
                .and_then(|n| n.checked_sub(1))
                .ok_or(Error::Protocol("object ids not increasing"))?,
        };
        let start = out.len();
        encode_varint(delta, out);
        if self.header.properties {
            if let Err(error) = write_properties(&object.properties, self.limits, out) {
                out.truncate(start);
                return Err(error);
            }
        }
        encode_varint(len as u64, out);
        if len == 0 {
            encode_varint(object.status.value(), out);
        }
        self.previous = Some(object.object_id);
        self.subgroup = object.subgroup_id;
        self.terminal = object.status != ObjectStatus::Normal;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::{
        test_header, test_hex, test_object, FetchReader, FetchRecord, FetchWriter, GroupOrder,
    };
    use super::*;

    fn copy_stream_payload(payload: Bytes) -> StreamPayload {
        StreamPayload::copy_from_slice(&payload)
    }

    #[test]
    fn subgroup_shared_vector_every_split() {
        // Derived §11.4.2 Figures 24-25. Shared independently with Web codec.
        let mut writer = SubgroupWriter::new(test_header(), Limits::default()).unwrap();
        let mut bytes = writer.header_bytes().to_vec();
        let first = test_object(4);
        writer.write_object(&first, &mut bytes).unwrap();
        let mut second = test_object(5);
        second.payload.clear();
        writer.write_object(&second, &mut bytes).unwrap();
        assert_eq!(bytes, test_hex("1501020380040001aa00000000"));
        for split in 0..=bytes.len() {
            let mut reader = SubgroupReader::new(Limits::default());
            let mut records = reader.push(&bytes[..split]).unwrap();
            records.extend(reader.push(&bytes[split..]).unwrap());
            reader.finish().unwrap();
            assert_eq!(records, vec![first.clone(), second.clone()]);
            assert_eq!(reader.header(), Some(&test_header()))
        }
        for split in 0..=bytes.len() {
            let mut reader = ChunkedSubgroupReader::new(Limits::default());
            let input = Bytes::copy_from_slice(&bytes);
            let mut records = reader.push(input.slice(..split)).unwrap();
            records.extend(reader.push(input.slice(split..)).unwrap());
            assert_eq!(
                records,
                [
                    first.clone().map_payload(copy_stream_payload),
                    second.clone().map_payload(copy_stream_payload)
                ]
            );
            assert_eq!(reader.header(), Some(&test_header()));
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
        let mut first = test_object(66_000);
        first.properties = vec![Property {
            kind: 3,
            value: PropertyValue::Bytes(vec![0xf1; 259]),
        }];
        first.payload = (0..40_000)
            .map(|i| (i % 251) as u8)
            .collect::<Vec<_>>()
            .into();
        let mut writer = SubgroupWriter::new(test_header(), Limits::default()).unwrap();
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

        let live = SubgroupWriter::new(test_header(), Limits::default())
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
        assert_eq!(live.concat(), encoded[test_header().encode().len()..]);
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
        let mut first = test_object(4);
        first.payload = vec![0xab; 96].into();
        let mut writer = SubgroupWriter::new(test_header(), Limits::default()).unwrap();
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
        let mut writer = SubgroupWriter::new(test_header(), Limits::default()).unwrap();
        let mut first = test_object(4);
        first.payload = vec![0xa5; 120_000].into();
        let mut second = test_object(5);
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
        let mut writer = SubgroupWriter::new(test_header(), Limits::default()).unwrap();
        let mut encoded = writer.header_bytes().to_vec();
        writer.write_object(&test_object(4), &mut encoded).unwrap();
        let valid_prefix = encoded.clone();
        let mut invalid = test_object(5);
        invalid.properties.push(Property {
            kind: 1,
            value: PropertyValue::VarInt(3),
        });
        assert!(writer.write_object(&invalid, &mut encoded).is_err());
        assert_eq!(encoded, valid_prefix);
        let retry = test_object(5);
        writer.write_object(&retry, &mut encoded).unwrap();
        let mut reader = SubgroupReader::new(Limits::default());
        assert_eq!(reader.push(&encoded).unwrap(), vec![test_object(4), retry]);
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
                            let mut o = test_object(u64::MAX);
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
        let mut w = SubgroupWriter::new(test_header(), Limits::default()).unwrap();
        let mut bytes = w.header_bytes().to_vec();
        let mut a = test_object(4);
        a.properties = vec![Property {
            kind: 2,
            value: PropertyValue::VarInt(9),
        }];
        w.write_object(&a, &mut bytes).unwrap();
        let first_boundary = bytes.len();
        let mut b = test_object(17);
        b.payload.clear();
        b.status = ObjectStatus::EndOfGroup;
        w.write_object(&b, &mut bytes).unwrap();
        assert!(w.write_object(&test_object(18), &mut bytes).is_err());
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
        let mut b = test_header().encode();
        b.extend([0, 0, 0, 1]);
        assert!(SubgroupReader::new(Limits::default()).push(&b).is_err());
        let mut b = test_header().encode();
        b.extend([0, 2, 2, 9, 0, 3]);
        assert!(SubgroupReader::new(Limits::default()).push(&b).is_err());
        let mut b = test_header().encode();
        encode_varint(u64::MAX, &mut b);
        b.extend([0, 1, 1, 0, 0, 1, 1]);
        assert!(SubgroupReader::new(Limits::default()).push(&b).is_err());
        let limits = Limits {
            max_payload: 1,
            ..Limits::default()
        };
        let mut b = test_header().encode();
        b.extend([0, 0, 2]);
        assert!(SubgroupReader::new(limits).push(&b).is_err());
        let limits = Limits {
            max_buffer: 2,
            ..Limits::default()
        };
        assert!(SubgroupReader::new(limits).push(&[0; 3]).is_err());
    }
}
