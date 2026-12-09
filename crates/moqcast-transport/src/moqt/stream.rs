use super::wire::*;
use super::{StreamPayload, FETCH_STREAM_TYPE};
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

// SUBGROUP_HEADER type bits (§11.3.1).
const SUBGROUP_HEADER: u64 = 0x10;
const SUBGROUP_PROPERTIES: u64 = 0x01;
const SUBGROUP_ID_ZERO: u64 = 0x00;
const SUBGROUP_ID_FIRST_OBJECT: u64 = 0x02;
const SUBGROUP_ID_EXPLICIT: u64 = 0x04;
const SUBGROUP_ID_MASK: u64 = SUBGROUP_ID_FIRST_OBJECT | SUBGROUP_ID_EXPLICIT;
const SUBGROUP_END_OF_GROUP: u64 = 0x08;
const SUBGROUP_OMIT_PRIORITY: u64 = 0x20;
const SUBGROUP_FIRST_OBJECT: u64 = 0x40;
const SUBGROUP_TYPE_MASK: u64 = SUBGROUP_HEADER
    | SUBGROUP_PROPERTIES
    | SUBGROUP_ID_MASK
    | SUBGROUP_END_OF_GROUP
    | SUBGROUP_OMIT_PRIORITY
    | SUBGROUP_FIRST_OBJECT;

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
            SubgroupIdMode::Zero => SUBGROUP_ID_ZERO,
            SubgroupIdMode::FirstObject => SUBGROUP_ID_FIRST_OBJECT,
            SubgroupIdMode::Explicit(_) => SUBGROUP_ID_EXPLICIT,
        };
        let kind = SUBGROUP_HEADER
            | mode
            | if self.properties {
                SUBGROUP_PROPERTIES
            } else {
                0
            }
            | if self.end_of_group {
                SUBGROUP_END_OF_GROUP
            } else {
                0
            }
            | if self.priority.is_none() {
                SUBGROUP_OMIT_PRIORITY
            } else {
                0
            }
            | if self.first_object {
                SUBGROUP_FIRST_OBJECT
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
        if kind & !SUBGROUP_TYPE_MASK != 0
            || kind & SUBGROUP_HEADER == 0
            || kind & SUBGROUP_ID_MASK == SUBGROUP_ID_MASK
        {
            return Err(Error::Protocol("invalid subgroup type"));
        }
        let track_alias = c.int()?;
        let group_id = c.int()?;
        let subgroup_id = match kind & SUBGROUP_ID_MASK {
            SUBGROUP_ID_ZERO => SubgroupIdMode::Zero,
            SUBGROUP_ID_FIRST_OBJECT => SubgroupIdMode::FirstObject,
            SUBGROUP_ID_EXPLICIT => SubgroupIdMode::Explicit(c.int()?),
            _ => unreachable!(),
        };
        let priority = if kind & SUBGROUP_OMIT_PRIORITY != 0 {
            None
        } else {
            Some(c.byte()?)
        };
        Ok(Self {
            track_alias,
            group_id,
            subgroup_id,
            priority,
            properties: kind & SUBGROUP_PROPERTIES != 0,
            end_of_group: kind & SUBGROUP_END_OF_GROUP != 0,
            first_object: kind & SUBGROUP_FIRST_OBJECT != 0,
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
            default_priority: 128,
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
                match self
                    .state
                    .parse_object(header, &mut fields, self.limits, 128)
                {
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
// FETCH object flags and end indicators (§11.4.1.1 and §11.4.2).
const FETCH_SUBGROUP_ZERO: u64 = 0x00;
const FETCH_SUBGROUP_PREVIOUS: u64 = 0x01;
const FETCH_SUBGROUP_INCREMENT: u64 = 0x02;
const FETCH_SUBGROUP_EXPLICIT: u64 = 0x03;
const FETCH_SUBGROUP_MASK: u64 = FETCH_SUBGROUP_EXPLICIT;
const FETCH_OBJECT_DELTA: u64 = 0x04;
const FETCH_GROUP_DELTA: u64 = 0x08;
const FETCH_LOCATION: u64 = FETCH_GROUP_DELTA | FETCH_OBJECT_DELTA;
const FETCH_PRIORITY: u64 = 0x10;
const FETCH_PROPERTIES: u64 = 0x20;
const FETCH_NO_SUBGROUP: u64 = 0x40;
const FETCH_END_OF_GROUP: u64 = 0x80;
const FETCH_END_OF_TRACK: u64 = 0x81;
const FETCH_RANGE_NON_EXISTENT: u64 = 0x8c;
const FETCH_RANGE_UNKNOWN: u64 = 0x10c;
const FETCH_RANGE_TIMED_OUT: u64 = 0x20c;
const FETCH_RANGE_GONE: u64 = 0x40c;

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
    if matches!(flags, FETCH_END_OF_GROUP | FETCH_END_OF_TRACK) {
        let mut next = state.clone();
        let prior = next
            .location
            .as_mut()
            .ok_or(Error::Protocol("end without prior object"))?;
        prior.object_id = u64::MAX;
        return Ok((
            if flags == FETCH_END_OF_GROUP {
                FetchRecord::EndOfGroup
            } else {
                FetchRecord::EndOfTrack
            },
            next,
        ));
    }
    if matches!(
        flags,
        FETCH_RANGE_NON_EXISTENT | FETCH_RANGE_UNKNOWN | FETCH_RANGE_TIMED_OUT | FETCH_RANGE_GONE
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
                    FETCH_RANGE_NON_EXISTENT => RangeKind::NonExistent,
                    FETCH_RANGE_UNKNOWN => RangeKind::Unknown,
                    FETCH_RANGE_TIMED_OUT => RangeKind::TimedOut,
                    _ => RangeKind::Gone,
                },
                location,
            },
            next,
        ));
    }
    if flags >= FETCH_END_OF_GROUP {
        return Err(Error::Protocol("invalid fetch flags"));
    }
    let prior = state.location;
    if prior.is_none() && flags & FETCH_LOCATION != FETCH_LOCATION {
        return Err(Error::Protocol("first fetch object needs group/object"));
    }
    let group_id = if flags & FETCH_GROUP_DELTA != 0 {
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
    let subgroup_id = if flags & FETCH_NO_SUBGROUP != 0 {
        None
    } else {
        Some(match flags & FETCH_SUBGROUP_MASK {
            FETCH_SUBGROUP_ZERO => 0,
            FETCH_SUBGROUP_PREVIOUS => state
                .subgroup
                .ok_or(Error::Protocol("missing prior subgroup"))?,
            FETCH_SUBGROUP_INCREMENT => state
                .subgroup
                .ok_or(Error::Protocol("missing prior subgroup"))?
                .checked_add(1)
                .ok_or(Error::DeltaOverflow("subgroup overflow"))?,
            FETCH_SUBGROUP_EXPLICIT => c.int()?,
            _ => unreachable!(),
        })
    };
    let object_id = if flags & FETCH_OBJECT_DELTA != 0 {
        let delta = c.int()?;
        if flags & FETCH_GROUP_DELTA != 0 {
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
    let priority = if flags & FETCH_PRIORITY != 0 {
        c.byte()?
    } else {
        state
            .priority
            .ok_or(Error::Protocol("missing prior priority"))?
    };
    let properties = if flags & FETCH_PROPERTIES != 0 {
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
                    FETCH_END_OF_GROUP
                } else {
                    FETCH_END_OF_TRACK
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
                    RangeKind::NonExistent => FETCH_RANGE_NON_EXISTENT,
                    RangeKind::Unknown => FETCH_RANGE_UNKNOWN,
                    RangeKind::TimedOut => FETCH_RANGE_TIMED_OUT,
                    RangeKind::Gone => FETCH_RANGE_GONE,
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
            None => (FETCH_NO_SUBGROUP, None),
            Some(0) => (FETCH_SUBGROUP_ZERO, None),
            Some(id) if self.state.subgroup == Some(id) => (FETCH_SUBGROUP_PREVIOUS, None),
            Some(id) if self.state.subgroup.and_then(|p| p.checked_add(1)) == Some(id) => {
                (FETCH_SUBGROUP_INCREMENT, None)
            }
            Some(id) => (FETCH_SUBGROUP_EXPLICIT, Some(id)),
        };
        let priority = self.state.priority != Some(object.priority);
        let flags = mode
            | (u64::from(group_delta.is_some()) * FETCH_GROUP_DELTA)
            | (u64::from(object_delta.is_some()) * FETCH_OBJECT_DELTA)
            | (u64::from(priority) * FETCH_PRIORITY)
            | (u64::from(!object.properties.is_empty()) * FETCH_PROPERTIES);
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
        if flags & FETCH_PROPERTIES != 0 {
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
