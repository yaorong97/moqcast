use super::wire::*;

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
            SubgroupIdMode::Zero => 0,
            SubgroupIdMode::FirstObject => 2,
            SubgroupIdMode::Explicit(_) => 4,
        };
        let kind = 0x10
            | mode
            | (self.properties as u64)
            | ((self.end_of_group as u64) << 3)
            | ((self.priority.is_none() as u64) << 5)
            | ((self.first_object as u64) << 6);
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
    fn parse(c: &mut Cursor<'_>) -> Result<Self> {
        let kind = c.int()?;
        if kind & !0x7f != 0 || kind & 0x10 == 0 || kind & 6 == 6 {
            return Err(Error::Protocol("invalid subgroup type"));
        }
        let track_alias = c.int()?;
        let group_id = c.int()?;
        let subgroup_id = match kind & 6 {
            0 => SubgroupIdMode::Zero,
            2 => SubgroupIdMode::FirstObject,
            4 => SubgroupIdMode::Explicit(c.int()?),
            _ => unreachable!(),
        };
        let priority = if kind & 0x20 != 0 {
            None
        } else {
            Some(c.byte()?)
        };
        Ok(Self {
            track_alias,
            group_id,
            subgroup_id,
            priority,
            properties: kind & 1 != 0,
            end_of_group: kind & 8 != 0,
            first_object: kind & 0x40 != 0,
        })
    }
}
/// A bounded transactional parser. A partially received object never advances
/// delta state. Errors poison the reader, so callers cannot resume malformed input.
pub struct SubgroupReader {
    limits: Limits,
    buffer: Vec<u8>,
    header: Option<SubgroupHeader>,
    previous: Option<u64>,
    subgroup: Option<u64>,
    default_priority: u8,
    terminal: bool,
    closed: bool,
    failed: bool,
}
impl SubgroupReader {
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            buffer: Vec::new(),
            header: None,
            previous: None,
            subgroup: None,
            default_priority: 128,
            terminal: false,
            closed: false,
            failed: false,
        }
    }
    pub fn header(&self) -> Option<&SubgroupHeader> {
        self.header.as_ref()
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
        let mut out = Vec::new();
        let mut used = 0;
        loop {
            let mut c = Cursor::new(&self.buffer[used..]);
            let Some(header) = self.header.as_ref() else {
                match SubgroupHeader::parse(&mut c) {
                    Ok(header) => {
                        self.subgroup = match header.subgroup_id {
                            SubgroupIdMode::Zero => Some(0),
                            SubgroupIdMode::Explicit(id) => Some(id),
                            SubgroupIdMode::FirstObject => None,
                        };
                        self.header = Some(header);
                        used += c.pos;
                        continue;
                    }
                    Err(Error::Incomplete) => break,
                    Err(e) => return Err(e),
                }
            };
            if c.rest().is_empty() {
                break;
            }
            if self.terminal {
                return Err(Error::Protocol("object after terminal status"));
            }
            if out.len() >= self.limits.max_items {
                return Err(Error::Limit("objects per push"));
            }
            let parsed = (|| {
                let delta = c.int()?;
                let object_id = match self.previous {
                    None => delta,
                    Some(p) => p
                        .checked_add(delta)
                        .and_then(|n| n.checked_add(1))
                        .ok_or(Error::Protocol("object id overflow"))?,
                };
                let properties = if header.properties {
                    c.properties(self.limits)?
                } else {
                    Vec::new()
                };
                let n = c.size(self.limits.max_payload)?;
                let status = if n == 0 {
                    ObjectStatus::from_value(c.int()?)?
                } else {
                    ObjectStatus::Normal
                };
                let payload = c.take(n)?.to_vec();
                let object = Object {
                    group_id: header.group_id,
                    object_id,
                    subgroup_id: Some(self.subgroup.unwrap_or(object_id)),
                    priority: header.priority.unwrap_or(self.default_priority),
                    status,
                    properties,
                    payload,
                };
                validate_object(&object, self.limits)?;
                Ok(object)
            })();
            match parsed {
                Ok(object) => {
                    used += c.pos;
                    self.previous = Some(object.object_id);
                    self.subgroup = object.subgroup_id;
                    self.terminal = object.status != ObjectStatus::Normal;
                    out.push(object)
                }
                Err(Error::Incomplete) => break,
                Err(e) => return Err(e),
            }
        }
        self.buffer.drain(..used);
        Ok(out)
    }
    pub fn finish(&mut self) -> Result<()> {
        if self.failed || self.closed {
            return Err(Error::Protocol("reader closed"));
        }
        self.closed = true;
        if self.header.is_none() || !self.buffer.is_empty() {
            return Err(Error::Protocol("FIN in serialized subgroup"));
        }
        if self.previous.is_none() {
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
        validate_object(object, self.limits)?;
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
        let mut bytes = Vec::new();
        encode_varint(delta, &mut bytes);
        if self.header.properties {
            write_properties(&object.properties, self.limits, &mut bytes)?
        }
        encode_varint(object.payload.len() as u64, &mut bytes);
        if object.payload.is_empty() {
            encode_varint(object.status.value(), &mut bytes)
        }
        bytes.extend_from_slice(&object.payload);
        out.extend(bytes);
        self.previous = Some(object.object_id);
        self.subgroup = object.subgroup_id;
        self.terminal = object.status != ObjectStatus::Normal;
        Ok(())
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GroupOrder {
    Ascending,
    Descending,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangeKind {
    NonExistent,
    Unknown,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FetchRecord {
    Object(Object),
    EndOfRange { kind: RangeKind, location: Location },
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
    if flags == 0x8c || flags == 0x10c {
        let location = Location {
            group_id: c.int()?,
            object_id: c.int()?,
        };
        let mut next = state.clone();
        next.location = Some(location);
        return Ok((
            FetchRecord::EndOfRange {
                kind: if flags == 0x8c {
                    RangeKind::NonExistent
                } else {
                    RangeKind::Unknown
                },
                location,
            },
            next,
        ));
    }
    if flags >= 128 {
        return Err(Error::Protocol("invalid fetch flags"));
    }
    let prior = state.location;
    if prior.is_none() && flags & 0x0c != 0x0c {
        return Err(Error::Protocol("first fetch object needs group/object"));
    }
    let group_id = if flags & 8 != 0 {
        let delta = c.int()?;
        match prior {
            None => delta,
            Some(p) => {
                let amount = delta
                    .checked_add(1)
                    .ok_or(Error::Protocol("group delta overflow"))?;
                match order {
                    GroupOrder::Ascending => p.group_id.checked_add(amount),
                    GroupOrder::Descending => p.group_id.checked_sub(amount),
                }
                .ok_or(Error::Protocol("group delta overflow"))?
            }
        }
    } else {
        prior
            .ok_or(Error::Protocol("missing prior group"))?
            .group_id
    };
    let subgroup_id = if flags & 0x40 != 0 {
        None
    } else {
        Some(match flags & 3 {
            0 => 0,
            1 => state
                .subgroup
                .ok_or(Error::Protocol("missing prior subgroup"))?,
            2 => state
                .subgroup
                .ok_or(Error::Protocol("missing prior subgroup"))?
                .checked_add(1)
                .ok_or(Error::Protocol("subgroup overflow"))?,
            3 => c.int()?,
            _ => unreachable!(),
        })
    };
    let object_id = if flags & 4 != 0 {
        let delta = c.int()?;
        if flags & 8 != 0 {
            delta
        } else {
            prior
                .ok_or(Error::Protocol("missing prior object"))?
                .object_id
                .checked_add(delta)
                .ok_or(Error::Protocol("object overflow"))?
        }
    } else {
        prior
            .ok_or(Error::Protocol("missing prior object"))?
            .object_id
            .checked_add(1)
            .ok_or(Error::Protocol("object overflow"))?
    };
    let priority = if flags & 0x10 != 0 {
        c.byte()?
    } else {
        state
            .priority
            .ok_or(Error::Protocol("missing prior priority"))?
    };
    let properties = if flags & 0x20 != 0 {
        c.properties(limits)?
    } else {
        Vec::new()
    };
    let n = c.size(limits.max_payload)?;
    let payload = c.take(n)?.to_vec();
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
                    if c.int()? != 5 {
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
        let mut bytes = vec![5];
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
        if let FetchRecord::EndOfRange { kind, location } = record {
            let mut bytes = Vec::new();
            encode_varint(
                match kind {
                    RangeKind::NonExistent => 0x8c,
                    RangeKind::Unknown => 0x10c,
                },
                &mut bytes,
            );
            encode_varint(location.group_id, &mut bytes);
            encode_varint(location.object_id, &mut bytes);
            out.extend(bytes);
            self.state.location = Some(*location);
            return Ok(());
        }
        let FetchRecord::Object(object) = record else {
            unreachable!()
        };
        validate_object(object, self.limits)?;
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
            None => (0x40, None),
            Some(0) => (0, None),
            Some(id) if self.state.subgroup == Some(id) => (1, None),
            Some(id) if self.state.subgroup.and_then(|p| p.checked_add(1)) == Some(id) => (2, None),
            Some(id) => (3, Some(id)),
        };
        let priority = self.state.priority != Some(object.priority);
        let flags = mode
            | if group_delta.is_some() { 8 } else { 0 }
            | if object_delta.is_some() { 4 } else { 0 }
            | if priority { 0x10 } else { 0 }
            | if !object.properties.is_empty() {
                0x20
            } else {
                0
            };
        let mut bytes = Vec::new();
        encode_varint(flags, &mut bytes);
        if let Some(delta) = group_delta {
            encode_varint(delta, &mut bytes)
        }
        if let Some(id) = subgroup {
            encode_varint(id, &mut bytes)
        }
        if let Some(delta) = object_delta {
            encode_varint(delta, &mut bytes)
        }
        if priority {
            bytes.push(object.priority)
        }
        if flags & 0x20 != 0 {
            write_properties(&object.properties, self.limits, &mut bytes)?
        }
        encode_varint(object.payload.len() as u64, &mut bytes);
        bytes.extend_from_slice(&object.payload);
        out.extend(bytes);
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
