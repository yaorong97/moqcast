use super::protocol::*;
use super::wire::*;
use super::wire_limits;

/// Generic draft-23 §9 control frame. Typed request syntax is in `protocol`.
/// Cancellation is QUIC request-stream reset/FIN, not a control message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ControlMessage {
    pub kind: u64,
    pub payload: Vec<u8>,
}

pub fn is_control_type(kind: u64) -> bool {
    matches!(
        kind,
        SETUP
            | GOAWAY
            | SUBSCRIBE
            | SUBSCRIBE_OK
            | PUBLISH
            | PUBLISH_STATE_NOTIFY
            | PUBLISH_DONE
            | FETCH
            | TRACK_STATUS
            | PUBLISH_NAMESPACE
            | SUBSCRIBE_NAMESPACE
            | SUBSCRIBE_TRACKS
            | NAMESPACE
            | NAMESPACE_DONE
            | PUBLISH_SKIPPED
            | REQUEST_UPDATE
            | REQUEST_OK
            | REQUEST_ERROR
    )
}

impl ControlMessage {
    pub fn encode(&self) -> Result<Vec<u8>> {
        if !is_control_type(self.kind) {
            return Err(Error::Protocol("unknown control type"));
        }
        if self.payload.len() > wire_limits::DEFAULT_CONTROL_MESSAGE_SIZE_LIMIT {
            return Err(Error::Limit("control payload"));
        }
        let mut out = Vec::new();
        encode_varint(self.kind, &mut out);
        encode_varint(self.payload.len() as u64, &mut out);
        out.extend_from_slice(&self.payload);
        Ok(out)
    }

    pub fn decode(input: &[u8], limits: Limits) -> Result<Self> {
        let mut c = Cursor::new(input);
        let message = parse(&mut c, limits)?;
        if !c.rest().is_empty() {
            return Err(Error::Protocol("trailing control bytes"));
        }
        Ok(message)
    }
}

fn parse(c: &mut Cursor<'_>, limits: Limits) -> Result<ControlMessage> {
    let kind = c.int()?;
    if !is_control_type(kind) {
        return Err(Error::Protocol("unknown control type"));
    }
    let n = usize::try_from(c.int()?).map_err(|_| Error::Limit("control payload"))?;
    if n > wire_limits::DEFAULT_CONTROL_MESSAGE_SIZE_LIMIT {
        return Err(Error::Limit("control payload"));
    }
    if n > limits.max_buffer {
        return Err(Error::Limit("control payload"));
    }
    Ok(ControlMessage {
        kind,
        payload: c.take(n)?.to_vec(),
    })
}

pub struct ControlReader {
    limits: Limits,
    buffer: Vec<u8>,
    closed: bool,
    failed: bool,
}

impl ControlReader {
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            buffer: Vec::new(),
            closed: false,
            failed: false,
        }
    }

    pub fn push(&mut self, input: &[u8]) -> Result<Vec<ControlMessage>> {
        if self.closed || self.failed {
            return Err(Error::Protocol("reader closed"));
        }
        let result = self.push_inner(input);
        if result.is_err() {
            self.failed = true
        }
        result
    }

    fn push_inner(&mut self, input: &[u8]) -> Result<Vec<ControlMessage>> {
        if self
            .buffer
            .len()
            .checked_add(input.len())
            .filter(|n| *n <= self.limits.max_buffer)
            .is_none()
        {
            return Err(Error::Limit("control buffer"));
        }
        self.buffer.extend_from_slice(input);
        let mut used = 0;
        let mut out = Vec::new();
        while used < self.buffer.len() {
            if out.len() >= self.limits.max_items {
                return Err(Error::Limit("control count"));
            }
            let mut c = Cursor::new(&self.buffer[used..]);
            match parse(&mut c, self.limits) {
                Ok(message) => {
                    used += c.pos;
                    out.push(message)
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
        if !self.buffer.is_empty() {
            return Err(Error::Protocol("FIN in control message"));
        }
        Ok(())
    }
}

/// Validate request parity (§10.1); duplicate allocation is session policy.
pub fn validate_request_id(request_id: u64, sender_is_server: bool) -> Result<()> {
    if request_id & 1 != u64::from(sender_is_server) {
        return Err(Error::Protocol("invalid request id parity"));
    }
    Ok(())
}

/// Allocates one endpoint's request IDs, retaining the full unsigned 64-bit range.
#[derive(Debug, Clone)]
pub struct RequestIdAllocator {
    next: u64,
}

impl RequestIdAllocator {
    pub fn client() -> Self {
        Self { next: 0 }
    }

    pub fn server() -> Self {
        Self { next: 1 }
    }

    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<u64> {
        let id = self.next;
        self.next = self
            .next
            .checked_add(2)
            .ok_or(Error::Protocol("request ID overflow"))?;
        Ok(id)
    }

    pub fn validate_peer(&self, id: u64) -> Result<()> {
        validate_request_id(id, self.next & 1 == 0)
    }
}

#[cfg(test)]
mod tests {
    use super::super::test_hex;
    use super::*;

    #[test]
    fn control_full_u64_framing_every_split_and_limits() {
        let messages = vec![
            ControlMessage {
                kind: 0x2f00,
                payload: test_hex("0501ff"),
            },
            ControlMessage {
                kind: 3,
                payload: vec![0, 0, 0, 0],
            },
        ];
        let bytes = messages
            .iter()
            .flat_map(|m| m.encode().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(&bytes[..4], &[0xaf, 0, 3, 5]);
        for split in 0..=bytes.len() {
            let mut r = ControlReader::new(Limits::default());
            let mut out = r.push(&bytes[..split]).unwrap();
            out.extend(r.push(&bytes[split..]).unwrap());
            r.finish().unwrap();
            assert_eq!(out, messages)
        }
        assert!(ControlMessage {
            kind: 1,
            payload: vec![]
        }
        .encode()
        .is_err());
        assert!(ControlMessage {
            kind: 3,
            payload: vec![0; 65536]
        }
        .encode()
        .is_err());
        assert!(ControlMessage::decode(&[3, 0, 0, 0], Limits::default()).is_err());
        let mut r = ControlReader::new(Limits::default());
        r.push(&[3, 0x80]).unwrap();
        assert!(r.finish().is_err());
        assert!(validate_request_id(u64::MAX, true).is_ok());
        assert!(validate_request_id(0, false).is_ok());
        assert!(validate_request_id(1, false).is_err());
    }
}
