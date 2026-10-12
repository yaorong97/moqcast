//! Generic control syntax for core GOAWAY and PUBLISH_BLOCKED lifecycle.
use super::{protocol as p, wire::Cursor, *};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishBlocked {
    pub suffix: Namespace,
    pub track: TrackName,
}
impl PublishBlocked {
    pub fn encode(&self) -> Result<Vec<u8>> {
        p::validate_name(&self.suffix, &self.track)?;
        let mut out = Vec::new();
        p::namespace(&self.suffix, &mut out)?;
        p::bytes(&self.track, &mut out);
        p::encode_control(0xf, &out)
    }
    pub fn decode(input: &[u8]) -> Result<Self> {
        let (kind, body) = p::decode_control(input)?;
        if kind != 0xf {
            return Err(Error::Protocol("invalid PUBLISH_BLOCKED type"));
        }
        let mut c = Cursor::new(body);
        let suffix = p::take_namespace(&mut c)?;
        let track = p::take_bytes(&mut c)?;
        p::validate_name(&suffix, &track)?;
        p::done(&c)?;
        Ok(Self { suffix, track })
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GoAway {
    pub uri: Vec<u8>,
    pub timeout: u64,
    pub request_id: Option<u64>,
}
impl GoAway {
    pub fn encode(&self) -> Result<Vec<u8>> {
        if self.uri.len() > 8192 {
            return Err(Error::Protocol("GOAWAY URI exceeds 8192"));
        }
        let mut out = Vec::new();
        p::bytes(&self.uri, &mut out);
        encode_varint(self.timeout, &mut out);
        if let Some(id) = self.request_id {
            encode_varint(id, &mut out)
        }
        p::encode_control(0x10, &out)
    }
    /// `control_stream` determines whether Request ID must be present (§10.4).
    pub fn decode(input: &[u8], control_stream: bool) -> Result<Self> {
        let (kind, body) = p::decode_control(input)?;
        if kind != 0x10 {
            return Err(Error::Protocol("invalid GOAWAY type"));
        }
        let mut c = Cursor::new(body);
        let n = c.size(8192)?;
        let uri = c.take(n)?.to_vec();
        let timeout = c.int()?;
        let request_id = if control_stream { Some(c.int()?) } else { None };
        p::done(&c)?;
        Ok(Self {
            uri,
            timeout,
            request_id,
        })
    }
}
