//! Generic control syntax for core GOAWAY and PUBLISH_SKIPPED lifecycle.
use super::{protocol as p, wire::Cursor, *};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishSkipped {
    pub suffix: Namespace,
    pub track: TrackName,
}

impl PublishSkipped {
    pub fn encode(&self) -> Result<Vec<u8>> {
        p::validate_name(&self.suffix, &self.track)?;
        let mut out = Vec::new();
        p::namespace(&self.suffix, &mut out)?;
        p::bytes(&self.track, &mut out);
        p::encode_control(p::PUBLISH_SKIPPED, &out)
    }

    pub fn decode(input: &[u8]) -> Result<Self> {
        let (kind, body) = p::decode_control(input)?;
        if kind != p::PUBLISH_SKIPPED {
            return Err(Error::Protocol("invalid PUBLISH_SKIPPED type"));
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
}

impl GoAway {
    pub fn encode(&self) -> Result<Vec<u8>> {
        if self.uri.len() > wire_limits::MAX_GOAWAY_URI_BYTES {
            return Err(Error::Protocol("GOAWAY URI exceeds 8192"));
        }
        let mut out = Vec::new();
        p::bytes(&self.uri, &mut out);
        encode_varint(self.timeout, &mut out);
        p::encode_control(p::GOAWAY, &out)
    }

    pub fn decode(input: &[u8]) -> Result<Self> {
        let (kind, body) = p::decode_control(input)?;
        if kind != p::GOAWAY {
            return Err(Error::Protocol("invalid GOAWAY type"));
        }
        let mut c = Cursor::new(body);
        let n = c.size(wire_limits::MAX_GOAWAY_URI_BYTES)?;
        let uri = c.take(n)?.to_vec();
        let timeout = c.int()?;
        p::done(&c)?;
        Ok(Self { uri, timeout })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn core_lifecycle_opaque_names() {
        let blocked = PublishSkipped {
            suffix: vec![vec![255]],
            track: vec![0, 255],
        };
        assert_eq!(
            PublishSkipped::decode(&blocked.encode().unwrap()).unwrap(),
            blocked
        );
        let message = GoAway {
            uri: b"https://example.test/".to_vec(),
            timeout: u64::MAX,
        };
        let bytes = message.encode().unwrap();
        assert_eq!(GoAway::decode(&bytes).unwrap(), message);
        assert!(GoAway {
            uri: vec![0; 8193],
            timeout: 0,
        }
        .encode()
        .is_err());
        assert!(PublishSkipped {
            suffix: vec![vec![1; 4096]],
            track: vec![0]
        }
        .encode()
        .is_err());
        assert!(PublishSkipped {
            suffix: vec![vec![]],
            track: vec![]
        }
        .encode()
        .is_err());
        assert!(PublishSkipped::decode(&p::encode_control(0xf, &[1, 0, 0]).unwrap()).is_err());
    }
}
