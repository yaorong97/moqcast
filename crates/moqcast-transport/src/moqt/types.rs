use crate::TransportError;
use moqcast_core::{Namespace, PayloadKind, TrackName};

pub const PUBLISH: u64 = 0x1d;
pub const SUBSCRIBE: u64 = 0x03;
pub const SUBSCRIBE_OK: u64 = 0x04;
pub const REQUEST_ERROR: u64 = 0x05;
pub const REQUEST_OK: u64 = 0x07;
pub const PUBLISH_DONE: u64 = 0x0b;
pub const SETUP: u64 = 0x2f00;
pub const FETCH: u64 = 0x16;
pub const FETCH_OK: u64 = 0x18;
pub const FETCH_HEADER: u64 = 0x05;
/// One object per stream, subgroup ID zero, explicit priority and marked as
/// the original publisher's first object in this subgroup.
pub(crate) const SUBGROUP_HEADER_BASE: u64 = 0x50;
pub const OBJECT_DATAGRAM: u64 = 0x00;
pub(crate) const SETUP_OPTION_IMPLEMENTATION: u64 = 0x07;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    pub request_id: u64,
    pub namespace: Namespace,
    pub track: TrackName,
    pub track_alias: Option<u64>,
    pub parameters: Vec<Parameter>,
    /// The remaining bytes after PUBLISH parameters are Track Properties.
    /// They are parsed as draft key-value pairs and retained so an endpoint
    /// can reject unsupported mandatory properties at the policy layer.
    pub track_properties: Vec<KeyValuePair>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyValuePair {
    pub kind: u64,
    pub value: KeyValueValue,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeyValueValue {
    VarInt(u64),
    Bytes(Vec<u8>),
}

/// Message parameters defined by draft-18.  A parameter is represented in its
/// wire form after its type delta has been resolved.  The codec rejects an
/// unknown type because MOQT requires that condition to be a protocol error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Parameter {
    pub kind: u64,
    pub value: ParameterValue,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParameterValue {
    VarInt(u64),
    Uint8(u8),
    Location(Location),
    Bytes(Vec<u8>),
    Namespace(Namespace),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Location {
    pub group_id: u64,
    pub object_id: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestError {
    pub code: u64,
    /// Zero means that the request must not be retried.  Otherwise the value
    /// is the minimum retry delay in milliseconds plus one.
    pub retry_interval: u64,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishDone {
    pub status_code: u64,
    pub stream_count: u64,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Fetch {
    Standalone {
        request_id: u64,
        namespace: Namespace,
        track: TrackName,
        start: Location,
        end: Location,
        parameters: Vec<Parameter>,
    },
    RelativeJoining {
        request_id: u64,
        joining_request_id: u64,
        joining_start_groups: u64,
        parameters: Vec<Parameter>,
    },
    AbsoluteJoining {
        request_id: u64,
        joining_request_id: u64,
        joining_start_group: u64,
        parameters: Vec<Parameter>,
    },
}

pub const REQUEST_ERROR_INTERNAL_ERROR: u64 = 0x00;
pub const REQUEST_ERROR_UNAUTHORIZED: u64 = 0x01;
pub const REQUEST_ERROR_TIMEOUT: u64 = 0x02;
pub const REQUEST_ERROR_NOT_SUPPORTED: u64 = 0x03;
pub const REQUEST_ERROR_DOES_NOT_EXIST: u64 = 0x10;
pub const REQUEST_ERROR_INVALID_RANGE: u64 = 0x11;
pub const REQUEST_ERROR_INVALID_JOINING_REQUEST_ID: u64 = 0x1b;
pub const PUBLISH_DONE_TRACK_ENDED: u64 = 0x02;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubgroupObject {
    pub track_alias: u64,
    pub group_id: u64,
    pub object_id: u64,
    pub priority: u8,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApplicationPayload {
    pub sequence: u64,
    pub capture_timestamp_us: u64,
    pub encode_timestamp_us: u64,
    pub send_timestamp_us: u64,
    pub relay_ingest_timestamp_us: u64,
    pub relay_fanout_timestamp_us: u64,
    pub duration_us: Option<u64>,
    pub payload_kind: PayloadKind,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Setup {
    pub implementation: String,
}

/// Tracks the request-ID space owned by one endpoint.  Clients own even IDs
/// starting at zero; servers own odd IDs starting at one.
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
    // This allocator can fail on overflow, so its API intentionally differs from Iterator.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<u64, TransportError> {
        let id = self.next;
        self.next = self
            .next
            .checked_add(2)
            .ok_or_else(|| TransportError::Protocol("request ID overflow".into()))?;
        Ok(id)
    }
    pub fn validate_peer(&self, request_id: u64) -> Result<(), TransportError> {
        if request_id & 1 == self.next & 1 {
            return Err(TransportError::Protocol(format!(
                "invalid peer request ID parity: {request_id}"
            )));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectDatagram {
    pub track_alias: u64,
    pub group_id: u64,
    pub object_id: u64,
    pub priority: u8,
    pub payload: Vec<u8>,
}

/// A relative joining FETCH. `joining_start_groups = 0` requests the group
/// containing the subscription's current joining location, which is the
/// draft-18 mechanism used by the live first-frame path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoiningFetch {
    pub request_id: u64,
    pub joining_request_id: u64,
    pub joining_start_groups: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchOk {
    pub end_of_track: bool,
    pub end_group_id: u64,
    pub end_object_id: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RequestResponse {
    Ok {
        parameters: Vec<Parameter>,
        track_properties: Vec<KeyValuePair>,
    },
    Error(RequestError),
}
