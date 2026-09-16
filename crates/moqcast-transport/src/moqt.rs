//! Wire codec for the MoqCast MOQT draft-18 subset.
//!
//! The module deliberately keeps application payloads opaque, but its control
//! and data plane encodings are draft-18 encodings.  In particular, request
//! streams use the standard response/error/end lifecycle rather than a
//! MoqCast-specific acknowledgement format.

use super::TransportError;
use moqcast_core::{Namespace, ObjectPriority, PayloadKind, TrackName};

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
const SUBGROUP_HEADER_BASE: u64 = 0x50;
pub const OBJECT_DATAGRAM: u64 = 0x00;
const SETUP_OPTION_IMPLEMENTATION: u64 = 0x07;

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

const APPLICATION_PAYLOAD_VERSION: u8 = 3;
const APPLICATION_NO_DURATION: u64 = u64::MAX;

pub fn encode_publish(request: &Request) -> Result<Vec<u8>, TransportError> {
    let mut body = encode_request_common(request)?;
    varint(
        request
            .track_alias
            .ok_or_else(|| TransportError::Protocol("PUBLISH requires a track alias".into()))?,
        &mut body,
    )?;
    encode_parameters(&request.parameters, &mut body)?;
    encode_key_value_pairs(&request.track_properties, &mut body)?;
    encode_control(PUBLISH, &body)
}

/// Encodes the first and only message of a MOQT control stream. The
/// implementation option is a length-prefixed key-value pair (type 0x07).
pub fn encode_setup(setup: &Setup) -> Result<Vec<u8>, TransportError> {
    let mut body = Vec::new();
    varint(SETUP_OPTION_IMPLEMENTATION, &mut body)?;
    bytes_prefixed(setup.implementation.as_bytes(), &mut body)?;
    encode_control(SETUP, &body)
}

pub fn decode_setup(input: &[u8]) -> Result<Setup, TransportError> {
    let (kind, body) = decode_control(input)?;
    if kind != SETUP {
        return Err(TransportError::Protocol(
            "expected SETUP on control stream".into(),
        ));
    }
    let mut cursor = VarintCursor::new(body);
    let mut previous_type = 0_u64;
    let mut implementation = None;
    while !cursor.remaining().is_empty() {
        let delta_type = cursor.varint()?;
        let option_type = previous_type
            .checked_add(delta_type)
            .ok_or_else(|| TransportError::Protocol("SETUP option type overflow".into()))?;
        previous_type = option_type;
        // Odd option types are byte values; even types are a single varint.
        // Unknown options are deliberately consumed and ignored as required
        // by draft-18 section 10.3.
        if option_type & 1 == 1 {
            let value = cursor.bytes_prefixed()?;
            if option_type == SETUP_OPTION_IMPLEMENTATION {
                if implementation.is_some() {
                    return Err(TransportError::Protocol(
                        "duplicate MOQT_IMPLEMENTATION option".into(),
                    ));
                }
                implementation = Some(String::from_utf8(value.to_vec()).map_err(|_| {
                    TransportError::Protocol("MOQT implementation is not UTF-8".into())
                })?);
            }
        } else {
            let _ = cursor.varint()?;
        }
    }
    Ok(Setup {
        implementation: implementation.unwrap_or_default(),
    })
}

pub fn encode_publish_ok() -> Result<Vec<u8>, TransportError> {
    encode_request_ok(&[], &[])
}

pub fn encode_request_ok(
    parameters: &[Parameter],
    track_properties: &[KeyValuePair],
) -> Result<Vec<u8>, TransportError> {
    let mut body = Vec::new();
    encode_parameters(parameters, &mut body)?;
    encode_key_value_pairs(track_properties, &mut body)?;
    encode_control(REQUEST_OK, &body)
}

pub fn encode_subscribe(request: &Request) -> Result<Vec<u8>, TransportError> {
    let mut body = encode_request_common(request)?;
    encode_parameters(&request.parameters, &mut body)?;
    encode_control(SUBSCRIBE, &body)
}

pub fn encode_subscribe_ok(track_alias: u64) -> Result<Vec<u8>, TransportError> {
    encode_subscribe_ok_with(track_alias, &[], &[])
}

pub fn encode_subscribe_ok_with(
    track_alias: u64,
    parameters: &[Parameter],
    track_properties: &[KeyValuePair],
) -> Result<Vec<u8>, TransportError> {
    let mut body = Vec::new();
    varint(track_alias, &mut body)?;
    encode_parameters(parameters, &mut body)?;
    encode_key_value_pairs(track_properties, &mut body)?;
    encode_control(SUBSCRIBE_OK, &body)
}

pub fn decode_request(input: &[u8]) -> Result<(u64, Request), TransportError> {
    let (message_type, body) = decode_control(input)?;
    if message_type != PUBLISH && message_type != SUBSCRIBE {
        return Err(TransportError::Protocol(format!(
            "expected PUBLISH or SUBSCRIBE, got {message_type:#x}"
        )));
    }
    let mut c = VarintCursor::new(body);
    let request_id = c.varint()?;
    let namespace = decode_namespace(&mut c)?;
    let track = TrackName(
        String::from_utf8(c.bytes_prefixed()?.to_vec())
            .map_err(|e| TransportError::Protocol(format!("track name is not UTF-8: {e}")))?,
    );
    let track_alias = if message_type == PUBLISH {
        Some(c.varint()?)
    } else {
        None
    };
    let parameters = decode_parameters(&mut c)?;
    let track_properties = if message_type == PUBLISH {
        decode_key_value_pairs(&mut c)?
    } else if !c.remaining().is_empty() {
        return Err(TransportError::Protocol(
            "SUBSCRIBE contains trailing Track Properties".into(),
        ));
    } else {
        Vec::new()
    };
    Ok((
        message_type,
        Request {
            request_id,
            namespace,
            track,
            track_alias,
            parameters,
            track_properties,
        },
    ))
}

/// Returns the first control message type after validating the framing.  A
/// request dispatcher uses this before selecting the message-specific parser.
pub fn decode_control_type(input: &[u8]) -> Result<u64, TransportError> {
    Ok(decode_control(input)?.0)
}

pub fn decode_subscribe_ok(input: &[u8]) -> Result<u64, TransportError> {
    let (kind, body) = decode_control(input)?;
    if kind != SUBSCRIBE_OK {
        return Err(TransportError::Protocol("expected SUBSCRIBE_OK".into()));
    }
    let mut c = VarintCursor::new(body);
    let alias = c.varint()?;
    let _parameters = decode_parameters(&mut c)?;
    let _track_properties = decode_key_value_pairs(&mut c)?;
    Ok(alias)
}

pub fn decode_publish_ok(input: &[u8]) -> Result<(), TransportError> {
    match decode_request_response(input)? {
        RequestResponse::Ok {
            track_properties, ..
        } if track_properties.is_empty() => Ok(()),
        RequestResponse::Ok { .. } => Err(TransportError::Protocol(
            "PUBLISH_OK contains Track Properties".into(),
        )),
        RequestResponse::Error(error) => Err(TransportError::Protocol(format!(
            "PUBLISH rejected ({:#x}): {}",
            error.code, error.reason
        ))),
    }
}

pub fn encode_request_error(error: &RequestError) -> Result<Vec<u8>, TransportError> {
    if error.reason.len() > 1024 {
        return Err(TransportError::Protocol(
            "REQUEST_ERROR reason exceeds 1024 bytes".into(),
        ));
    }
    let mut body = Vec::new();
    varint(error.code, &mut body)?;
    varint(error.retry_interval, &mut body)?;
    bytes_prefixed(error.reason.as_bytes(), &mut body)?;
    encode_control(REQUEST_ERROR, &body)
}

pub fn decode_request_response(input: &[u8]) -> Result<RequestResponse, TransportError> {
    let (kind, body) = decode_control(input)?;
    let mut c = VarintCursor::new(body);
    match kind {
        REQUEST_OK => {
            let parameters = decode_parameters(&mut c)?;
            let track_properties = decode_key_value_pairs(&mut c)?;
            Ok(RequestResponse::Ok {
                parameters,
                track_properties,
            })
        }
        REQUEST_ERROR => {
            let code = c.varint()?;
            let retry_interval = c.varint()?;
            let reason = String::from_utf8(c.bytes_prefixed()?.to_vec()).map_err(|_| {
                TransportError::Protocol("REQUEST_ERROR reason is not UTF-8".into())
            })?;
            if reason.len() > 1024 || !c.remaining().is_empty() {
                return Err(TransportError::Protocol("invalid REQUEST_ERROR".into()));
            }
            Ok(RequestResponse::Error(RequestError {
                code,
                retry_interval,
                reason,
            }))
        }
        _ => Err(TransportError::Protocol(format!(
            "expected REQUEST_OK or REQUEST_ERROR, got {kind:#x}"
        ))),
    }
}

pub fn encode_publish_done(done: &PublishDone) -> Result<Vec<u8>, TransportError> {
    if done.reason.len() > 1024 {
        return Err(TransportError::Protocol(
            "PUBLISH_DONE reason exceeds 1024 bytes".into(),
        ));
    }
    let mut body = Vec::new();
    varint(done.status_code, &mut body)?;
    varint(done.stream_count, &mut body)?;
    bytes_prefixed(done.reason.as_bytes(), &mut body)?;
    encode_control(PUBLISH_DONE, &body)
}

pub fn decode_publish_done(input: &[u8]) -> Result<PublishDone, TransportError> {
    let (kind, body) = decode_control(input)?;
    if kind != PUBLISH_DONE {
        return Err(TransportError::Protocol("expected PUBLISH_DONE".into()));
    }
    let mut c = VarintCursor::new(body);
    let status_code = c.varint()?;
    let stream_count = c.varint()?;
    let reason = String::from_utf8(c.bytes_prefixed()?.to_vec())
        .map_err(|_| TransportError::Protocol("PUBLISH_DONE reason is not UTF-8".into()))?;
    if reason.len() > 1024 || !c.remaining().is_empty() {
        return Err(TransportError::Protocol("invalid PUBLISH_DONE".into()));
    }
    Ok(PublishDone {
        status_code,
        stream_count,
        reason,
    })
}

pub fn encode_joining_fetch(fetch: &JoiningFetch) -> Result<Vec<u8>, TransportError> {
    encode_fetch(&Fetch::RelativeJoining {
        request_id: fetch.request_id,
        joining_request_id: fetch.joining_request_id,
        joining_start_groups: fetch.joining_start_groups,
        parameters: Vec::new(),
    })
}

pub fn decode_joining_fetch(input: &[u8]) -> Result<JoiningFetch, TransportError> {
    match decode_fetch(input)? {
        Fetch::RelativeJoining {
            request_id,
            joining_request_id,
            joining_start_groups,
            parameters,
        } if parameters.is_empty() => Ok(JoiningFetch {
            request_id,
            joining_request_id,
            joining_start_groups,
        }),
        Fetch::RelativeJoining { .. } => Err(TransportError::Protocol(
            "joining FETCH parameters not supported by this convenience API".into(),
        )),
        _ => Err(TransportError::Protocol(
            "expected relative joining FETCH".into(),
        )),
    }
}

pub fn encode_fetch(fetch: &Fetch) -> Result<Vec<u8>, TransportError> {
    let mut body = Vec::new();
    match fetch {
        Fetch::Standalone {
            request_id,
            namespace,
            track,
            start,
            end,
            parameters,
        } => {
            varint(*request_id, &mut body)?;
            varint(1, &mut body)?;
            encode_namespace(namespace, &mut body)?;
            bytes_prefixed(track.0.as_bytes(), &mut body)?;
            encode_location(*start, &mut body)?;
            encode_location(*end, &mut body)?;
            encode_parameters(parameters, &mut body)?;
        }
        Fetch::RelativeJoining {
            request_id,
            joining_request_id,
            joining_start_groups,
            parameters,
        } => {
            varint(*request_id, &mut body)?;
            varint(2, &mut body)?;
            varint(*joining_request_id, &mut body)?;
            varint(*joining_start_groups, &mut body)?;
            encode_parameters(parameters, &mut body)?;
        }
        Fetch::AbsoluteJoining {
            request_id,
            joining_request_id,
            joining_start_group,
            parameters,
        } => {
            varint(*request_id, &mut body)?;
            varint(3, &mut body)?;
            varint(*joining_request_id, &mut body)?;
            varint(*joining_start_group, &mut body)?;
            encode_parameters(parameters, &mut body)?;
        }
    }
    encode_control(FETCH, &body)
}

pub fn decode_fetch(input: &[u8]) -> Result<Fetch, TransportError> {
    let (kind, body) = decode_control(input)?;
    if kind != FETCH {
        return Err(TransportError::Protocol("expected FETCH".into()));
    }
    let mut c = VarintCursor::new(body);
    let request_id = c.varint()?;
    let fetch_type = c.varint()?;
    match fetch_type {
        1 => {
            let namespace = decode_namespace(&mut c)?;
            let track = TrackName(
                String::from_utf8(c.bytes_prefixed()?.to_vec())
                    .map_err(|_| TransportError::Protocol("track name is not UTF-8".into()))?,
            );
            let start = decode_location(&mut c)?;
            let end = decode_location(&mut c)?;
            if end < start {
                return Err(TransportError::Protocol(
                    "FETCH end location precedes start location".into(),
                ));
            }
            let parameters = decode_parameters(&mut c)?;
            if !c.remaining().is_empty() {
                return Err(TransportError::Protocol("trailing FETCH bytes".into()));
            }
            Ok(Fetch::Standalone {
                request_id,
                namespace,
                track,
                start,
                end,
                parameters,
            })
        }
        2 | 3 => {
            let joining_request_id = c.varint()?;
            let joining_start = c.varint()?;
            let parameters = decode_parameters(&mut c)?;
            if !c.remaining().is_empty() {
                return Err(TransportError::Protocol("trailing FETCH bytes".into()));
            }
            if fetch_type == 2 {
                Ok(Fetch::RelativeJoining {
                    request_id,
                    joining_request_id,
                    joining_start_groups: joining_start,
                    parameters,
                })
            } else {
                Ok(Fetch::AbsoluteJoining {
                    request_id,
                    joining_request_id,
                    joining_start_group: joining_start,
                    parameters,
                })
            }
        }
        _ => Err(TransportError::Protocol(format!(
            "invalid FETCH type {fetch_type:#x}"
        ))),
    }
}

pub fn encode_fetch_ok(ok: &FetchOk) -> Result<Vec<u8>, TransportError> {
    let mut body = vec![u8::from(ok.end_of_track)];
    varint(ok.end_group_id, &mut body)?;
    varint(ok.end_object_id, &mut body)?;
    varint(0, &mut body)?; // no parameters or track properties
    encode_control(FETCH_OK, &body)
}

pub fn decode_fetch_ok(input: &[u8]) -> Result<FetchOk, TransportError> {
    let (kind, body) = decode_control(input)?;
    if kind != FETCH_OK {
        return Err(TransportError::Protocol("expected FETCH_OK".into()));
    }
    let mut c = VarintCursor::new(body);
    let end_of_track = match c.byte()? {
        0 => false,
        1 => true,
        _ => {
            return Err(TransportError::Protocol(
                "invalid FETCH_OK end-of-track".into(),
            ))
        }
    };
    let end_group_id = c.varint()?;
    let end_object_id = c.varint()?;
    let _parameters = decode_parameters(&mut c)?;
    let _track_properties = decode_key_value_pairs(&mut c)?;
    Ok(FetchOk {
        end_of_track,
        end_group_id,
        end_object_id,
    })
}

/// Serializes a cached group on one standard draft-18 FETCH stream.  Every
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

pub fn priority_to_moq(priority: ObjectPriority) -> u8 {
    match priority {
        ObjectPriority::Audio => 0,
        ObjectPriority::VideoKeyframe => 32,
        ObjectPriority::VideoDelta => 128,
        ObjectPriority::Metadata => 64,
    }
}

pub fn priority_from_moq(priority: u8) -> ObjectPriority {
    match priority {
        0..=15 => ObjectPriority::Audio,
        16..=63 => ObjectPriority::VideoKeyframe,
        64..=95 => ObjectPriority::Metadata,
        _ => ObjectPriority::VideoDelta,
    }
}

// Keep the wire fields explicit at this low-level protocol boundary.
#[allow(clippy::too_many_arguments)]
pub fn encode_application_payload(
    sequence: u64,
    capture_timestamp_us: u64,
    encode_timestamp_us: u64,
    send_timestamp_us: u64,
    relay_ingest_timestamp_us: u64,
    relay_fanout_timestamp_us: u64,
    duration_us: Option<u64>,
    payload_kind: PayloadKind,
    payload: &[u8],
) -> Result<Vec<u8>, TransportError> {
    super::ensure_payload_len(payload.len())?;
    let mut output = Vec::with_capacity(58 + payload.len());
    output.push(APPLICATION_PAYLOAD_VERSION);
    output.push(payload_kind_to_wire(payload_kind));
    output.extend_from_slice(&sequence.to_be_bytes());
    output.extend_from_slice(&capture_timestamp_us.to_be_bytes());
    output.extend_from_slice(&encode_timestamp_us.to_be_bytes());
    output.extend_from_slice(&send_timestamp_us.to_be_bytes());
    output.extend_from_slice(&relay_ingest_timestamp_us.to_be_bytes());
    output.extend_from_slice(&relay_fanout_timestamp_us.to_be_bytes());
    output.extend_from_slice(&duration_us.unwrap_or(APPLICATION_NO_DURATION).to_be_bytes());
    output.extend_from_slice(payload);
    Ok(output)
}

pub fn decode_application_payload(input: &[u8]) -> Result<ApplicationPayload, TransportError> {
    if input.len() < 58 {
        return Err(TransportError::Protocol(
            "MOQT application payload is too short".into(),
        ));
    }
    let version = input[0];
    if version != APPLICATION_PAYLOAD_VERSION {
        return Err(TransportError::Protocol(
            "unsupported MOQT application payload version".into(),
        ));
    }
    let payload_kind = payload_kind_from_wire(input[1])?;
    let sequence = u64::from_be_bytes(input[2..10].try_into().expect("slice length"));
    let capture_timestamp_us = u64::from_be_bytes(input[10..18].try_into().expect("slice length"));
    let encode_timestamp_us = u64::from_be_bytes(input[18..26].try_into().expect("slice length"));
    let header_len = 58;
    if input.len() < header_len {
        return Err(TransportError::Protocol(
            "MOQT application payload is too short".into(),
        ));
    }
    let send_timestamp_us = u64::from_be_bytes(input[26..34].try_into().expect("slice length"));
    let relay_ingest_timestamp_us =
        u64::from_be_bytes(input[34..42].try_into().expect("slice length"));
    let relay_fanout_timestamp_us =
        u64::from_be_bytes(input[42..50].try_into().expect("slice length"));
    let duration_offset = 50;
    let duration = u64::from_be_bytes(
        input[duration_offset..duration_offset + 8]
            .try_into()
            .expect("slice length"),
    );
    Ok(ApplicationPayload {
        sequence,
        capture_timestamp_us,
        encode_timestamp_us,
        send_timestamp_us,
        relay_ingest_timestamp_us,
        relay_fanout_timestamp_us,
        duration_us: (duration != APPLICATION_NO_DURATION).then_some(duration),
        payload_kind,
        payload: input[header_len..].to_vec(),
    })
}

fn payload_kind_to_wire(kind: PayloadKind) -> u8 {
    match kind {
        PayloadKind::EncodedVideoChunk => 1,
        PayloadKind::EncodedAudioBatch => 2,
        PayloadKind::MetadataJson => 3,
    }
}

fn payload_kind_from_wire(value: u8) -> Result<PayloadKind, TransportError> {
    match value {
        1 => Ok(PayloadKind::EncodedVideoChunk),
        2 => Ok(PayloadKind::EncodedAudioBatch),
        3 => Ok(PayloadKind::MetadataJson),
        _ => Err(TransportError::Protocol(format!(
            "unknown application payload kind {value}"
        ))),
    }
}

fn encode_request_common(request: &Request) -> Result<Vec<u8>, TransportError> {
    let mut body = Vec::new();
    varint(request.request_id, &mut body)?;
    encode_namespace(&request.namespace, &mut body)?;
    bytes_prefixed(request.track.0.as_bytes(), &mut body)?;
    Ok(body)
}

fn encode_location(location: Location, output: &mut Vec<u8>) -> Result<(), TransportError> {
    varint(location.group_id, output)?;
    varint(location.object_id, output)
}

fn decode_location(c: &mut VarintCursor<'_>) -> Result<Location, TransportError> {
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

fn encode_parameters(parameters: &[Parameter], output: &mut Vec<u8>) -> Result<(), TransportError> {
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

fn decode_parameters(c: &mut VarintCursor<'_>) -> Result<Vec<Parameter>, TransportError> {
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

fn encode_key_value_pairs(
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

fn decode_key_value_pairs(c: &mut VarintCursor<'_>) -> Result<Vec<KeyValuePair>, TransportError> {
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
fn encode_namespace(namespace: &Namespace, output: &mut Vec<u8>) -> Result<(), TransportError> {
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
fn decode_namespace(c: &mut VarintCursor<'_>) -> Result<Namespace, TransportError> {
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
fn encode_control(kind: u64, body: &[u8]) -> Result<Vec<u8>, TransportError> {
    if body.len() > u16::MAX as usize {
        return Err(TransportError::FrameTooLarge(body.len()));
    }
    let mut output = Vec::new();
    varint(kind, &mut output)?;
    output.extend_from_slice(&(body.len() as u16).to_be_bytes());
    output.extend_from_slice(body);
    Ok(output)
}
fn decode_control(input: &[u8]) -> Result<(u64, &[u8]), TransportError> {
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
fn bytes_prefixed(bytes: &[u8], output: &mut Vec<u8>) -> Result<(), TransportError> {
    varint(bytes.len() as u64, output)?;
    output.extend_from_slice(bytes);
    Ok(())
}
fn varint(value: u64, output: &mut Vec<u8>) -> Result<(), TransportError> {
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
struct VarintCursor<'a> {
    input: &'a [u8],
    offset: usize,
}
impl<'a> VarintCursor<'a> {
    fn new(input: &'a [u8]) -> Self {
        Self { input, offset: 0 }
    }
    fn remaining(&self) -> &'a [u8] {
        &self.input[self.offset..]
    }
    fn bytes_len(&mut self, len: usize) -> Result<&'a [u8], TransportError> {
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
    fn byte(&mut self) -> Result<u8, TransportError> {
        Ok(self.bytes_len(1)?[0])
    }
    fn varint(&mut self) -> Result<u64, TransportError> {
        let first = self.byte()?;
        let len = 1usize << (first >> 6);
        let mut value = (first & 0x3f) as u64;
        for byte in self.bytes_len(len - 1)? {
            value = (value << 8) | *byte as u64;
        }
        Ok(value)
    }
    fn bytes_prefixed(&mut self) -> Result<&'a [u8], TransportError> {
        let len = self.varint()? as usize;
        self.bytes_len(len)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn publish_and_subgroup_round_trip() {
        let req = Request {
            request_id: 0,
            namespace: Namespace {
                tenant_id: "demo".into(),
                room_id: moqcast_core::RoomId("room".into()),
                publisher_id: moqcast_core::UserId("pub".into()),
            },
            track: TrackName("camera/main/video".into()),
            track_alias: Some(2),
            parameters: Vec::new(),
            track_properties: Vec::new(),
        };
        assert_eq!(
            decode_request(&encode_publish(&req).unwrap()).unwrap(),
            (PUBLISH, req)
        );
        let object = SubgroupObject {
            track_alias: 2,
            group_id: 3,
            object_id: 4,
            priority: 32,
            payload: vec![1, 2],
        };
        assert_eq!(
            decode_subgroup(&encode_subgroup(&object).unwrap()).unwrap(),
            object
        );
    }

    #[test]
    fn setup_and_object_datagram_round_trip() {
        let setup = Setup {
            implementation: "moqcast/0.1".into(),
        };
        assert_eq!(decode_setup(&encode_setup(&setup).unwrap()).unwrap(), setup);
        let datagram = ObjectDatagram {
            track_alias: 2,
            group_id: 8,
            object_id: 3,
            priority: 128,
            payload: vec![7, 8, 9],
        };
        assert_eq!(
            decode_object_datagram(&encode_object_datagram(&datagram).unwrap()).unwrap(),
            datagram
        );

        let fetch = JoiningFetch {
            request_id: 2,
            joining_request_id: 0,
            joining_start_groups: 0,
        };
        assert_eq!(
            decode_joining_fetch(&encode_joining_fetch(&fetch).unwrap()).unwrap(),
            fetch
        );
        let fetch_object = SubgroupObject {
            track_alias: 0,
            group_id: 8,
            object_id: 3,
            priority: 32,
            payload: vec![1, 2],
        };
        assert_eq!(
            decode_fetch_stream(&encode_fetch_stream(2, &[fetch_object.clone()]).unwrap()).unwrap(),
            (2, vec![fetch_object])
        );
    }

    #[test]
    fn request_parameters_errors_and_fetch_variants_round_trip() {
        let parameter = Parameter {
            kind: 0x20,
            value: ParameterValue::Uint8(7),
        };
        let pair = KeyValuePair {
            kind: 0x07,
            value: KeyValueValue::Bytes(b"test/1".to_vec()),
        };
        let request = Request {
            request_id: 0,
            namespace: Namespace {
                tenant_id: "demo".into(),
                room_id: moqcast_core::RoomId("room".into()),
                publisher_id: moqcast_core::UserId("pub".into()),
            },
            track: TrackName("video".into()),
            track_alias: Some(9),
            parameters: vec![parameter.clone()],
            track_properties: vec![pair.clone()],
        };
        assert_eq!(
            decode_request(&encode_publish(&request).unwrap()).unwrap(),
            (PUBLISH, request)
        );
        let response =
            decode_request_response(&encode_request_ok(&[parameter], &[pair]).unwrap()).unwrap();
        assert!(matches!(response, RequestResponse::Ok { .. }));
        let error = RequestError {
            code: REQUEST_ERROR_DOES_NOT_EXIST,
            retry_interval: 0,
            reason: "missing".into(),
        };
        assert_eq!(
            decode_request_response(&encode_request_error(&error).unwrap()).unwrap(),
            RequestResponse::Error(error)
        );
        let done = PublishDone {
            status_code: PUBLISH_DONE_TRACK_ENDED,
            stream_count: 3,
            reason: "ended".into(),
        };
        assert_eq!(
            decode_publish_done(&encode_publish_done(&done).unwrap()).unwrap(),
            done
        );

        let fetch = Fetch::Standalone {
            request_id: 2,
            namespace: Namespace {
                tenant_id: "demo".into(),
                room_id: moqcast_core::RoomId("room".into()),
                publisher_id: moqcast_core::UserId("pub".into()),
            },
            track: TrackName("video".into()),
            start: Location {
                group_id: 1,
                object_id: 0,
            },
            end: Location {
                group_id: 2,
                object_id: 0,
            },
            parameters: vec![],
        };
        assert_eq!(decode_fetch(&encode_fetch(&fetch).unwrap()).unwrap(), fetch);
    }

    #[test]
    fn request_id_allocator_uses_endpoint_parity() {
        let mut client = RequestIdAllocator::client();
        assert_eq!(client.next().unwrap(), 0);
        assert_eq!(client.next().unwrap(), 2);
        assert!(client.validate_peer(1).is_ok());
        assert!(client.validate_peer(2).is_err());
    }

    #[test]
    fn namespace_encoding_is_the_structured_moqcast_shape() {
        let namespace = Namespace {
            tenant_id: "demo".into(),
            room_id: moqcast_core::RoomId("live_123".into()),
            publisher_id: moqcast_core::UserId("web_pub".into()),
        };
        let request = Request {
            request_id: 1,
            namespace: namespace.clone(),
            track: TrackName("camera/main/video".into()),
            track_alias: Some(3),
            parameters: Vec::new(),
            track_properties: Vec::new(),
        };
        let encoded = encode_publish(&request).unwrap();
        let decoded = decode_request(&encoded).unwrap();
        assert_eq!(decoded.1.namespace, namespace);
    }

    #[test]
    fn application_payload_uses_versioned_header() {
        let payload = encode_application_payload(
            7,
            11,
            13,
            15,
            17,
            19,
            Some(23),
            PayloadKind::EncodedVideoChunk,
            &[1, 2, 3],
        )
        .unwrap();
        assert_eq!(payload[0], APPLICATION_PAYLOAD_VERSION);
        let decoded = decode_application_payload(&payload).unwrap();
        assert_eq!(decoded.sequence, 7);
        assert_eq!(decoded.capture_timestamp_us, 11);
        assert_eq!(decoded.encode_timestamp_us, 13);
        assert_eq!(decoded.send_timestamp_us, 15);
        assert_eq!(decoded.relay_ingest_timestamp_us, 17);
        assert_eq!(decoded.relay_fanout_timestamp_us, 19);
        assert_eq!(decoded.duration_us, Some(23));
        assert_eq!(decoded.payload, vec![1, 2, 3]);
    }

    #[test]
    fn application_payload_rejects_legacy_versions() {
        let mut legacy = vec![0_u8; 58];
        legacy[0] = 2;
        assert!(decode_application_payload(&legacy).is_err());
    }

    #[test]
    fn fetch_and_datagram_are_the_supported_fast_paths() {
        let object = SubgroupObject {
            track_alias: 2,
            group_id: 3,
            object_id: 4,
            priority: 32,
            payload: vec![1, 2],
        };
        assert_eq!(
            decode_subgroup(&encode_subgroup(&object).unwrap()).unwrap(),
            object
        );

        let datagram = ObjectDatagram {
            track_alias: 2,
            group_id: 8,
            object_id: 3,
            priority: 128,
            payload: vec![7, 8, 9],
        };
        assert_eq!(
            decode_object_datagram(&encode_object_datagram(&datagram).unwrap()).unwrap(),
            datagram
        );
    }
}
