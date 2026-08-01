//! A deliberately small, wire-compatible MOQT draft-18 codec.
//!
//! This module implements the pieces used by the current live path: request
//! streams (`PUBLISH`/`SUBSCRIBE`), their successful responses, and one-object
//! SUBGROUP streams.  It intentionally does not claim to implement discovery,
//! fetch, object properties, or relay-to-relay forwarding yet.

use super::TransportError;
use moqcast_core::{Namespace, ObjectPriority, PayloadKind, TrackName};

pub const PUBLISH: u64 = 0x1d;
pub const SUBSCRIBE: u64 = 0x03;
pub const SUBSCRIBE_OK: u64 = 0x04;
pub const REQUEST_OK: u64 = 0x07;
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
}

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
    pub duration_us: Option<u64>,
    pub payload_kind: PayloadKind,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Setup {
    pub implementation: String,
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

const APPLICATION_PAYLOAD_VERSION: u8 = 1;
const APPLICATION_NO_DURATION: u64 = u64::MAX;

pub fn encode_publish(request: &Request) -> Result<Vec<u8>, TransportError> {
    let mut body = encode_request_common(request)?;
    varint(
        request
            .track_alias
            .ok_or_else(|| TransportError::Protocol("PUBLISH requires a track alias".into()))?,
        &mut body,
    )?;
    varint(0, &mut body)?; // no message parameters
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
    encode_control(REQUEST_OK, &[0]) // no parameters; no track properties
}

pub fn encode_subscribe(request: &Request) -> Result<Vec<u8>, TransportError> {
    let mut body = encode_request_common(request)?;
    varint(0, &mut body)?; // no message parameters
    encode_control(SUBSCRIBE, &body)
}

pub fn encode_subscribe_ok(track_alias: u64) -> Result<Vec<u8>, TransportError> {
    let mut body = Vec::new();
    varint(track_alias, &mut body)?;
    varint(0, &mut body)?; // no parameters; no track properties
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
    let parameter_count = c.varint()?;
    if parameter_count != 0 || !c.remaining().is_empty() {
        return Err(TransportError::Protocol(
            "this MOQT subset supports requests without parameters/properties".into(),
        ));
    }
    Ok((
        message_type,
        Request {
            request_id,
            namespace,
            track,
            track_alias,
        },
    ))
}

pub fn decode_subscribe_ok(input: &[u8]) -> Result<u64, TransportError> {
    let (kind, body) = decode_control(input)?;
    if kind != SUBSCRIBE_OK {
        return Err(TransportError::Protocol("expected SUBSCRIBE_OK".into()));
    }
    let mut c = VarintCursor::new(body);
    let alias = c.varint()?;
    if c.varint()? != 0 || !c.remaining().is_empty() {
        return Err(TransportError::Protocol(
            "unsupported SUBSCRIBE_OK parameters/properties".into(),
        ));
    }
    Ok(alias)
}

pub fn decode_publish_ok(input: &[u8]) -> Result<(), TransportError> {
    let (kind, body) = decode_control(input)?;
    if kind != REQUEST_OK || body != [0] {
        return Err(TransportError::Protocol("invalid PUBLISH_OK".into()));
    }
    Ok(())
}

pub fn encode_joining_fetch(fetch: &JoiningFetch) -> Result<Vec<u8>, TransportError> {
    let mut body = Vec::new();
    varint(fetch.request_id, &mut body)?;
    varint(2, &mut body)?; // Relative Joining Fetch.
    varint(fetch.joining_request_id, &mut body)?;
    varint(fetch.joining_start_groups, &mut body)?;
    varint(0, &mut body)?; // no parameters
    encode_control(FETCH, &body)
}

pub fn decode_joining_fetch(input: &[u8]) -> Result<JoiningFetch, TransportError> {
    let (kind, body) = decode_control(input)?;
    if kind != FETCH {
        return Err(TransportError::Protocol("expected FETCH".into()));
    }
    let mut c = VarintCursor::new(body);
    let request_id = c.varint()?;
    if c.varint()? != 2 {
        return Err(TransportError::Protocol(
            "this MOQT subset supports only relative joining FETCH".into(),
        ));
    }
    let joining_request_id = c.varint()?;
    let joining_start_groups = c.varint()?;
    if c.varint()? != 0 || !c.remaining().is_empty() {
        return Err(TransportError::Protocol(
            "this MOQT subset supports FETCH without parameters".into(),
        ));
    }
    Ok(JoiningFetch {
        request_id,
        joining_request_id,
        joining_start_groups,
    })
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
    if c.varint()? != 0 || !c.remaining().is_empty() {
        return Err(TransportError::Protocol(
            "unsupported FETCH_OK parameters/properties".into(),
        ));
    }
    Ok(FetchOk {
        end_of_track,
        end_group_id,
        end_object_id,
    })
}

/// Serializes a cached group on one FETCH stream.  Every object carries
/// explicit fields, so a receiver does not depend on subgroup state.
pub fn encode_fetch_stream(
    request_id: u64,
    objects: &[SubgroupObject],
) -> Result<Vec<u8>, TransportError> {
    let mut output = Vec::new();
    varint(FETCH_HEADER, &mut output)?;
    varint(request_id, &mut output)?;
    for object in objects {
        varint(0x1f, &mut output)?; // explicit group, subgroup, object and priority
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
    // Subgroup ID mode = 0, no properties, no end-of-group, explicit priority.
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
    if !c.remaining().is_empty() {
        return Err(TransportError::Protocol(
            "this MOQT subset permits exactly one object per subgroup stream".into(),
        ));
    }
    Ok(SubgroupObject {
        track_alias,
        group_id,
        object_id,
        priority,
        payload,
    })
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

pub fn encode_application_payload(
    sequence: u64,
    capture_timestamp_us: u64,
    encode_timestamp_us: u64,
    duration_us: Option<u64>,
    payload_kind: PayloadKind,
    payload: &[u8],
) -> Result<Vec<u8>, TransportError> {
    super::ensure_payload_len(payload.len())?;
    let mut output = Vec::with_capacity(34 + payload.len());
    output.push(APPLICATION_PAYLOAD_VERSION);
    output.push(payload_kind_to_wire(payload_kind));
    output.extend_from_slice(&sequence.to_be_bytes());
    output.extend_from_slice(&capture_timestamp_us.to_be_bytes());
    output.extend_from_slice(&encode_timestamp_us.to_be_bytes());
    output.extend_from_slice(&duration_us.unwrap_or(APPLICATION_NO_DURATION).to_be_bytes());
    output.extend_from_slice(payload);
    Ok(output)
}

pub fn decode_application_payload(input: &[u8]) -> Result<ApplicationPayload, TransportError> {
    if input.len() < 34 {
        return Err(TransportError::Protocol(
            "MOQT application payload is too short".into(),
        ));
    }
    if input[0] != APPLICATION_PAYLOAD_VERSION {
        return Err(TransportError::Protocol(
            "unsupported MOQT application payload version".into(),
        ));
    }
    let payload_kind = payload_kind_from_wire(input[1])?;
    let sequence = u64::from_be_bytes(input[2..10].try_into().expect("slice length"));
    let capture_timestamp_us = u64::from_be_bytes(input[10..18].try_into().expect("slice length"));
    let encode_timestamp_us = u64::from_be_bytes(input[18..26].try_into().expect("slice length"));
    let duration = u64::from_be_bytes(input[26..34].try_into().expect("slice length"));
    Ok(ApplicationPayload {
        sequence,
        capture_timestamp_us,
        encode_timestamp_us,
        duration_us: (duration != APPLICATION_NO_DURATION).then_some(duration),
        payload_kind,
        payload: input[34..].to_vec(),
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
}
