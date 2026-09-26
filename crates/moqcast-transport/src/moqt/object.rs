use super::codec::*;
use super::*;
use crate::{ensure_payload_len, TransportError};
use moqcast_core::{ObjectPriority, PayloadKind};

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
    ensure_payload_len(payload.len())?;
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
