//! MoqCast encoded-frame-v3 payload codec; independent of MOQT framing.

use crate::TransportError;
use moqcast_core::PayloadKind;

const MAX_PAYLOAD_LEN: usize = 16 * 1024 * 1024;
const APPLICATION_PAYLOAD_VERSION: u8 = 3;
const APPLICATION_NO_DURATION: u64 = u64::MAX;

/// Application metadata and codec bytes carried inside an opaque MOQT payload.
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
    let mut output = Vec::with_capacity(application_payload_len(payload.len())?);
    append_application_payload(
        &mut output,
        sequence,
        capture_timestamp_us,
        encode_timestamp_us,
        send_timestamp_us,
        relay_ingest_timestamp_us,
        relay_fanout_timestamp_us,
        duration_us,
        payload_kind,
        payload,
    )?;
    Ok(output)
}

pub(super) fn application_payload_len(payload_len: usize) -> Result<usize, TransportError> {
    if payload_len > MAX_PAYLOAD_LEN {
        return Err(TransportError::PayloadTooLarge(payload_len));
    }
    Ok(58 + payload_len)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn append_application_payload(
    output: &mut Vec<u8>,
    sequence: u64,
    capture_timestamp_us: u64,
    encode_timestamp_us: u64,
    send_timestamp_us: u64,
    relay_ingest_timestamp_us: u64,
    relay_fanout_timestamp_us: u64,
    duration_us: Option<u64>,
    payload_kind: PayloadKind,
    payload: &[u8],
) -> Result<(), TransportError> {
    application_payload_len(payload.len())?;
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
    Ok(())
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
