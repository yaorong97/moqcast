//! Transport abstraction boundary for MOQT over WebTransport/QUIC.

use moqcast_core::{
    MediaObjectHeader, MediaObjectTiming, Namespace, ObjectPriority, PayloadKind, TrackDescriptor,
    TrackName,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;

const WIRE_MAGIC_V1: &[u8; 4] = b"MQC1";
const WIRE_MAGIC_V2: &[u8; 4] = b"MQC2";
const FIXED_HEADER_LEN_V1: usize = 4 + 1 + 1 + 2 + 8 + 8 + 8 + 8 + 8 + 4 + 4;
const FIXED_HEADER_LEN_V2: usize = FIXED_HEADER_LEN_V1 + 16;
const MAX_FRAME_LEN: usize = 16 * 1024 * 1024;

#[derive(Debug, Error)]
pub enum TransportError {
    #[error("unsupported transport: {0}")]
    UnsupportedTransport(String),
    #[error("session closed")]
    SessionClosed,
    #[error("protocol error: {0}")]
    Protocol(String),
    #[error("object payload too large: {0} bytes")]
    PayloadTooLarge(usize),
    #[error("track name too large: {0} bytes")]
    TrackNameTooLarge(usize),
    #[error("invalid object wire format: {0}")]
    InvalidWireFormat(String),
    #[error("stream frame too large: {0} bytes")]
    FrameTooLarge(usize),
    #[error("incomplete stream frame")]
    IncompleteFrame,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransportKind {
    WebTransport,
    Quic,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransportEndpoint {
    pub kind: TransportKind,
    pub url: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublishRequest {
    pub namespace: Namespace,
    pub tracks: Vec<TrackDescriptor>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubscribeRequest {
    pub namespace: Namespace,
    pub track: TrackName,
    pub start_group: SubscribeStart,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubscribeStart {
    LatestGroup,
    NextGroup,
    Absolute { group_id: u64 },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MediaObject {
    pub header: MediaObjectHeader,
    pub payload: Vec<u8>,
}

impl MediaObject {
    pub fn encode_stream_frame(&self) -> Result<Vec<u8>, TransportError> {
        let object = self.encode_wire()?;
        encode_stream_frame(&object)
    }

    pub fn encode_wire(&self) -> Result<Vec<u8>, TransportError> {
        self.encode_wire_v2()
    }

    /// Encodes `MQC2`, which extends the legacy object header with capture
    /// and encode timestamps. The existing timestamp position is the send
    /// timestamp, so older observability code can still reason about it.
    pub fn encode_wire_v2(&self) -> Result<Vec<u8>, TransportError> {
        let track = self.header.track.0.as_bytes();
        if track.len() > u16::MAX as usize {
            return Err(TransportError::TrackNameTooLarge(track.len()));
        }
        if self.payload.len() > u32::MAX as usize {
            return Err(TransportError::PayloadTooLarge(self.payload.len()));
        }

        let mut output = Vec::with_capacity(FIXED_HEADER_LEN_V2 + track.len() + self.payload.len());
        output.extend_from_slice(WIRE_MAGIC_V2);
        output.push(priority_to_wire(self.header.priority));
        output.push(payload_kind_to_wire(self.header.payload_kind));
        output.extend_from_slice(&(track.len() as u16).to_be_bytes());
        output.extend_from_slice(&self.header.group_id.to_be_bytes());
        output.extend_from_slice(&self.header.object_id.to_be_bytes());
        output.extend_from_slice(&self.header.sequence.to_be_bytes());
        output.extend_from_slice(&self.header.timing.send_timestamp_us.to_be_bytes());
        output.extend_from_slice(&self.header.duration_us.unwrap_or(u64::MAX).to_be_bytes());
        output.extend_from_slice(&(self.payload.len() as u32).to_be_bytes());
        output.extend_from_slice(&0_u32.to_be_bytes());
        output.extend_from_slice(&self.header.timing.capture_timestamp_us.to_be_bytes());
        output.extend_from_slice(&self.header.timing.encode_timestamp_us.to_be_bytes());
        output.extend_from_slice(track);
        output.extend_from_slice(&self.payload);
        Ok(output)
    }

    /// Encodes legacy `MQC1` for a peer that has not upgraded yet. `MQC1`
    /// uses the send timestamp for all lifecycle stages when decoded.
    pub fn encode_wire_v1(&self) -> Result<Vec<u8>, TransportError> {
        let track = self.header.track.0.as_bytes();
        if track.len() > u16::MAX as usize {
            return Err(TransportError::TrackNameTooLarge(track.len()));
        }
        if self.payload.len() > u32::MAX as usize {
            return Err(TransportError::PayloadTooLarge(self.payload.len()));
        }

        let mut output = Vec::with_capacity(FIXED_HEADER_LEN_V1 + track.len() + self.payload.len());
        output.extend_from_slice(WIRE_MAGIC_V1);
        output.push(priority_to_wire(self.header.priority));
        output.push(payload_kind_to_wire(self.header.payload_kind));
        output.extend_from_slice(&(track.len() as u16).to_be_bytes());
        output.extend_from_slice(&self.header.group_id.to_be_bytes());
        output.extend_from_slice(&self.header.object_id.to_be_bytes());
        output.extend_from_slice(&self.header.sequence.to_be_bytes());
        output.extend_from_slice(&self.header.timing.send_timestamp_us.to_be_bytes());
        output.extend_from_slice(&self.header.duration_us.unwrap_or(u64::MAX).to_be_bytes());
        output.extend_from_slice(&(self.payload.len() as u32).to_be_bytes());
        output.extend_from_slice(&0_u32.to_be_bytes());
        output.extend_from_slice(track);
        output.extend_from_slice(&self.payload);
        Ok(output)
    }

    pub fn decode_wire(input: &[u8]) -> Result<Self, TransportError> {
        let mut cursor = Cursor::new(input);
        let magic = cursor.take(4)?;
        let fixed_header_len = if magic == WIRE_MAGIC_V1 {
            FIXED_HEADER_LEN_V1
        } else if magic == WIRE_MAGIC_V2 {
            FIXED_HEADER_LEN_V2
        } else {
            return Err(TransportError::InvalidWireFormat(
                "missing MQC1 or MQC2 magic".to_string(),
            ));
        };

        let priority = wire_to_priority(cursor.u8()?)?;
        let payload_kind = wire_to_payload_kind(cursor.u8()?)?;
        let track_len = cursor.u16()? as usize;
        let group_id = cursor.u64()?;
        let object_id = cursor.u64()?;
        let sequence = cursor.u64()?;
        let send_timestamp_us = cursor.u64()?;
        let duration = cursor.u64()?;
        let payload_len = cursor.u32()? as usize;
        let _reserved = cursor.u32()?;
        let timing = if magic == WIRE_MAGIC_V2 {
            MediaObjectTiming {
                capture_timestamp_us: cursor.u64()?,
                encode_timestamp_us: cursor.u64()?,
                send_timestamp_us,
            }
        } else {
            MediaObjectTiming::legacy(send_timestamp_us)
        };

        let expected_len = fixed_header_len + track_len + payload_len;
        if input.len() != expected_len {
            return Err(TransportError::InvalidWireFormat(format!(
                "length mismatch: expected {expected_len}, got {}",
                input.len()
            )));
        }

        let track = String::from_utf8(cursor.take(track_len)?.to_vec())
            .map_err(|error| TransportError::InvalidWireFormat(error.to_string()))?;
        let payload = cursor.take(payload_len)?.to_vec();

        Ok(Self {
            header: MediaObjectHeader {
                track: TrackName(track),
                group_id,
                object_id,
                sequence,
                timing,
                duration_us: (duration != u64::MAX).then_some(duration),
                priority,
                payload_kind,
            },
            payload,
        })
    }
}

pub fn encode_stream_frame(object_wire: &[u8]) -> Result<Vec<u8>, TransportError> {
    if object_wire.len() > MAX_FRAME_LEN {
        return Err(TransportError::FrameTooLarge(object_wire.len()));
    }

    let mut frame = Vec::with_capacity(4 + object_wire.len());
    frame.extend_from_slice(&(object_wire.len() as u32).to_be_bytes());
    frame.extend_from_slice(object_wire);
    Ok(frame)
}

#[derive(Debug, Default)]
pub struct StreamFrameDecoder {
    buffer: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedStreamFrame {
    pub object: MediaObject,
    pub frame: Vec<u8>,
}

impl StreamFrameDecoder {
    pub fn push(&mut self, chunk: &[u8]) -> Result<Vec<MediaObject>, TransportError> {
        Ok(self
            .push_frames(chunk)?
            .into_iter()
            .map(|decoded| decoded.object)
            .collect())
    }

    pub fn push_frames(&mut self, chunk: &[u8]) -> Result<Vec<DecodedStreamFrame>, TransportError> {
        self.buffer.extend_from_slice(chunk);
        let mut frames = Vec::new();

        loop {
            if self.buffer.len() < 4 {
                break;
            }

            let frame_len = u32::from_be_bytes(
                self.buffer[0..4]
                    .try_into()
                    .expect("slice length is checked"),
            ) as usize;
            if frame_len > MAX_FRAME_LEN {
                return Err(TransportError::FrameTooLarge(frame_len));
            }

            let frame_end = 4 + frame_len;
            if self.buffer.len() < frame_end {
                break;
            }

            let object = MediaObject::decode_wire(&self.buffer[4..frame_end])?;
            let frame = self.buffer.drain(..frame_end).collect();
            frames.push(DecodedStreamFrame { object, frame });
        }

        Ok(frames)
    }

    pub fn buffered_len(&self) -> usize {
        self.buffer.len()
    }
}

struct Cursor<'a> {
    input: &'a [u8],
    offset: usize,
}

impl<'a> Cursor<'a> {
    fn new(input: &'a [u8]) -> Self {
        Self { input, offset: 0 }
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], TransportError> {
        let end = self
            .offset
            .checked_add(len)
            .ok_or_else(|| TransportError::InvalidWireFormat("offset overflow".to_string()))?;
        if end > self.input.len() {
            return Err(TransportError::InvalidWireFormat(format!(
                "unexpected end of input at {}",
                self.offset
            )));
        }
        let chunk = &self.input[self.offset..end];
        self.offset = end;
        Ok(chunk)
    }

    fn u8(&mut self) -> Result<u8, TransportError> {
        Ok(self.take(1)?[0])
    }

    fn u16(&mut self) -> Result<u16, TransportError> {
        let bytes: [u8; 2] = self.take(2)?.try_into().expect("slice length is checked");
        Ok(u16::from_be_bytes(bytes))
    }

    fn u32(&mut self) -> Result<u32, TransportError> {
        let bytes: [u8; 4] = self.take(4)?.try_into().expect("slice length is checked");
        Ok(u32::from_be_bytes(bytes))
    }

    fn u64(&mut self) -> Result<u64, TransportError> {
        let bytes: [u8; 8] = self.take(8)?.try_into().expect("slice length is checked");
        Ok(u64::from_be_bytes(bytes))
    }
}

fn priority_to_wire(priority: ObjectPriority) -> u8 {
    match priority {
        ObjectPriority::Audio => 1,
        ObjectPriority::VideoKeyframe => 2,
        ObjectPriority::VideoDelta => 3,
        ObjectPriority::Metadata => 4,
    }
}

fn wire_to_priority(value: u8) -> Result<ObjectPriority, TransportError> {
    match value {
        1 => Ok(ObjectPriority::Audio),
        2 => Ok(ObjectPriority::VideoKeyframe),
        3 => Ok(ObjectPriority::VideoDelta),
        4 => Ok(ObjectPriority::Metadata),
        _ => Err(TransportError::InvalidWireFormat(format!(
            "unknown priority {value}"
        ))),
    }
}

fn payload_kind_to_wire(kind: PayloadKind) -> u8 {
    match kind {
        PayloadKind::EncodedVideoChunk => 1,
        PayloadKind::EncodedAudioBatch => 2,
        PayloadKind::MetadataJson => 3,
    }
}

fn wire_to_payload_kind(value: u8) -> Result<PayloadKind, TransportError> {
    match value {
        1 => Ok(PayloadKind::EncodedVideoChunk),
        2 => Ok(PayloadKind::EncodedAudioBatch),
        3 => Ok(PayloadKind::MetadataJson),
        _ => Err(TransportError::InvalidWireFormat(format!(
            "unknown payload kind {value}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn media_object_wire_round_trips() {
        let object = MediaObject {
            header: MediaObjectHeader {
                track: TrackName("camera/main/video".to_string()),
                group_id: 7,
                object_id: 3,
                sequence: 99,
                timing: MediaObjectTiming {
                    capture_timestamp_us: 120_000,
                    encode_timestamp_us: 123_000,
                    send_timestamp_us: 123_456,
                },
                duration_us: Some(33_333),
                priority: ObjectPriority::VideoKeyframe,
                payload_kind: PayloadKind::EncodedVideoChunk,
            },
            payload: vec![1, 2, 3, 4],
        };

        let encoded = object.encode_wire().expect("encode object");
        let decoded = MediaObject::decode_wire(&encoded).expect("decode object");
        assert_eq!(decoded, object);
    }

    #[test]
    fn stream_frame_decoder_handles_partial_chunks() {
        let object = MediaObject {
            header: MediaObjectHeader {
                track: TrackName("camera/main/video".to_string()),
                group_id: 1,
                object_id: 2,
                sequence: 3,
                timing: MediaObjectTiming::legacy(4),
                duration_us: None,
                priority: ObjectPriority::VideoDelta,
                payload_kind: PayloadKind::EncodedVideoChunk,
            },
            payload: vec![9, 8, 7],
        };

        let frame = object.encode_stream_frame().expect("encode stream frame");
        let split = frame.len() / 2;
        let mut decoder = StreamFrameDecoder::default();

        assert!(decoder
            .push(&frame[..split])
            .expect("push first")
            .is_empty());
        let objects = decoder.push(&frame[split..]).expect("push second");
        assert_eq!(objects, vec![object]);
        assert_eq!(decoder.buffered_len(), 0);
    }

    #[test]
    fn stream_frame_decoder_can_preserve_original_frame_bytes() {
        let object = MediaObject {
            header: MediaObjectHeader {
                track: TrackName("camera/main/video".to_string()),
                group_id: 1,
                object_id: 0,
                sequence: 1,
                timing: MediaObjectTiming::legacy(4),
                duration_us: Some(33_333),
                priority: ObjectPriority::VideoKeyframe,
                payload_kind: PayloadKind::EncodedVideoChunk,
            },
            payload: vec![1, 2, 3],
        };

        let frame = object.encode_stream_frame().expect("encode stream frame");
        let mut decoder = StreamFrameDecoder::default();
        let decoded = decoder.push_frames(&frame).expect("push frame");

        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].object, object);
        assert_eq!(decoded[0].frame, frame);
        assert_eq!(decoder.buffered_len(), 0);
    }

    #[test]
    fn legacy_wire_decodes_with_legacy_timing() {
        let object = MediaObject {
            header: MediaObjectHeader {
                track: TrackName("camera/main/video".to_string()),
                group_id: 1,
                object_id: 0,
                sequence: 1,
                timing: MediaObjectTiming {
                    capture_timestamp_us: 1,
                    encode_timestamp_us: 2,
                    send_timestamp_us: 3,
                },
                duration_us: Some(33_333),
                priority: ObjectPriority::VideoKeyframe,
                payload_kind: PayloadKind::EncodedVideoChunk,
            },
            payload: vec![1],
        };

        let decoded = MediaObject::decode_wire(&object.encode_wire_v1().expect("encode v1"))
            .expect("decode v1");
        assert_eq!(decoded.header.timing, MediaObjectTiming::legacy(3));
    }
}
