//! Transport abstraction boundary for MOQT over WebTransport/QUIC.

use moqcast_core::{MediaObjectHeader, Namespace, ObjectPriority, PayloadKind, TrackName};
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub mod moqt;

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
pub struct TrackDescriptor {
    pub name: TrackName,
}

/// Application metadata carried in the opaque MOQT object payload. MOQT owns
/// track/group/object delivery; this header lets WebCodecs reconstruct frames
/// and calculate QoE without asking Relays to inspect codec bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedFrame {
    pub track: TrackName,
    pub group_id: u64,
    pub object_id: u64,
    pub sequence: u64,
    pub capture_timestamp_us: u64,
    pub encode_timestamp_us: u64,
    pub send_timestamp_us: u64,
    pub relay_ingest_timestamp_us: u64,
    pub relay_fanout_timestamp_us: u64,
    pub duration_us: Option<u64>,
    pub priority: ObjectPriority,
    pub payload_kind: PayloadKind,
    pub payload: Vec<u8>,
}

/// In-memory representation of an encoded media object. It has no private
/// wire encoding: MOQT serializes its delivery fields and this crate encodes
/// only the opaque application payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MediaObject {
    pub header: MediaObjectHeader,
    pub payload: Vec<u8>,
}

impl MediaObject {
    pub fn to_subgroup(&self, track_alias: u64) -> Result<moqt::SubgroupObject, TransportError> {
        Ok(moqt::SubgroupObject {
            track_alias,
            group_id: self.header.group_id,
            object_id: self.header.object_id,
            priority: moqt::priority_to_moq(self.header.priority),
            payload: moqt::encode_application_payload(
                self.header.sequence,
                self.header.timing.capture_timestamp_us,
                self.header.timing.encode_timestamp_us,
                self.header.timing.send_timestamp_us,
                self.header.timing.relay_ingest_timestamp_us,
                self.header.timing.relay_fanout_timestamp_us,
                self.header.duration_us,
                self.header.payload_kind,
                &self.payload,
            )?,
        })
    }

    pub fn from_subgroup(
        track: TrackName,
        subgroup: moqt::SubgroupObject,
    ) -> Result<Self, TransportError> {
        let application = moqt::decode_application_payload(&subgroup.payload)?;
        Ok(Self {
            header: MediaObjectHeader {
                track,
                group_id: subgroup.group_id,
                object_id: subgroup.object_id,
                sequence: application.sequence,
                timing: moqcast_core::MediaObjectTiming {
                    capture_timestamp_us: application.capture_timestamp_us,
                    encode_timestamp_us: application.encode_timestamp_us,
                    send_timestamp_us: application.send_timestamp_us,
                    relay_ingest_timestamp_us: application.relay_ingest_timestamp_us,
                    relay_fanout_timestamp_us: application.relay_fanout_timestamp_us,
                },
                duration_us: application.duration_us,
                priority: moqt::priority_from_moq(subgroup.priority),
                payload_kind: application.payload_kind,
            },
            payload: application.payload,
        })
    }

    pub fn to_object_datagram(
        &self,
        track_alias: u64,
    ) -> Result<moqt::ObjectDatagram, TransportError> {
        Ok(moqt::ObjectDatagram {
            track_alias,
            group_id: self.header.group_id,
            object_id: self.header.object_id,
            priority: moqt::priority_to_moq(self.header.priority),
            payload: moqt::encode_application_payload(
                self.header.sequence,
                self.header.timing.capture_timestamp_us,
                self.header.timing.encode_timestamp_us,
                self.header.timing.send_timestamp_us,
                self.header.timing.relay_ingest_timestamp_us,
                self.header.timing.relay_fanout_timestamp_us,
                self.header.duration_us,
                self.header.payload_kind,
                &self.payload,
            )?,
        })
    }

    pub fn from_object_datagram(
        track: TrackName,
        datagram: moqt::ObjectDatagram,
    ) -> Result<Self, TransportError> {
        Self::from_subgroup(
            track,
            moqt::SubgroupObject {
                track_alias: datagram.track_alias,
                group_id: datagram.group_id,
                object_id: datagram.object_id,
                priority: datagram.priority,
                payload: datagram.payload,
            },
        )
    }
}

impl EncodedFrame {
    pub fn encode_payload(&self) -> Result<Vec<u8>, TransportError> {
        moqt::encode_application_payload(
            self.sequence,
            self.capture_timestamp_us,
            self.encode_timestamp_us,
            self.send_timestamp_us,
            self.relay_ingest_timestamp_us,
            self.relay_fanout_timestamp_us,
            self.duration_us,
            self.payload_kind,
            &self.payload,
        )
    }

    pub fn from_subgroup(
        track: TrackName,
        priority: ObjectPriority,
        subgroup: moqt::SubgroupObject,
    ) -> Result<Self, TransportError> {
        let payload = moqt::decode_application_payload(&subgroup.payload)?;
        Ok(Self {
            track,
            group_id: subgroup.group_id,
            object_id: subgroup.object_id,
            sequence: payload.sequence,
            capture_timestamp_us: payload.capture_timestamp_us,
            encode_timestamp_us: payload.encode_timestamp_us,
            send_timestamp_us: payload.send_timestamp_us,
            relay_ingest_timestamp_us: payload.relay_ingest_timestamp_us,
            relay_fanout_timestamp_us: payload.relay_fanout_timestamp_us,
            duration_us: payload.duration_us,
            priority,
            payload_kind: payload.payload_kind,
            payload: payload.payload,
        })
    }
}

pub(crate) fn ensure_payload_len(len: usize) -> Result<(), TransportError> {
    if len > MAX_FRAME_LEN {
        return Err(TransportError::PayloadTooLarge(len));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encoded_frame_application_payload_round_trips() {
        let frame = EncodedFrame {
            track: TrackName("camera/main/video".into()),
            group_id: 7,
            object_id: 3,
            sequence: 99,
            capture_timestamp_us: 120_000,
            encode_timestamp_us: 123_000,
            send_timestamp_us: 124_000,
            relay_ingest_timestamp_us: 125_000,
            relay_fanout_timestamp_us: 126_000,
            duration_us: Some(33_333),
            priority: ObjectPriority::VideoKeyframe,
            payload_kind: PayloadKind::EncodedVideoChunk,
            payload: vec![1, 2, 3],
        };
        let object = moqt::SubgroupObject {
            track_alias: 2,
            group_id: frame.group_id,
            object_id: frame.object_id,
            priority: moqt::priority_to_moq(frame.priority),
            payload: frame.encode_payload().unwrap(),
        };
        assert_eq!(
            EncodedFrame::from_subgroup(frame.track.clone(), frame.priority, object).unwrap(),
            frame
        );
    }
}
