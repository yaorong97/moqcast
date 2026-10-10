//! Application media objects and their mapping to opaque MOQT objects.

use super::{decode_application_payload, encode_application_payload};
use crate::{moqt, TransportError};
use moqcast_core::{MediaObjectHeader, ObjectPriority, PayloadKind, TrackName};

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
    /// Encodes directly into the final wire buffer, copying codec bytes only once.
    pub fn encode_subgroup(&self, track_alias: u64) -> Result<Vec<u8>, TransportError> {
        let len = super::payload::application_payload_len(self.payload.len())?;
        let mut output = Vec::with_capacity(41 + len);
        moqt::append_subgroup_header(
            &mut output,
            track_alias,
            self.header.group_id,
            self.header.object_id,
            priority_to_moq(self.header.priority),
            len,
        )?;
        self.append_payload(&mut output, self.header.timing.relay_fanout_timestamp_us)?;
        Ok(output)
    }

    /// Encodes directly into the final datagram buffer.
    pub fn encode_object_datagram(&self, track_alias: u64) -> Result<Vec<u8>, TransportError> {
        let len = super::payload::application_payload_len(self.payload.len())?;
        let mut output = Vec::with_capacity(33 + len);
        moqt::append_object_datagram_header(
            &mut output,
            track_alias,
            self.header.group_id,
            self.header.object_id,
            priority_to_moq(self.header.priority),
        )?;
        self.append_payload(&mut output, self.header.timing.relay_fanout_timestamp_us)?;
        Ok(output)
    }

    /// Appends a FETCH object with updated fanout timing without cloning its payload.
    pub fn append_fetch_object(
        &self,
        output: &mut Vec<u8>,
        fanout_timestamp_us: u64,
    ) -> Result<(), TransportError> {
        let len = super::payload::application_payload_len(self.payload.len())?;
        output.reserve(41 + len);
        moqt::append_fetch_object_header(
            output,
            self.header.group_id,
            self.header.object_id,
            priority_to_moq(self.header.priority),
            len,
        )?;
        self.append_payload(output, fanout_timestamp_us)
    }

    fn append_payload(
        &self,
        output: &mut Vec<u8>,
        fanout_timestamp_us: u64,
    ) -> Result<(), TransportError> {
        let timing = &self.header.timing;
        super::payload::append_application_payload(
            output,
            self.header.sequence,
            timing.capture_timestamp_us,
            timing.encode_timestamp_us,
            timing.send_timestamp_us,
            timing.relay_ingest_timestamp_us,
            fanout_timestamp_us,
            self.header.duration_us,
            self.header.payload_kind,
            &self.payload,
        )
    }

    pub fn to_subgroup(&self, track_alias: u64) -> Result<moqt::SubgroupObject, TransportError> {
        Ok(moqt::SubgroupObject {
            track_alias,
            group_id: self.header.group_id,
            object_id: self.header.object_id,
            priority: priority_to_moq(self.header.priority),
            payload: encode_application_payload(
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
        Self::from_subgroup_ref(
            track,
            moqt::SubgroupObjectRef {
                track_alias: subgroup.track_alias,
                group_id: subgroup.group_id,
                object_id: subgroup.object_id,
                priority: subgroup.priority,
                payload: &subgroup.payload,
            },
        )
    }

    /// Decodes directly from the stream buffer, allocating codec bytes once.
    pub fn from_subgroup_ref(
        track: TrackName,
        subgroup: moqt::SubgroupObjectRef<'_>,
    ) -> Result<Self, TransportError> {
        let application = decode_application_payload(subgroup.payload)?;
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
                priority: priority_from_moq(subgroup.priority),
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
            priority: priority_to_moq(self.header.priority),
            payload: encode_application_payload(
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
        encode_application_payload(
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
        let payload = decode_application_payload(&subgroup.payload)?;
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
