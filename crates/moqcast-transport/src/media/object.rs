//! Local application records and raw MOQT object construction.
use crate::{moqt, TransportError};
use moqcast_core::{MediaObjectHeader, MediaObjectTiming, ObjectPriority, PayloadKind, TrackName};
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MediaObject {
    pub header: MediaObjectHeader,
    pub payload: Vec<u8>,
}
impl MediaObject {
    /// Carries only raw application bytes; no private media envelope or timestamps.
    pub fn to_object(&self) -> moqt::Object {
        moqt::Object {
            group_id: self.header.group_id,
            object_id: self.header.object_id,
            subgroup_id: Some(self.header.object_id),
            priority: priority_to_moq(self.header.priority),
            status: moqt::ObjectStatus::Normal,
            properties: Vec::new(),
            payload: self.payload.clone(),
        }
    }
    /// Local application projection. Unavailable timing and duration remain absent/zero.
    pub fn from_object(track: TrackName, object: moqt::Object) -> Self {
        let priority = priority_from_moq(object.priority);
        Self {
            header: MediaObjectHeader {
                track,
                group_id: object.group_id,
                object_id: object.object_id,
                sequence: object.object_id,
                timing: MediaObjectTiming {
                    capture_timestamp_us: 0,
                    encode_timestamp_us: 0,
                    send_timestamp_us: 0,
                    relay_ingest_timestamp_us: 0,
                    relay_fanout_timestamp_us: 0,
                },
                duration_us: None,
                priority,
                payload_kind: if priority == ObjectPriority::Audio {
                    PayloadKind::EncodedAudioBatch
                } else {
                    PayloadKind::EncodedVideoChunk
                },
            },
            payload: object.payload,
        }
    }
    pub fn encode_subgroup(&self, alias: u64) -> Result<Vec<u8>, TransportError> {
        let object = self.to_object();
        let mut writer = moqt::SubgroupWriter::new(
            moqt::SubgroupHeader {
                track_alias: alias,
                group_id: object.group_id,
                subgroup_id: moqt::SubgroupIdMode::Explicit(object.object_id),
                priority: Some(object.priority),
                properties: false,
                end_of_group: false,
                first_object: false,
            },
            moqt::Limits::default(),
        )
        .map_err(|e| TransportError::Protocol(e.to_string()))?;
        let mut bytes = writer.header_bytes().to_vec();
        writer
            .write_object(&object, &mut bytes)
            .map_err(|e| TransportError::Protocol(e.to_string()))?;
        Ok(bytes)
    }
    pub fn encode_object_datagram(&self, alias: u64) -> Result<Vec<u8>, TransportError> {
        let mut object = self.to_object();
        object.subgroup_id = None;
        moqt::Datagram {
            track_alias: alias,
            object,
            priority: None,
            zero_object_id: false,
            end_of_group: false,
            status_present: false,
        }
        .encode(moqt::Limits::default())
        .map_err(|e| TransportError::Protocol(e.to_string()))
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
