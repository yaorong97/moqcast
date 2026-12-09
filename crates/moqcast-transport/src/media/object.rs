//! Local application records and raw MOQT object construction.
//!
//! MoqCast media profile: MOQT draft-23 objects carrying LOC-05 and
//! MoqCast-private Object Properties (docs/protocol/moqt-profile.md).
use super::{cache_duration_ms, object_priority};
use crate::{moqt, TransportError};
use moqcast_core::{MediaObjectHeader, MediaObjectTiming, ObjectPriority, PayloadKind, TrackName};

/// LOC Timestamp (draft-ietf-moq-loc-05 §2.3.1.1). Without a Timescale
/// property the value is wall-clock microseconds since the Unix epoch.
/// LOC-05 TIMESTAMP, also registered as 0x10 in MOQT draft-23.
pub const LOC_TIMESTAMP_PROPERTY: u64 = 0x10;
/// MoqCast application properties in the draft-23 §2.5 range reserved for
/// application use. Relays forward them unchanged without interpreting them.
pub const MOQCAST_DURATION_PROPERTY: u64 = 0x3800;
pub const MOQCAST_ENCODE_TIMESTAMP_PROPERTY: u64 = 0x3802;
pub const MOQCAST_SEND_TIMESTAMP_PROPERTY: u64 = 0x3804;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MediaObject {
    pub header: MediaObjectHeader,
    pub payload: Vec<u8>,
}
impl MediaObject {
    /// Carries raw application bytes; media timing travels as Object Properties.
    pub fn to_object(&self) -> moqt::Object {
        moqt::Object {
            group_id: self.header.group_id,
            object_id: self.header.object_id,
            subgroup_id: Some(self.header.object_id),
            priority: priority_to_moq(self.header.priority),
            status: moqt::ObjectStatus::Normal,
            properties: media_properties(&self.header),
            payload: self.payload.clone().into(),
        }
    }

    /// Local application projection. Relay timing is not carried on the wire
    /// and stays zero; absent media properties decode as zero/None.
    pub fn from_object(track: TrackName, object: moqt::Object) -> Self {
        let priority = priority_from_moq(object.priority);
        let property = |kind| property_varint(&object.properties, kind);
        Self {
            header: MediaObjectHeader {
                track,
                group_id: object.group_id,
                object_id: object.object_id,
                timing: MediaObjectTiming {
                    capture_timestamp_us: property(LOC_TIMESTAMP_PROPERTY).unwrap_or(0),
                    encode_timestamp_us: property(MOQCAST_ENCODE_TIMESTAMP_PROPERTY).unwrap_or(0),
                    send_timestamp_us: property(MOQCAST_SEND_TIMESTAMP_PROPERTY).unwrap_or(0),
                    relay_ingest_timestamp_us: 0,
                    relay_fanout_timestamp_us: 0,
                },
                duration_us: property(MOQCAST_DURATION_PROPERTY),
                priority,
                payload_kind: if priority == ObjectPriority::Audio {
                    PayloadKind::EncodedAudioBatch
                } else {
                    PayloadKind::EncodedVideoChunk
                },
            },
            payload: object.payload.into(),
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
                properties: !object.properties.is_empty(),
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
        // Forward the MOQT priority byte. Omitting it makes the receiver
        // default to 128, which decodes as `VideoDelta` and would silently
        // re-classify audio batches sent over a datagram.
        let priority = object.priority;
        moqt::Datagram {
            track_alias: alias,
            object,
            priority: Some(priority),
            zero_object_id: false,
            end_of_group: false,
            status_present: false,
        }
        .encode(moqt::Limits::default())
        .map_err(|e| TransportError::Protocol(e.to_string()))
    }
}
/// Properties are emitted in ascending type order as Key-Value-Pair delta
/// encoding requires; zero timestamps mean "unknown" and are omitted.
fn media_properties(header: &MediaObjectHeader) -> Vec<moqt::Property> {
    let timing = header.timing;
    [
        // The relay uses this value as the media object's lifetime in milliseconds.
        (
            moqt::property::MAX_CACHE_DURATION,
            Some(match header.priority {
                ObjectPriority::Audio => cache_duration_ms::AUDIO,
                ObjectPriority::VideoDelta => cache_duration_ms::VIDEO_DELTA,
                _ => cache_duration_ms::DEFAULT,
            }),
        ),
        (LOC_TIMESTAMP_PROPERTY, nonzero(timing.capture_timestamp_us)),
        (MOQCAST_DURATION_PROPERTY, header.duration_us),
        (
            MOQCAST_ENCODE_TIMESTAMP_PROPERTY,
            nonzero(timing.encode_timestamp_us),
        ),
        (
            MOQCAST_SEND_TIMESTAMP_PROPERTY,
            nonzero(timing.send_timestamp_us),
        ),
    ]
    .into_iter()
    .filter_map(|(kind, value)| {
        value.map(|value| moqt::Property {
            kind,
            value: moqt::PropertyValue::VarInt(value),
        })
    })
    .collect()
}

fn nonzero(value: u64) -> Option<u64> {
    (value > 0).then_some(value)
}

fn property_varint(properties: &[moqt::Property], kind: u64) -> Option<u64> {
    properties
        .iter()
        .find(|property| property.kind == kind)
        .and_then(|property| match property.value {
            moqt::PropertyValue::VarInt(value) => Some(value),
            moqt::PropertyValue::Bytes(_) => None,
        })
}

pub fn priority_to_moq(priority: ObjectPriority) -> u8 {
    match priority {
        ObjectPriority::Audio => object_priority::AUDIO,
        ObjectPriority::VideoKeyframe => object_priority::VIDEO_KEYFRAME,
        ObjectPriority::VideoDelta => object_priority::VIDEO_DELTA,
        ObjectPriority::Metadata => object_priority::METADATA,
    }
}

pub fn priority_from_moq(priority: u8) -> ObjectPriority {
    if priority <= object_priority::AUDIO_MAX {
        ObjectPriority::Audio
    } else if priority <= object_priority::VIDEO_KEYFRAME_MAX {
        ObjectPriority::VideoKeyframe
    } else if priority <= object_priority::METADATA_MAX {
        ObjectPriority::Metadata
    } else {
        ObjectPriority::VideoDelta
    }
}
