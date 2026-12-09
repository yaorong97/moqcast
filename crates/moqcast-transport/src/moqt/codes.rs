//! Code points used by the draft-23 codec and its endpoints.

/// Control message types (§9).
pub mod control_type {
    pub const SUBSCRIBE: u64 = 0x03;
    pub const SUBSCRIBE_OK: u64 = 0x04;
    pub const REQUEST_UPDATE: u64 = 0x02;
    pub const REQUEST_ERROR: u64 = 0x05;
    pub const REQUEST_OK: u64 = 0x07;
    pub const PUBLISH_DONE: u64 = 0x0b;
    pub const PUBLISH_STATE_NOTIFY: u64 = 0x22;
    pub const FETCH: u64 = 0x16;
    /// draft-23 uses REQUEST_OK for FETCH responses; 0x18 is reserved.
    pub const FETCH_OK: u64 = REQUEST_OK;
    pub const PUBLISH: u64 = 0x1d;
    pub const SETUP: u64 = 0x2f00;
    pub const GOAWAY: u64 = 0x10;
    pub const TRACK_STATUS: u64 = 0x0d;
    pub const PUBLISH_NAMESPACE: u64 = 0x06;
    pub const SUBSCRIBE_NAMESPACE: u64 = 0x50;
    pub const SUBSCRIBE_TRACKS: u64 = 0x51;
    pub const NAMESPACE: u64 = 0x08;
    pub const NAMESPACE_DONE: u64 = 0x0e;
    pub const PUBLISH_SKIPPED: u64 = 0x0f;
}

/// Message parameter types (§16.7).
pub mod parameter {
    pub const OBJECT_DELIVERY_TIMEOUT: u64 = 0x02;
    pub const AUTHORIZATION_TOKEN: u64 = 0x03;
    pub const RENDEZVOUS_TIMEOUT: u64 = 0x04;
    pub const SUBGROUP_DELIVERY_TIMEOUT: u64 = 0x06;
    pub const EXPIRES: u64 = 0x08;
    pub const LARGEST_OBJECT: u64 = 0x09;
    pub const FILL_TIMEOUT: u64 = 0x0a;
    pub const PAUSED: u64 = 0x11;
    pub const SUBSCRIBER_PRIORITY: u64 = 0x20;
    pub const LOCATION_FILTER: u64 = 0x21;
    pub const GROUP_ORDER: u64 = 0x22;
    pub const FILL_PARAMETERS: u64 = 0x23;
    pub const SUBGROUP_FILTER: u64 = 0x25;
    pub const OBJECTID_FILTER: u64 = 0x26;
    pub const PRIORITY_FILTER: u64 = 0x27;
    pub const OBJECT_PROPERTY_FILTER: u64 = 0x28;
    pub const TRACK_PROPERTY_FILTER: u64 = 0x29;
    pub const NEW_GROUP_REQUEST: u64 = 0x32;
    pub const TRACK_NAMESPACE_PREFIX: u64 = 0x34;
    pub const INCLUDE_PROPERTIES: u64 = 0x35;
    pub const SUBSCRIBE_TRACKS_ID: u64 = 0x36;

    pub fn is_range_filter(kind: u64) -> bool {
        matches!(
            kind,
            SUBGROUP_FILTER
                | OBJECTID_FILTER
                | PRIORITY_FILTER
                | OBJECT_PROPERTY_FILTER
                | TRACK_PROPERTY_FILTER
        )
    }
}

/// Track and object property types (§16.8).
pub mod property {
    pub const OBJECT_DELIVERY_TIMEOUT: u64 = 0x02;
    pub const MAX_CACHE_DURATION: u64 = 0x04;
    pub const SUBGROUP_DELIVERY_TIMEOUT: u64 = 0x06;
    pub const IMMUTABLE_PROPERTIES: u64 = 0x0b;
    pub const DEFAULT_PUBLISHER_PRIORITY: u64 = 0x0e;
    pub const DEFAULT_PUBLISHER_GROUP_ORDER: u64 = 0x22;
    pub const DYNAMIC_GROUPS: u64 = 0x30;

    /// Mandatory Track Properties (§16.10), excluding GREASE (§13).
    pub fn is_mandatory(kind: u64) -> bool {
        const MANDATORY: std::ops::RangeInclusive<u64> = 0x4000..=0x7fff;
        const GREASE_BASE: u64 = 0x9d;
        const GREASE_STEP: u64 = 0x7f;
        MANDATORY.contains(&kind) && !(kind - GREASE_BASE).is_multiple_of(GREASE_STEP)
    }
}

/// GROUP_ORDER parameter and DEFAULT_PUBLISHER_GROUP_ORDER property values (§9.19.8).
pub mod group_order {
    pub const ASCENDING: u8 = 1;
    pub const DESCENDING: u8 = 2;
}

/// Default priority values (§9.19.7 and §10.4).
pub mod priority {
    pub const DEFAULT_PUBLISHER: u8 = 128;
    pub const DEFAULT_SUBSCRIBER: u8 = 128;
}

/// Limits for draft-23 wire fields.
pub mod wire_limits {
    /// Track Namespace and Full Track Name (§8.7).
    pub const MAX_NAMESPACE_FIELDS: usize = 32;
    pub const MAX_FULL_TRACK_NAME_BYTES: usize = 4096;

    /// Default control message size limit (§9.1.8).
    pub const DEFAULT_CONTROL_MESSAGE_SIZE_LIMIT: usize = 65535;
    /// Smallest `MAX_CONTROL_MESSAGE_SIZE` a peer can advertise in SETUP (§9.1.8).
    pub const MIN_CONTROL_MESSAGE_SIZE_LIMIT: usize = 65535;

    /// Maximum length of a byte-string Key-Value-Pair value (§8.3).
    pub const MAX_PROPERTY_VALUE_BYTES: usize = u16::MAX as usize;
    /// Reason Phrase length (§8.5).
    pub const MAX_REASON_PHRASE_BYTES: usize = 1024;
    /// New Session URI length in GOAWAY (§9.2).
    pub const MAX_GOAWAY_URI_BYTES: usize = 8192;
}

/// Session termination error codes (§16.12.1).
pub mod session_error {
    pub const NO_ERROR: u32 = 0x00;
    pub const INTERNAL_ERROR: u32 = 0x01;
    pub const PROTOCOL_VIOLATION: u32 = 0x03;
    pub const INVALID_REQUEST_ID: u32 = 0x04;
    pub const DUPLICATE_TRACK_ALIAS: u32 = 0x05;
    pub const MALFORMED_OBJECT: u32 = 0x201;
    pub const MALFORMED_MESSAGE: u32 = 0x300;
    pub const INVALID_FIELD: u32 = 0x301;
    pub const INVALID_TRACK_NAMESPACE: u32 = 0x302;
    pub const UNEXPECTED_MESSAGE: u32 = 0x303;
    pub const INVALID_PARAMETER: u32 = 0x305;
    pub const DELTA_ENCODING_OVERFLOW: u32 = 0x400;
    pub const FIELD_LENGTH_EXCEEDED: u32 = 0x401;

    /// Existing client abort code. Draft-23 assigns this value to GOAWAY_TIMEOUT.
    pub const MOQCAST_SESSION_ABORT: u32 = 0x10;
}

/// REQUEST_ERROR codes (§16.12.2).
pub mod request_error {
    pub const INTERNAL_ERROR: u64 = 0x00;
    pub const UNAUTHORIZED: u64 = 0x01;
    pub const TIMEOUT: u64 = 0x02;
    pub const NOT_SUPPORTED: u64 = 0x03;
    pub const DOES_NOT_EXIST: u64 = 0x10;
    pub const INVALID_RANGE: u64 = 0x11;
    pub const REDIRECT: u64 = 0x34;
    pub const INVALID_FILTER: u64 = 0x36;

    /// Existing MoqCast rejection code for unsupported or invalid track properties.
    pub const MOQCAST_INVALID_TRACK_PROPERTIES: u64 = 0x14;
    /// Existing MoqCast rejection code for a duplicate publication or subscription.
    pub const MOQCAST_DUPLICATE_TRACK_REQUEST: u64 = 0x19;
}

/// PUBLISH_DONE status codes (§16.12.3).
pub mod publish_done {
    pub const TRACK_ENDED: u64 = 0x02;
}

/// Stream reset and stop-sending error codes (§16.12.4).
pub mod stream_error {
    pub const INTERNAL_ERROR: u32 = 0x00;
    pub const CANCELLED: u32 = 0x01;
    pub const DELIVERY_TIMEOUT: u32 = 0x02;
    pub const EXCESSIVE_LOAD: u32 = 0x09;

    /// Existing MoqCast reset code for an abandoned publisher stream.
    pub const MOQCAST_ABANDONED_STREAM: u32 = 0x4d43;
}

/// FETCH stream type (§11.4.1).
pub const FETCH_STREAM_TYPE: u64 = 0x05;

/// Unidirectional padding stream type (§11.5.1).
pub const PADDING_STREAM_TYPE: u64 = 0x132b3e28;

/// SETUP option types (§16.4).
pub mod setup_option {
    pub const PATH: u64 = 0x01;
    pub const MAX_AUTH_TOKEN_CACHE_SIZE: u64 = 0x04;
    pub const AUTHORITY: u64 = 0x05;
    pub const MAX_FILTER_RANGES: u64 = 0x06;
    pub const MOQT_IMPLEMENTATION: u64 = 0x07;
    pub const MAX_REQUEST_UPDATES: u64 = 0x08;
    pub const MAX_CONTROL_MESSAGE_SIZE: u64 = 0x09;
}

/// REQUEST_ERROR detail types (§16.11).
pub mod error_detail {
    pub const REDIRECT: u64 = 0x01;
}

/// SUBGROUP_HEADER type bits (§11.3.1).
pub mod subgroup_type {
    pub const HEADER: u64 = 0x10;
    pub const PROPERTIES: u64 = 0x01;
    pub const ID_ZERO: u64 = 0x00;
    pub const ID_FIRST_OBJECT: u64 = 0x02;
    pub const ID_EXPLICIT: u64 = 0x04;
    pub const ID_MASK: u64 = ID_FIRST_OBJECT | ID_EXPLICIT;
    pub const END_OF_GROUP: u64 = 0x08;
    pub const OMIT_PRIORITY: u64 = 0x20;
    pub const FIRST_OBJECT: u64 = 0x40;
    pub const TYPE_MASK: u64 =
        HEADER | PROPERTIES | ID_MASK | END_OF_GROUP | OMIT_PRIORITY | FIRST_OBJECT;
}

/// FETCH object flags and end indicators (§11.4.1.1 and §11.4.2).
pub mod fetch_flags {
    pub const SUBGROUP_ZERO: u64 = 0x00;
    pub const SUBGROUP_PREVIOUS: u64 = 0x01;
    pub const SUBGROUP_INCREMENT: u64 = 0x02;
    pub const SUBGROUP_EXPLICIT: u64 = 0x03;
    pub const SUBGROUP_MASK: u64 = SUBGROUP_EXPLICIT;
    pub const OBJECT_DELTA: u64 = 0x04;
    pub const GROUP_DELTA: u64 = 0x08;
    pub const LOCATION: u64 = GROUP_DELTA | OBJECT_DELTA;
    pub const PRIORITY: u64 = 0x10;
    pub const PROPERTIES: u64 = 0x20;
    pub const NO_SUBGROUP: u64 = 0x40;
    pub const END_OF_GROUP: u64 = 0x80;
    pub const END_OF_TRACK: u64 = 0x81;
    pub const RANGE_NON_EXISTENT: u64 = 0x8c;
    pub const RANGE_UNKNOWN: u64 = 0x10c;
    pub const RANGE_TIMED_OUT: u64 = 0x20c;
    pub const RANGE_GONE: u64 = 0x40c;
}

/// OBJECT_DATAGRAM type bits (§11.2.1).
pub mod datagram_type {
    pub const PROPERTIES: u64 = 0x01;
    pub const END_OF_GROUP: u64 = 0x02;
    pub const ZERO_OBJECT_ID: u64 = 0x04;
    pub const OMIT_PRIORITY: u64 = 0x08;
    pub const STATUS: u64 = 0x20;
    pub const TYPE_MASK: u64 = PROPERTIES | END_OF_GROUP | ZERO_OBJECT_ID | OMIT_PRIORITY | STATUS;
    pub const CONFLICTING_FLAGS: u64 = END_OF_GROUP | STATUS;
}

/// LOCATION_FILTER subtypes (§9.19.9).
pub mod location_filter_type {
    pub const NO_LOCATION_FILTER: u64 = 0;
    pub const RELATIVE_START: u64 = 1;
    pub const ABSOLUTE_START: u64 = 2;
    pub const GROUP_RANGE: u64 = 3;
    pub const ABSOLUTE_RANGE: u64 = 4;
    pub const NEXT_OBJECT: u64 = 5;
}
