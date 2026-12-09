use moqcast_transport::{media, moqt};
use serde_json::{json, Map, Value};

// Encode wire integers as decimal strings so JSON.parse preserves their full precision.
macro_rules! wire_values {
    ($($module:ident)::+; $($name:ident),+ $(,)?) => {{
        use $($module)::+::{ $($name),+ };
        [ $((stringify!($name).into(), Value::String($name.to_string()))),+ ]
            .into_iter().collect::<Map<String, Value>>()
    }};
}

macro_rules! number_values {
    ($($module:ident)::+; $($name:ident),+ $(,)?) => {{
        use $($module)::+::{ $($name),+ };
        [ $((stringify!($name).into(), Value::from($name))),+ ]
            .into_iter().collect::<Map<String, Value>>()
    }};
}

pub fn export() -> Value {
    json!({
        "controlType": wire_values!(moqt::protocol;
            SETUP, GOAWAY, SUBSCRIBE, SUBSCRIBE_OK, PUBLISH, PUBLISH_DONE, FETCH,
            PUBLISH_STATE_NOTIFY, TRACK_STATUS, PUBLISH_NAMESPACE, SUBSCRIBE_NAMESPACE,
            SUBSCRIBE_TRACKS, NAMESPACE, NAMESPACE_DONE, PUBLISH_SKIPPED, REQUEST_UPDATE,
            REQUEST_OK, REQUEST_ERROR,
        ),
        "parameter": wire_values!(moqt::parameter;
            OBJECT_DELIVERY_TIMEOUT, AUTHORIZATION_TOKEN, RENDEZVOUS_TIMEOUT,
            SUBGROUP_DELIVERY_TIMEOUT, EXPIRES, LARGEST_OBJECT, FILL_TIMEOUT, PAUSED,
            SUBSCRIBER_PRIORITY, LOCATION_FILTER, GROUP_ORDER, FILL_PARAMETERS, SUBGROUP_FILTER,
            OBJECTID_FILTER, PRIORITY_FILTER, OBJECT_PROPERTY_FILTER, TRACK_PROPERTY_FILTER,
            NEW_GROUP_REQUEST, TRACK_NAMESPACE_PREFIX, INCLUDE_PROPERTIES, SUBSCRIBE_TRACKS_ID,
        ),
        "property": wire_values!(moqt::property;
            OBJECT_DELIVERY_TIMEOUT, MAX_CACHE_DURATION, SUBGROUP_DELIVERY_TIMEOUT,
            IMMUTABLE_PROPERTIES, DEFAULT_PUBLISHER_PRIORITY, DEFAULT_PUBLISHER_GROUP_ORDER,
            DYNAMIC_GROUPS,
        ),
        "mediaProperty": wire_values!(media;
            LOC_TIMESTAMP_PROPERTY, MOQCAST_DURATION_PROPERTY, MOQCAST_ENCODE_TIMESTAMP_PROPERTY,
            MOQCAST_SEND_TIMESTAMP_PROPERTY,
        ),
        "mediaCacheDurationMs": wire_values!(media::cache_duration_ms;
            AUDIO, VIDEO_DELTA, DEFAULT,
        ),
        "mediaObjectPriority": number_values!(media::object_priority;
            AUDIO, VIDEO_KEYFRAME, METADATA, VIDEO_DELTA, AUDIO_MAX, VIDEO_KEYFRAME_MAX, METADATA_MAX,
        ),
        "groupOrder": number_values!(moqt::group_order; ASCENDING, DESCENDING),
        "priority": number_values!(moqt::priority; DEFAULT_PUBLISHER, DEFAULT_SUBSCRIBER),
        "wireLimits": number_values!(moqt::wire_limits;
            MAX_NAMESPACE_FIELDS, MAX_FULL_TRACK_NAME_BYTES, DEFAULT_CONTROL_MESSAGE_SIZE_LIMIT,
            MIN_CONTROL_MESSAGE_SIZE_LIMIT, MAX_PROPERTY_VALUE_BYTES, MAX_REASON_PHRASE_BYTES,
            MAX_GOAWAY_URI_BYTES,
        ),
        "setupOption": wire_values!(moqt::setup_option;
            PATH, MAX_AUTH_TOKEN_CACHE_SIZE, AUTHORITY, MAX_FILTER_RANGES, MOQT_IMPLEMENTATION,
            MAX_REQUEST_UPDATES, MAX_CONTROL_MESSAGE_SIZE,
        ),
        "publishDone": wire_values!(moqt::publish_done; TRACK_ENDED),
        "requestError": wire_values!(moqt::request_error;
            INTERNAL_ERROR, UNAUTHORIZED, TIMEOUT, NOT_SUPPORTED, DOES_NOT_EXIST, INVALID_RANGE,
            REDIRECT, INVALID_FILTER, MOQCAST_INVALID_TRACK_PROPERTIES, MOQCAST_DUPLICATE_TRACK_REQUEST,
        ),
        "errorDetail": wire_values!(moqt::error_detail; REDIRECT),
        "streamError": number_values!(moqt::stream_error;
            INTERNAL_ERROR, CANCELLED, DELIVERY_TIMEOUT, EXCESSIVE_LOAD, MOQCAST_ABANDONED_STREAM,
        ),
        "streamType": wire_values!(moqt; FETCH_STREAM_TYPE, PADDING_STREAM_TYPE),
        "locationFilterType": wire_values!(moqt::location_filter_type;
            NO_LOCATION_FILTER, RELATIVE_START, ABSOLUTE_START, GROUP_RANGE, ABSOLUTE_RANGE, NEXT_OBJECT,
        ),
        "subgroupType": number_values!(moqt::subgroup_type;
            HEADER, PROPERTIES, ID_ZERO, ID_FIRST_OBJECT, ID_EXPLICIT, ID_MASK, END_OF_GROUP,
            OMIT_PRIORITY, FIRST_OBJECT, TYPE_MASK,
        ),
        "datagramType": number_values!(moqt::datagram_type;
            PROPERTIES, END_OF_GROUP, ZERO_OBJECT_ID, OMIT_PRIORITY, STATUS, TYPE_MASK,
            CONFLICTING_FLAGS,
        ),
        "fetchFlags": wire_values!(moqt::fetch_flags;
            SUBGROUP_ZERO, SUBGROUP_PREVIOUS, SUBGROUP_INCREMENT, SUBGROUP_EXPLICIT, SUBGROUP_MASK,
            OBJECT_DELTA, GROUP_DELTA, LOCATION, PRIORITY, PROPERTIES, NO_SUBGROUP, END_OF_GROUP,
            END_OF_TRACK, RANGE_NON_EXISTENT, RANGE_UNKNOWN, RANGE_TIMED_OUT, RANGE_GONE,
        ),
        "objectStatus": {
            "NORMAL": moqt::ObjectStatus::Normal.value(),
            "END_OF_GROUP": moqt::ObjectStatus::EndOfGroup.value(),
            "END_OF_TRACK": moqt::ObjectStatus::EndOfTrack.value(),
        },
    })
}
