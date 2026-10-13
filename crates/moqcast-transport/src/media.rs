//! Local application media records. No application payload wire encoding.
mod object;
pub use object::{
    priority_from_moq, priority_to_moq, MediaObject, LOC_TIMESTAMP_PROPERTY,
    MOQCAST_DURATION_PROPERTY, MOQCAST_ENCODE_TIMESTAMP_PROPERTY, MOQCAST_SEND_TIMESTAMP_PROPERTY,
};
