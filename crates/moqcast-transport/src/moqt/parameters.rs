//! MOQT draft-23 message parameters, location filters, and namespace wire helpers (§9.2).
use super::codes::control_type::*;
use super::wire::Cursor;
use super::{
    encode_varint, group_order, location_filter_type, parameter, wire_limits, Error, Location,
    Namespace, Result,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Parameter {
    pub kind: u64,
    pub value: ParameterValue,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParameterValue {
    VarInt(u64),
    Uint8(u8),
    Location(Location),
    Bytes(Vec<u8>),
    Namespace(Namespace),
    LocationFilter(LocationFilter),
    Parameters(Vec<Parameter>),
}

/// draft-23 §9.19.9, encoded directly after the parameter type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LocationFilter {
    None,
    RelativeStart(u64),
    AbsoluteStart(Location),
    GroupRange {
        start: Location,
        end_group_delta: u64,
    },
    AbsoluteRange {
        start: Location,
        end_group_delta: u64,
        end_object: u64,
    },
    NextObject,
}

impl LocationFilter {
    pub fn resolve(
        &self,
        largest: Option<Location>,
        fetch: bool,
    ) -> Result<(Location, Option<Location>)> {
        let (start, end) = match self {
            Self::None => (Location::default(), None),
            Self::RelativeStart(n) if !fetch => (
                Location {
                    group_id: largest
                        .map(|l| {
                            (u128::from(l.group_id) + 1)
                                .saturating_sub(u128::from(*n))
                                .min(u128::from(u64::MAX)) as u64
                        })
                        .unwrap_or(0),
                    object_id: 0,
                },
                None,
            ),
            Self::NextObject if !fetch => (
                match largest {
                    Some(l) => Location {
                        object_id: l
                            .object_id
                            .checked_add(1)
                            .ok_or(Error::DeltaOverflow("next object overflow"))?,
                        ..l
                    },
                    None => Location::default(),
                },
                None,
            ),
            Self::RelativeStart(_) | Self::NextObject => {
                return Err(Error::Protocol("relative fetch filter"))
            }
            Self::AbsoluteStart(start) => (*start, None),
            Self::GroupRange {
                start,
                end_group_delta,
            } => (
                *start,
                Some(Location {
                    group_id: start
                        .group_id
                        .checked_add(*end_group_delta)
                        .ok_or(Error::DeltaOverflow("filter overflow"))?,
                    object_id: u64::MAX,
                }),
            ),
            Self::AbsoluteRange {
                start,
                end_group_delta,
                end_object,
            } => (
                *start,
                Some(Location {
                    group_id: start
                        .group_id
                        .checked_add(*end_group_delta)
                        .ok_or(Error::DeltaOverflow("filter overflow"))?,
                    object_id: *end_object,
                }),
            ),
        };
        if end.is_some_and(|e| e < start) {
            return Err(Error::Protocol("invalid fetch range"));
        }
        Ok((start, end))
    }
}

fn write_filter(f: &LocationFilter, out: &mut Vec<u8>) {
    match f {
        LocationFilter::None => encode_varint(location_filter_type::NO_LOCATION_FILTER, out),
        LocationFilter::RelativeStart(n) => {
            encode_varint(location_filter_type::RELATIVE_START, out);
            encode_varint(*n, out);
        }
        LocationFilter::AbsoluteStart(l) => {
            encode_varint(location_filter_type::ABSOLUTE_START, out);
            location(*l, out);
        }
        LocationFilter::GroupRange {
            start,
            end_group_delta,
        } => {
            encode_varint(location_filter_type::GROUP_RANGE, out);
            location(*start, out);
            encode_varint(*end_group_delta, out);
        }
        LocationFilter::AbsoluteRange {
            start,
            end_group_delta,
            end_object,
        } => {
            encode_varint(location_filter_type::ABSOLUTE_RANGE, out);
            location(*start, out);
            encode_varint(*end_group_delta, out);
            encode_varint(*end_object, out);
        }
        LocationFilter::NextObject => encode_varint(location_filter_type::NEXT_OBJECT, out),
    }
}

fn read_filter(c: &mut Cursor<'_>) -> Result<LocationFilter> {
    let filter = match c.int()? {
        location_filter_type::NO_LOCATION_FILTER => LocationFilter::None,
        location_filter_type::RELATIVE_START => LocationFilter::RelativeStart(c.int()?),
        location_filter_type::ABSOLUTE_START => LocationFilter::AbsoluteStart(take_location(c)?),
        location_filter_type::GROUP_RANGE => LocationFilter::GroupRange {
            start: take_location(c)?,
            end_group_delta: c.int()?,
        },
        location_filter_type::ABSOLUTE_RANGE => LocationFilter::AbsoluteRange {
            start: take_location(c)?,
            end_group_delta: c.int()?,
            end_object: c.int()?,
        },
        location_filter_type::NEXT_OBJECT => LocationFilter::NextObject,
        _ => return Err(Error::InvalidParameter("invalid location filter type")),
    };
    if let Err(error @ Error::DeltaOverflow(_)) = filter.resolve(None, false) {
        return Err(error);
    }
    Ok(filter)
}

/// Business authorization adapter, not a constraint on generic MOQT namespace syntax.
pub fn business_namespace(namespace: &moqcast_core::Namespace) -> Namespace {
    [
        b"tenant".as_slice(),
        namespace.tenant_id.as_bytes(),
        b"room",
        namespace.room_id.0.as_bytes(),
        b"publisher",
        namespace.publisher_id.0.as_bytes(),
    ]
    .into_iter()
    .map(<[u8]>::to_vec)
    .collect()
}

pub(crate) fn bytes(value: &[u8], out: &mut Vec<u8>) {
    encode_varint(value.len() as u64, out);
    out.extend_from_slice(value)
}

pub(crate) fn take_bytes(c: &mut Cursor<'_>) -> Result<Vec<u8>> {
    let n = c.size(wire_limits::DEFAULT_CONTROL_MESSAGE_SIZE_LIMIT)?;
    Ok(c.take(n)?.to_vec())
}

pub(crate) fn namespace(value: &Namespace, out: &mut Vec<u8>) -> Result<()> {
    if value.len() > wire_limits::MAX_NAMESPACE_FIELDS {
        return Err(Error::InvalidNamespace("namespace exceeds 32 components"));
    }
    validate_namespace(value)?;
    encode_varint(value.len() as u64, out);
    for v in value {
        bytes(v, out)
    }
    Ok(())
}

pub(crate) fn take_namespace(c: &mut Cursor<'_>) -> Result<Namespace> {
    let n = c.size(wire_limits::MAX_NAMESPACE_FIELDS)?;
    let fields: Namespace = (0..n).map(|_| take_bytes(c)).collect::<Result<_>>()?;
    validate_namespace(&fields)?;
    Ok(fields)
}

fn validate_namespace(namespace: &Namespace) -> Result<()> {
    if namespace.iter().any(Vec::is_empty) {
        return Err(Error::InvalidNamespace("empty namespace field"));
    }
    if namespace.iter().map(Vec::len).sum::<usize>() > wire_limits::MAX_FULL_TRACK_NAME_BYTES {
        return Err(Error::Limit("full track name exceeds 4096 bytes"));
    }
    Ok(())
}

pub(crate) fn validate_name(namespace: &Namespace, track: &[u8]) -> Result<()> {
    validate_namespace(namespace)?;
    if track.is_empty() {
        return Err(Error::InvalidField("empty track name"));
    }
    if namespace.iter().map(Vec::len).sum::<usize>() + track.len()
        > wire_limits::MAX_FULL_TRACK_NAME_BYTES
    {
        return Err(Error::Limit("full track name exceeds 4096 bytes"));
    }
    Ok(())
}

pub(crate) fn location(value: Location, out: &mut Vec<u8>) {
    encode_varint(value.group_id, out);
    encode_varint(value.object_id, out)
}

pub(crate) fn take_location(c: &mut Cursor<'_>) -> Result<Location> {
    Ok(Location {
        group_id: c.int()?,
        object_id: c.int()?,
    })
}

const FILL_SCOPE: u64 = u64::MAX;

fn scope(kind: u64, message: u64) -> bool {
    match kind {
        parameter::AUTHORIZATION_TOKEN => matches!(
            message,
            PUBLISH
                | SUBSCRIBE
                | FETCH
                | REQUEST_UPDATE
                | PUBLISH_NAMESPACE
                | TRACK_STATUS
                | SUBSCRIBE_NAMESPACE
                | SUBSCRIBE_TRACKS
        ),
        parameter::OBJECT_DELIVERY_TIMEOUT
        | parameter::SUBGROUP_DELIVERY_TIMEOUT
        | parameter::PAUSED
        | parameter::SUBSCRIBER_PRIORITY => {
            matches!(
                message,
                PUBLISH | SUBSCRIBE | REQUEST_UPDATE | SUBSCRIBE_TRACKS
            ) || kind == parameter::PAUSED && message == PUBLISH_STATE_NOTIFY
                || kind == parameter::SUBSCRIBER_PRIORITY && matches!(message, FETCH | FILL_SCOPE)
        }
        parameter::RENDEZVOUS_TIMEOUT => message == SUBSCRIBE,
        parameter::EXPIRES => matches!(message, PUBLISH | SUBSCRIBE_OK | REQUEST_OK),
        parameter::LARGEST_OBJECT => matches!(
            message,
            PUBLISH | SUBSCRIBE_OK | REQUEST_OK | PUBLISH_STATE_NOTIFY
        ),
        parameter::FILL_TIMEOUT => matches!(message, FETCH | FILL_SCOPE),
        parameter::LOCATION_FILTER => matches!(
            message,
            PUBLISH
                | SUBSCRIBE
                | FETCH
                | REQUEST_UPDATE
                | SUBSCRIBE_TRACKS
                | PUBLISH_STATE_NOTIFY
                | FILL_SCOPE
        ),
        parameter::GROUP_ORDER => matches!(
            message,
            PUBLISH | SUBSCRIBE | FETCH | SUBSCRIBE_TRACKS | FILL_SCOPE
        ),
        parameter::FILL_PARAMETERS => matches!(
            message,
            PUBLISH | SUBSCRIBE | REQUEST_UPDATE | SUBSCRIBE_TRACKS
        ),
        parameter::SUBGROUP_FILTER
        | parameter::OBJECTID_FILTER
        | parameter::PRIORITY_FILTER
        | parameter::OBJECT_PROPERTY_FILTER => matches!(
            message,
            SUBSCRIBE | FETCH | REQUEST_UPDATE | SUBSCRIBE_TRACKS | FILL_SCOPE
        ),
        parameter::TRACK_PROPERTY_FILTER => {
            matches!(message, FETCH | REQUEST_UPDATE | SUBSCRIBE_TRACKS)
        }
        parameter::NEW_GROUP_REQUEST => {
            matches!(message, SUBSCRIBE | REQUEST_UPDATE | SUBSCRIBE_TRACKS)
        }
        parameter::TRACK_NAMESPACE_PREFIX => message == REQUEST_UPDATE,
        parameter::INCLUDE_PROPERTIES => {
            matches!(message, SUBSCRIBE | FETCH | TRACK_STATUS | SUBSCRIBE_TRACKS)
        }
        parameter::SUBSCRIBE_TRACKS_ID => message == PUBLISH,
        _ => false,
    }
}

pub(crate) fn parameters(values: &[Parameter], message: u64, out: &mut Vec<u8>) -> Result<()> {
    encode_varint(values.len() as u64, out);
    let mut previous = 0;
    for (i, p) in values.iter().enumerate() {
        if !scope(p.kind, message) {
            return Err(Error::InvalidParameter("parameter scope"));
        }
        let delta = p
            .kind
            .checked_sub(previous)
            .ok_or(Error::InvalidParameter("parameters not ascending"))?;
        if i > 0
            && delta == 0
            && !(p.kind == parameter::AUTHORIZATION_TOKEN || parameter::is_range_filter(p.kind))
        {
            return Err(Error::InvalidParameter("duplicate parameter"));
        }
        encode_varint(delta, out);
        match (p.kind, &p.value) {
            (
                parameter::OBJECT_DELIVERY_TIMEOUT
                | parameter::RENDEZVOUS_TIMEOUT
                | parameter::SUBGROUP_DELIVERY_TIMEOUT
                | parameter::EXPIRES
                | parameter::FILL_TIMEOUT
                | parameter::NEW_GROUP_REQUEST
                | parameter::SUBSCRIBE_TRACKS_ID,
                ParameterValue::VarInt(v),
            ) => encode_varint(*v, out),
            (
                parameter::PAUSED
                | parameter::SUBSCRIBER_PRIORITY
                | parameter::GROUP_ORDER
                | parameter::INCLUDE_PROPERTIES,
                ParameterValue::Uint8(v),
            ) => {
                if matches!(p.kind, parameter::PAUSED | parameter::INCLUDE_PROPERTIES) && *v > 1
                    || p.kind == parameter::GROUP_ORDER
                        && !matches!(*v, group_order::ASCENDING | group_order::DESCENDING)
                {
                    return Err(Error::InvalidParameter("invalid parameter value"));
                }
                out.push(*v)
            }
            (parameter::LARGEST_OBJECT, ParameterValue::Location(v)) => location(*v, out),
            (kind, ParameterValue::Bytes(v))
                if kind == parameter::AUTHORIZATION_TOKEN || parameter::is_range_filter(kind) =>
            {
                bytes(v, out)
            }
            (parameter::LOCATION_FILTER, ParameterValue::LocationFilter(f)) => {
                f.resolve(None, false)?;
                write_filter(f, out);
            }
            (parameter::FILL_PARAMETERS, ParameterValue::Parameters(p)) => {
                if p.iter().any(|v| v.kind == parameter::FILL_PARAMETERS) {
                    return Err(Error::InvalidParameter("nested fill"));
                }
                parameters(p, FILL_SCOPE, out)?;
            }
            (parameter::TRACK_NAMESPACE_PREFIX, ParameterValue::Namespace(v)) => namespace(v, out)?,
            _ => return Err(Error::InvalidParameter("parameter value encoding")),
        }
        previous = p.kind;
    }
    Ok(())
}

pub(crate) fn take_parameters(c: &mut Cursor<'_>, message: u64) -> Result<Vec<Parameter>> {
    let n = c.size(4096)?;
    let mut out = Vec::new();
    let mut previous = 0u64;
    for i in 0..n {
        let delta = c.int()?;
        let kind = previous
            .checked_add(delta)
            .ok_or(Error::DeltaOverflow("parameter type overflow"))?;
        if !scope(kind, message) {
            return Err(Error::InvalidParameter("unknown or out of scope parameter"));
        }
        if i > 0
            && delta == 0
            && !(kind == parameter::AUTHORIZATION_TOKEN || parameter::is_range_filter(kind))
        {
            return Err(Error::InvalidParameter("duplicate parameter"));
        }
        let value = match kind {
            parameter::OBJECT_DELIVERY_TIMEOUT
            | parameter::RENDEZVOUS_TIMEOUT
            | parameter::SUBGROUP_DELIVERY_TIMEOUT
            | parameter::EXPIRES
            | parameter::FILL_TIMEOUT
            | parameter::NEW_GROUP_REQUEST
            | parameter::SUBSCRIBE_TRACKS_ID => ParameterValue::VarInt(c.int()?),
            parameter::PAUSED
            | parameter::SUBSCRIBER_PRIORITY
            | parameter::GROUP_ORDER
            | parameter::INCLUDE_PROPERTIES => {
                let v = c.byte()?;
                if matches!(kind, parameter::PAUSED | parameter::INCLUDE_PROPERTIES) && v > 1
                    || kind == parameter::GROUP_ORDER
                        && !matches!(v, group_order::ASCENDING | group_order::DESCENDING)
                {
                    return Err(Error::InvalidParameter("invalid parameter value"));
                }
                ParameterValue::Uint8(v)
            }
            parameter::LARGEST_OBJECT => ParameterValue::Location(take_location(c)?),
            kind if kind == parameter::AUTHORIZATION_TOKEN || parameter::is_range_filter(kind) => {
                ParameterValue::Bytes(take_bytes(c)?)
            }
            parameter::LOCATION_FILTER => ParameterValue::LocationFilter(read_filter(c)?),
            parameter::FILL_PARAMETERS => {
                ParameterValue::Parameters(take_parameters(c, FILL_SCOPE)?)
            }
            parameter::TRACK_NAMESPACE_PREFIX => ParameterValue::Namespace(take_namespace(c)?),
            _ => unreachable!(),
        };
        out.push(Parameter { kind, value });
        previous = kind;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parameter_scope_and_duplicate_rejection() {
        let param = Parameter {
            kind: 34,
            value: ParameterValue::Uint8(1),
        };
        let mut out = Vec::new();
        assert!(parameters(std::slice::from_ref(&param), REQUEST_UPDATE, &mut out).is_err());
        out.clear();
        assert!(parameters(&[param.clone(), param], SUBSCRIBE, &mut out).is_err());
    }

    #[test]
    fn namespace_and_fullname_limits_are_normative() {
        let mut out = Vec::new();
        assert!(namespace(&vec![Vec::new()], &mut out).is_err());
        assert!(validate_name(&vec![vec![1; 4095]], &[1]).is_ok());
        assert!(validate_name(&vec![vec![1; 4095]], &[1, 1]).is_err());
        assert!(namespace(&vec![vec![1]; 33], &mut out).is_err());
    }
}
