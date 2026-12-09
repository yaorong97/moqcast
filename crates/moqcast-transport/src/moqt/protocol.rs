//! Typed draft-23 request helpers. Names and properties remain opaque bytes.
use super::wire::Cursor;
use super::{
    decode_properties, encode_properties, encode_varint, error_detail, group_order,
    location_filter_type, parameter, request_error, setup_option, wire_limits, Error, Limits,
    Location, Namespace, Property, Result, TrackName,
};

pub use super::codes::control_type::*;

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
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    pub request_id: u64,
    pub namespace: Namespace,
    pub track: TrackName,
    pub track_alias: Option<u64>,
    pub parameters: Vec<Parameter>,
    pub track_properties: Vec<Property>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fetch {
    pub request_id: u64,
    pub namespace: Namespace,
    pub track: TrackName,
    pub parameters: Vec<Parameter>,
}
impl Fetch {
    pub fn request_id(&self) -> u64 {
        self.request_id
    }

    pub fn parameters(&self) -> &[Parameter] {
        &self.parameters
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchOk {
    pub parameters: Vec<Parameter>,
    pub track_properties: Vec<Property>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestError {
    pub code: u64,
    pub retry_interval: u64,
    pub reason: String,
    pub details: Vec<Property>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishDone {
    pub status_code: u64,
    pub stream_count: u64,
    pub reason: String,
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

pub(crate) fn done(c: &Cursor<'_>) -> Result<()> {
    if c.rest().is_empty() {
        Ok(())
    } else {
        Err(Error::Protocol("trailing control bytes"))
    }
}

pub fn encode_control(kind: u64, body: &[u8]) -> Result<Vec<u8>> {
    if body.len() > wire_limits::DEFAULT_CONTROL_MESSAGE_SIZE_LIMIT {
        return Err(Error::Limit("control message"));
    }
    let mut out = Vec::new();
    encode_varint(kind, &mut out);
    encode_varint(body.len() as u64, &mut out);
    out.extend_from_slice(body);
    Ok(out)
}

pub fn decode_control(input: &[u8]) -> Result<(u64, &[u8])> {
    let mut c = Cursor::new(input);
    let kind = c.int()?;
    let length = usize::try_from(c.int()?).map_err(|_| Error::Limit("control message"))?;
    if length > wire_limits::DEFAULT_CONTROL_MESSAGE_SIZE_LIMIT {
        return Err(Error::Limit("control message"));
    }
    let body = c.take(length)?;
    done(&c)?;
    Ok((kind, body))
}

pub fn decode_control_type(input: &[u8]) -> Result<u64> {
    Ok(decode_control(input)?.0)
}

fn body(input: &[u8], expected: u64) -> Result<Cursor<'_>> {
    let (kind, body) = decode_control(input)?;
    if kind != expected {
        return Err(Error::Protocol("unexpected control type"));
    }
    Ok(Cursor::new(body))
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

pub fn encode_setup(implementation: &str) -> Result<Vec<u8>> {
    let mut b = Vec::new();
    encode_varint(setup_option::MOQT_IMPLEMENTATION, &mut b);
    bytes(implementation.as_bytes(), &mut b);
    encode_control(SETUP, &b)
}

pub fn decode_setup(input: &[u8]) -> Result<String> {
    let c = body(input, SETUP)?;
    let props = decode_properties(c.rest(), Limits::default())?;
    let mut implementation = None;
    let mut seen = std::collections::HashSet::new();
    for p in props {
        if matches!(
            p.kind,
            setup_option::PATH
                | setup_option::MAX_AUTH_TOKEN_CACHE_SIZE
                | setup_option::AUTHORITY
                | setup_option::MAX_FILTER_RANGES
                | setup_option::MOQT_IMPLEMENTATION
                | setup_option::MAX_REQUEST_UPDATES
                | setup_option::MAX_CONTROL_MESSAGE_SIZE
        ) && !seen.insert(p.kind)
        {
            return Err(Error::Protocol("duplicate setup option"));
        }
        match (p.kind, p.value) {
            (setup_option::PATH | setup_option::AUTHORITY, _) => {
                return Err(Error::Protocol(
                    "path/authority forbidden with WebTransport",
                ))
            }
            (setup_option::MOQT_IMPLEMENTATION, super::PropertyValue::Bytes(v)) => {
                implementation = Some(String::from_utf8_lossy(&v).into_owned());
            }
            (setup_option::MAX_CONTROL_MESSAGE_SIZE, super::PropertyValue::Bytes(v)) => {
                let mut c = Cursor::new(&v);
                if c.int()? < wire_limits::MIN_CONTROL_MESSAGE_SIZE_LIMIT as u64 {
                    return Err(Error::Protocol("MAX_CONTROL_MESSAGE_SIZE below 65535"));
                }
                done(&c)?;
            }
            _ => {}
        }
    }
    Ok(implementation.unwrap_or_default())
}

fn encode_request(request: &Request, kind: u64) -> Result<Vec<u8>> {
    validate_name(&request.namespace, &request.track)?;
    let mut b = Vec::new();
    encode_varint(request.request_id, &mut b);
    namespace(&request.namespace, &mut b)?;
    bytes(&request.track, &mut b);
    if kind == PUBLISH {
        encode_varint(
            request
                .track_alias
                .ok_or(Error::Protocol("publish requires alias"))?,
            &mut b,
        )
    }
    parameters(&request.parameters, kind, &mut b)?;
    if kind == PUBLISH {
        b.extend(encode_properties(&request.track_properties)?)
    } else if !request.track_properties.is_empty() {
        return Err(Error::Protocol("subscribe has properties"));
    }
    encode_control(kind, &b)
}

pub fn encode_publish(request: &Request) -> Result<Vec<u8>> {
    encode_request(request, PUBLISH)
}

pub fn encode_subscribe(request: &Request) -> Result<Vec<u8>> {
    encode_request(request, SUBSCRIBE)
}

pub fn decode_request(input: &[u8]) -> Result<(u64, Request)> {
    let (kind, b) = decode_control(input)?;
    if !matches!(kind, PUBLISH | SUBSCRIBE) {
        return Err(Error::Protocol("expected publish or subscribe"));
    }
    let mut c = Cursor::new(b);
    let request_id = c.int()?;
    let namespace = take_namespace(&mut c)?;
    let track = take_bytes(&mut c)?;
    validate_name(&namespace, &track)?;
    let track_alias = if kind == PUBLISH {
        Some(c.int()?)
    } else {
        None
    };
    let parameters = take_parameters(&mut c, kind)?;
    let track_properties = if kind == PUBLISH {
        decode_properties(c.rest(), Limits::default())?
    } else {
        done(&c)?;
        Vec::new()
    };
    Ok((
        kind,
        Request {
            request_id,
            namespace,
            track,
            track_alias,
            parameters,
            track_properties,
        },
    ))
}

pub fn encode_subscribe_ok(
    alias: u64,
    params: &[Parameter],
    props: &[Property],
) -> Result<Vec<u8>> {
    let mut b = Vec::new();
    encode_varint(alias, &mut b);
    parameters(params, SUBSCRIBE_OK, &mut b)?;
    b.extend(encode_properties(props)?);
    encode_control(SUBSCRIBE_OK, &b)
}

pub fn decode_subscribe_ok(input: &[u8]) -> Result<(u64, Vec<Parameter>, Vec<Property>)> {
    let mut c = body(input, SUBSCRIBE_OK)?;
    let alias = c.int()?;
    let p = take_parameters(&mut c, SUBSCRIBE_OK)?;
    let props = decode_properties(c.rest(), Limits::default())?;
    Ok((alias, p, props))
}

pub fn encode_request_ok(params: &[Parameter], props: &[Property]) -> Result<Vec<u8>> {
    let mut b = Vec::new();
    parameters(params, REQUEST_OK, &mut b)?;
    b.extend(encode_properties(props)?);
    encode_control(REQUEST_OK, &b)
}

pub fn decode_request_ok(input: &[u8]) -> Result<(Vec<Parameter>, Vec<Property>)> {
    let mut c = body(input, REQUEST_OK)?;
    let params = take_parameters(&mut c, REQUEST_OK)?;
    Ok((params, decode_properties(c.rest(), Limits::default())?))
}

pub fn encode_request_update(id: u64, params: &[Parameter]) -> Result<Vec<u8>> {
    let mut b = Vec::new();
    encode_varint(id, &mut b);
    parameters(params, REQUEST_UPDATE, &mut b)?;
    encode_control(REQUEST_UPDATE, &b)
}

pub fn decode_request_update(input: &[u8]) -> Result<(u64, Vec<Parameter>)> {
    let mut c = body(input, REQUEST_UPDATE)?;
    let id = c.int()?;
    let params = take_parameters(&mut c, REQUEST_UPDATE)?;
    done(&c)?;
    Ok((id, params))
}

fn validate_error_details(code: u64, details: &[Property]) -> Result<()> {
    if code != request_error::REDIRECT {
        return Ok(());
    }
    let redirects = details
        .iter()
        .filter(|p| p.kind == error_detail::REDIRECT)
        .collect::<Vec<_>>();
    if redirects.len() != 1 {
        return Err(Error::Protocol("redirect requires exactly one target"));
    }
    let super::PropertyValue::Bytes(value) = &redirects[0].value else {
        return Err(Error::Protocol("invalid redirect detail"));
    };
    let mut c = Cursor::new(value);
    let _uri = take_bytes(&mut c)?;
    let namespace = take_namespace(&mut c)?;
    let track = take_bytes(&mut c)?;
    if namespace.iter().map(Vec::len).sum::<usize>() + track.len()
        > wire_limits::MAX_FULL_TRACK_NAME_BYTES
    {
        return Err(Error::Protocol("redirect name too long"));
    }
    done(&c)
}

pub fn encode_publish_state_notify(params: &[Parameter]) -> Result<Vec<u8>> {
    let mut b = Vec::new();
    parameters(params, PUBLISH_STATE_NOTIFY, &mut b)?;
    encode_control(PUBLISH_STATE_NOTIFY, &b)
}

pub fn decode_publish_state_notify(input: &[u8]) -> Result<Vec<Parameter>> {
    let mut c = body(input, PUBLISH_STATE_NOTIFY)?;
    let params = take_parameters(&mut c, PUBLISH_STATE_NOTIFY)?;
    done(&c)?;
    Ok(params)
}

pub fn encode_request_error(error: &RequestError) -> Result<Vec<u8>> {
    validate_error_details(error.code, &error.details)?;
    if error.reason.len() > wire_limits::MAX_REASON_PHRASE_BYTES {
        return Err(Error::Protocol("reason too long"));
    }
    let mut b = Vec::new();
    encode_varint(error.code, &mut b);
    encode_varint(error.retry_interval, &mut b);
    bytes(error.reason.as_bytes(), &mut b);
    b.extend(encode_properties(&error.details)?);
    encode_control(REQUEST_ERROR, &b)
}

pub fn decode_request_error(input: &[u8]) -> Result<RequestError> {
    let mut c = body(input, REQUEST_ERROR)?;
    let code = c.int()?;
    let retry_interval = c.int()?;
    let reason = String::from_utf8(take_bytes(&mut c)?)
        .map_err(|_| Error::Protocol("reason is not UTF-8"))?;
    if reason.len() > wire_limits::MAX_REASON_PHRASE_BYTES {
        return Err(Error::Protocol("reason too long"));
    }
    let details = decode_properties(c.rest(), Limits::default())?;
    validate_error_details(code, &details)?;
    Ok(RequestError {
        code,
        retry_interval,
        reason,
        details,
    })
}

pub fn encode_publish_done(value: &PublishDone) -> Result<Vec<u8>> {
    if value.reason.len() > wire_limits::MAX_REASON_PHRASE_BYTES {
        return Err(Error::Protocol("reason too long"));
    }
    let mut b = Vec::new();
    encode_varint(value.status_code, &mut b);
    encode_varint(value.stream_count, &mut b);
    bytes(value.reason.as_bytes(), &mut b);
    encode_control(PUBLISH_DONE, &b)
}

pub fn decode_publish_done(input: &[u8]) -> Result<PublishDone> {
    let mut c = body(input, PUBLISH_DONE)?;
    let status_code = c.int()?;
    let stream_count = c.int()?;
    let reason = String::from_utf8(take_bytes(&mut c)?)
        .map_err(|_| Error::Protocol("reason is not UTF-8"))?;
    if reason.len() > wire_limits::MAX_REASON_PHRASE_BYTES {
        return Err(Error::Protocol("reason too long"));
    }
    done(&c)?;
    Ok(PublishDone {
        status_code,
        stream_count,
        reason,
    })
}

pub fn encode_fetch(fetch: &Fetch) -> Result<Vec<u8>> {
    validate_name(&fetch.namespace, &fetch.track)?;
    let mut b = Vec::new();
    encode_varint(fetch.request_id, &mut b);
    namespace(&fetch.namespace, &mut b)?;
    bytes(&fetch.track, &mut b);
    parameters(&fetch.parameters, FETCH, &mut b)?;
    encode_control(FETCH, &b)
}

pub fn decode_fetch(input: &[u8]) -> Result<Fetch> {
    let mut c = body(input, FETCH)?;
    let request_id = c.int()?;
    let namespace = take_namespace(&mut c)?;
    let track = take_bytes(&mut c)?;
    validate_name(&namespace, &track)?;
    let parameters = take_parameters(&mut c, FETCH)?;
    done(&c)?;
    Ok(Fetch {
        request_id,
        namespace,
        track,
        parameters,
    })
}

pub fn encode_fetch_ok(value: &FetchOk) -> Result<Vec<u8>> {
    encode_request_ok(&value.parameters, &value.track_properties)
}

pub fn decode_fetch_ok(input: &[u8]) -> Result<FetchOk> {
    let (parameters, track_properties) = decode_request_ok(input)?;
    Ok(FetchOk {
        parameters,
        track_properties,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    fn request() -> Request {
        Request {
            request_id: u64::MAX - 1,
            namespace: vec![vec![0xff], vec![0, 0x80]],
            track: vec![0xff, 0],
            track_alias: Some(u64::MAX),
            parameters: Vec::new(),
            track_properties: vec![Property {
                kind: 0x39,
                value: super::super::PropertyValue::Bytes(vec![0, 0xff]),
            }],
        }
    }

    #[test]
    fn binary_names_full_u64_and_properties_roundtrip() {
        let request = request();
        let bytes = encode_publish(&request).unwrap();
        assert_eq!(decode_request(&bytes).unwrap(), (PUBLISH, request));
    }

    #[test]
    fn namespace_and_fullname_limits_are_normative() {
        let mut request = request();
        request.namespace = vec![Vec::new()];
        assert!(encode_publish(&request).is_err());
        request.namespace = vec![vec![1; 4095]];
        request.track = vec![1];
        assert!(encode_publish(&request).is_ok());
        request.track.push(1);
        assert!(encode_publish(&request).is_err());
        request.namespace = vec![vec![1]; 33];
        assert!(encode_publish(&request).is_err());
    }

    #[test]
    fn parameter_scope_and_duplicate_rejection() {
        let parameter = Parameter {
            kind: 34,
            value: ParameterValue::Uint8(1),
        };
        assert!(encode_request_update(2, std::slice::from_ref(&parameter)).is_err());
        let mut request = request();
        request.parameters = vec![parameter.clone(), parameter];
        assert!(encode_subscribe(&request).is_err());
    }

    #[test]
    fn fetch_end_is_inclusive_and_zero_is_not_whole_group() {
        let filter = LocationFilter::AbsoluteRange {
            start: Location {
                group_id: 8,
                object_id: 0,
            },
            end_group_delta: 0,
            end_object: 0,
        };
        assert_eq!(
            filter.resolve(None, true).unwrap().1,
            Some(Location {
                group_id: 8,
                object_id: 0
            })
        );
        let value = Fetch {
            request_id: 0,
            namespace: vec![vec![0xff]],
            track: vec![1],
            parameters: vec![Parameter {
                kind: 33,
                value: ParameterValue::LocationFilter(filter),
            }],
        };
        assert_eq!(decode_fetch(&encode_fetch(&value).unwrap()).unwrap(), value);
        assert!(LocationFilter::RelativeStart(1)
            .resolve(Some(Location::default()), true)
            .is_err());
        assert!(LocationFilter::NextObject
            .resolve(Some(Location::default()), true)
            .is_err());
    }

    #[test]
    fn request_responses_and_done_are_length_strict() {
        let done = PublishDone {
            status_code: 2,
            stream_count: u64::MAX,
            reason: "finished".into(),
        };
        let mut bytes = encode_publish_done(&done).unwrap();
        assert_eq!(decode_publish_done(&bytes).unwrap(), done);
        bytes.push(0);
        assert!(decode_publish_done(&bytes).is_err());
        let error = RequestError {
            code: 0x34,
            retry_interval: 0,
            reason: "redirect".into(),
            details: Vec::new(),
        };
        assert!(encode_request_error(&error).is_err());
    }

    #[test]
    fn draft23_literal_fill_and_fetch_frames() {
        let subscribe = [0x03, 0x0d, 0, 1, 1, 0xff, 1, 1, 2, 0x21, 5, 2, 1, 0x21, 0];
        let (_, value) = decode_request(&subscribe).unwrap();
        assert_eq!(
            value.parameters[0].value,
            ParameterValue::LocationFilter(LocationFilter::NextObject)
        );
        assert_eq!(encode_subscribe(&value).unwrap(), subscribe);
        let fetch = [
            0x16, 0x0f, 2, 1, 1, 0xff, 1, 1, 2, 0x21, 4, 8, 0, 0, 0, 1, 2,
        ];
        assert_eq!(encode_fetch(&decode_fetch(&fetch).unwrap()).unwrap(), fetch);
        // v18's uint16 length, former FETCH_OK and FORWARD parameter are not accepted.
        assert!(decode_request(&[3, 0, 7, 0, 1, 1, 0xff, 1, 1, 0]).is_err());
        let old_forward = [3, 9, 0, 1, 1, 0xff, 1, 1, 1, 16, 1];
        assert!(decode_request(&old_forward).is_err());
        assert!(super::super::ControlMessage::decode(&[0x18, 0], Limits::default()).is_err());
    }

    #[test]
    fn setup_limits_known_duplicates_and_unknown_extensions() {
        let setup = |props: Vec<Property>| {
            encode_control(SETUP, &encode_properties(&props).unwrap()).unwrap()
        };
        let limit = |value| {
            let mut bytes = Vec::new();
            encode_varint(value, &mut bytes);
            Property {
                kind: 9,
                value: super::super::PropertyValue::Bytes(bytes),
            }
        };
        assert!(decode_setup(&setup(vec![limit(65535)])).is_ok());
        assert!(decode_setup(&setup(vec![limit(65534)])).is_err());
        assert!(decode_setup(&setup(vec![limit(65535), limit(65535)])).is_err());
        let unknown = Property {
            kind: 0x9d,
            value: super::super::PropertyValue::Bytes(vec![]),
        };
        assert!(decode_setup(&setup(vec![unknown.clone(), unknown])).is_ok());
        let path = Property {
            kind: 1,
            value: super::super::PropertyValue::Bytes(vec![]),
        };
        assert!(decode_setup(&setup(vec![path])).is_err());
    }

    #[test]
    fn redirect_detail_is_required_and_well_formed() {
        assert!(decode_request_error(&[5, 3, 0x34, 0, 0]).is_err());
        assert!(decode_request_error(&[5, 5, 0x34, 0, 0, 1, 0]).is_err());
        let error = RequestError {
            code: 0x34,
            retry_interval: 0,
            reason: String::new(),
            details: vec![Property {
                kind: 1,
                value: super::super::PropertyValue::Bytes(vec![0, 0, 0]),
            }],
        };
        assert_eq!(
            decode_request_error(&encode_request_error(&error).unwrap()).unwrap(),
            error
        );
    }
}
