//! Typed draft-18 request helpers. Names and properties remain opaque bytes.
use super::wire::Cursor;
use super::{
    decode_properties, encode_properties, encode_varint, Error, Limits, Location, Namespace,
    Property, Result, TrackName,
};

pub const SUBSCRIBE: u64 = 3;
pub const SUBSCRIBE_OK: u64 = 4;
pub const REQUEST_UPDATE: u64 = 2;
pub const REQUEST_ERROR: u64 = 5;
pub const REQUEST_OK: u64 = 7;
pub const PUBLISH_DONE: u64 = 11;
pub const FETCH: u64 = 22;
pub const FETCH_OK: u64 = 24;
pub const PUBLISH: u64 = 29;
pub const SETUP: u64 = 0x2f00;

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
pub enum Fetch {
    Standalone {
        request_id: u64,
        namespace: Namespace,
        track: TrackName,
        start: Location,
        end: Location,
        parameters: Vec<Parameter>,
    },
    RelativeJoining {
        request_id: u64,
        joining_request_id: u64,
        joining_start_groups: u64,
        parameters: Vec<Parameter>,
    },
    AbsoluteJoining {
        request_id: u64,
        joining_request_id: u64,
        joining_start_group: u64,
        parameters: Vec<Parameter>,
    },
}
impl Fetch {
    pub fn request_id(&self) -> u64 {
        match self {
            Self::Standalone { request_id, .. }
            | Self::RelativeJoining { request_id, .. }
            | Self::AbsoluteJoining { request_id, .. } => *request_id,
        }
    }
    pub fn parameters(&self) -> &[Parameter] {
        match self {
            Self::Standalone { parameters, .. }
            | Self::RelativeJoining { parameters, .. }
            | Self::AbsoluteJoining { parameters, .. } => parameters,
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchOk {
    pub end_of_track: bool,
    pub end: Location,
    pub parameters: Vec<Parameter>,
    pub track_properties: Vec<Property>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestError {
    pub code: u64,
    pub retry_interval: u64,
    pub reason: String,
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
    let n = c.size(65535)?;
    Ok(c.take(n)?.to_vec())
}
pub(crate) fn namespace(value: &Namespace, out: &mut Vec<u8>) -> Result<()> {
    if value.len() > 32 {
        return Err(Error::Protocol("namespace exceeds 32 components"));
    }
    validate_name(value, &[])?;
    encode_varint(value.len() as u64, out);
    for v in value {
        bytes(v, out)
    }
    Ok(())
}
pub(crate) fn take_namespace(c: &mut Cursor<'_>) -> Result<Namespace> {
    let n = c.size(32)?;
    let fields: Namespace = (0..n).map(|_| take_bytes(c)).collect::<Result<_>>()?;
    validate_name(&fields, &[])?;
    Ok(fields)
}
pub(crate) fn validate_name(namespace: &Namespace, track: &[u8]) -> Result<()> {
    if namespace.iter().any(Vec::is_empty) {
        return Err(Error::Protocol("empty namespace field"));
    }
    if namespace.iter().map(Vec::len).sum::<usize>() + track.len() > 4096 {
        return Err(Error::Protocol("full track name exceeds 4096 bytes"));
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
    if body.len() > 65535 {
        return Err(Error::Limit("control message"));
    }
    let mut out = Vec::new();
    encode_varint(kind, &mut out);
    out.extend_from_slice(&(body.len() as u16).to_be_bytes());
    out.extend_from_slice(body);
    Ok(out)
}
pub fn decode_control(input: &[u8]) -> Result<(u64, &[u8])> {
    let mut c = Cursor::new(input);
    let kind = c.int()?;
    let length = u16::from_be_bytes(c.take(2)?.try_into().unwrap()) as usize;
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

fn scope(kind: u64, message: u64) -> bool {
    match kind {
        3 => matches!(
            message,
            PUBLISH | SUBSCRIBE | FETCH | REQUEST_UPDATE | 6 | 13 | 0x50 | 0x51
        ),
        2 | 6 => matches!(message, SUBSCRIBE | REQUEST_UPDATE | REQUEST_OK),
        4 => message == SUBSCRIBE,
        8 => matches!(message, PUBLISH | SUBSCRIBE_OK | REQUEST_OK),
        9 => matches!(message, PUBLISH | SUBSCRIBE_OK | REQUEST_OK),
        10 => message == FETCH,
        16 => matches!(
            message,
            PUBLISH | SUBSCRIBE | REQUEST_UPDATE | REQUEST_OK | 0x51
        ),
        32 => matches!(message, SUBSCRIBE | FETCH | REQUEST_UPDATE | REQUEST_OK),
        34 => matches!(message, SUBSCRIBE | FETCH | REQUEST_OK),
        52 => message == REQUEST_UPDATE,
        33 | 50 => matches!(message, SUBSCRIBE | REQUEST_UPDATE | REQUEST_OK),
        _ => false,
    }
}
pub(crate) fn parameters(values: &[Parameter], message: u64, out: &mut Vec<u8>) -> Result<()> {
    encode_varint(values.len() as u64, out);
    let mut previous = 0;
    for (i, p) in values.iter().enumerate() {
        if !scope(p.kind, message) {
            return Err(Error::Protocol("parameter scope"));
        }
        let delta = p
            .kind
            .checked_sub(previous)
            .ok_or(Error::Protocol("parameters not ascending"))?;
        if i > 0 && delta == 0 && p.kind != 3 {
            return Err(Error::Protocol("duplicate parameter"));
        }
        encode_varint(delta, out);
        match (p.kind, &p.value) {
            (2 | 4 | 6 | 8 | 10 | 50, ParameterValue::VarInt(v)) => encode_varint(*v, out),
            (16 | 32 | 34, ParameterValue::Uint8(v)) => {
                if p.kind == 16 && *v > 1 || p.kind == 34 && !matches!(v, 1 | 2) {
                    return Err(Error::Protocol("invalid parameter value"));
                }
                out.push(*v)
            }
            (9, ParameterValue::Location(v)) => location(*v, out),
            (3 | 33, ParameterValue::Bytes(v)) => bytes(v, out),
            (52, ParameterValue::Namespace(v)) => namespace(v, out)?,
            _ => return Err(Error::Protocol("parameter value encoding")),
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
            .ok_or(Error::Protocol("parameter type overflow"))?;
        if !scope(kind, message) {
            return Err(Error::Protocol("unknown or out of scope parameter"));
        }
        if i > 0 && delta == 0 && kind != 3 {
            return Err(Error::Protocol("duplicate parameter"));
        }
        let value = match kind {
            2 | 4 | 6 | 8 | 10 | 50 => ParameterValue::VarInt(c.int()?),
            16 | 32 | 34 => {
                let v = c.byte()?;
                if kind == 16 && v > 1 || kind == 34 && !matches!(v, 1 | 2) {
                    return Err(Error::Protocol("invalid parameter value"));
                }
                ParameterValue::Uint8(v)
            }
            9 => ParameterValue::Location(take_location(c)?),
            3 | 33 => ParameterValue::Bytes(take_bytes(c)?),
            52 => ParameterValue::Namespace(take_namespace(c)?),
            _ => unreachable!(),
        };
        out.push(Parameter { kind, value });
        previous = kind;
    }
    Ok(out)
}
pub fn encode_setup(implementation: &str) -> Result<Vec<u8>> {
    let mut b = Vec::new();
    encode_varint(7, &mut b);
    bytes(implementation.as_bytes(), &mut b);
    encode_control(SETUP, &b)
}
pub fn decode_setup(input: &[u8]) -> Result<String> {
    let c = body(input, SETUP)?;
    let props = decode_properties(c.rest(), Limits::default())?;
    let mut implementation = None;
    for p in props {
        if p.kind == 7 {
            if implementation.is_some() {
                return Err(Error::Protocol("duplicate implementation"));
            }
            if let super::PropertyValue::Bytes(v) = p.value {
                implementation = Some(
                    String::from_utf8(v)
                        .map_err(|_| Error::Protocol("implementation is not UTF-8"))?,
                )
            }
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
pub fn encode_request_error(error: &RequestError) -> Result<Vec<u8>> {
    if error.code == 0x34 {
        return Err(Error::Protocol(
            "redirect response requires redirect fields",
        ));
    }
    if error.reason.len() > 1024 {
        return Err(Error::Protocol("reason too long"));
    }
    let mut b = Vec::new();
    encode_varint(error.code, &mut b);
    encode_varint(error.retry_interval, &mut b);
    bytes(error.reason.as_bytes(), &mut b);
    encode_control(REQUEST_ERROR, &b)
}
pub fn decode_request_error(input: &[u8]) -> Result<RequestError> {
    let mut c = body(input, REQUEST_ERROR)?;
    let code = c.int()?;
    if code == 0x34 {
        return Err(Error::Protocol(
            "redirect response requires redirect fields",
        ));
    }
    let retry_interval = c.int()?;
    let reason = String::from_utf8(take_bytes(&mut c)?)
        .map_err(|_| Error::Protocol("reason is not UTF-8"))?;
    if reason.len() > 1024 {
        return Err(Error::Protocol("reason too long"));
    }
    done(&c)?;
    Ok(RequestError {
        code,
        retry_interval,
        reason,
    })
}
pub fn encode_publish_done(value: &PublishDone) -> Result<Vec<u8>> {
    if value.reason.len() > 1024 {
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
    if reason.len() > 1024 {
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
    let mut b = Vec::new();
    encode_varint(fetch.request_id(), &mut b);
    match fetch {
        Fetch::Standalone {
            namespace: ns,
            track,
            start,
            end,
            ..
        } => {
            encode_varint(1, &mut b);
            validate_name(ns, track)?;
            namespace(ns, &mut b)?;
            bytes(track, &mut b);
            location(*start, &mut b);
            location(*end, &mut b)
        }
        Fetch::RelativeJoining {
            joining_request_id,
            joining_start_groups,
            ..
        } => {
            encode_varint(2, &mut b);
            encode_varint(*joining_request_id, &mut b);
            encode_varint(*joining_start_groups, &mut b)
        }
        Fetch::AbsoluteJoining {
            joining_request_id,
            joining_start_group,
            ..
        } => {
            encode_varint(3, &mut b);
            encode_varint(*joining_request_id, &mut b);
            encode_varint(*joining_start_group, &mut b)
        }
    }
    parameters(fetch.parameters(), FETCH, &mut b)?;
    encode_control(FETCH, &b)
}
pub fn decode_fetch(input: &[u8]) -> Result<Fetch> {
    let mut c = body(input, FETCH)?;
    let request_id = c.int()?;
    let kind = c.int()?;
    let value = match kind {
        1 => {
            let namespace = take_namespace(&mut c)?;
            let track = take_bytes(&mut c)?;
            validate_name(&namespace, &track)?;
            let start = take_location(&mut c)?;
            let end = take_location(&mut c)?;
            if end.group_id < start.group_id
                || end.group_id == start.group_id
                    && end.object_id != 0
                    && end.object_id <= start.object_id
            {
                return Err(Error::Protocol("invalid fetch range"));
            }
            let parameters = take_parameters(&mut c, FETCH)?;
            Fetch::Standalone {
                request_id,
                namespace,
                track,
                start,
                end,
                parameters,
            }
        }
        2 | 3 => {
            let joining_request_id = c.int()?;
            let joining_start = c.int()?;
            let parameters = take_parameters(&mut c, FETCH)?;
            if kind == 2 {
                Fetch::RelativeJoining {
                    request_id,
                    joining_request_id,
                    joining_start_groups: joining_start,
                    parameters,
                }
            } else {
                Fetch::AbsoluteJoining {
                    request_id,
                    joining_request_id,
                    joining_start_group: joining_start,
                    parameters,
                }
            }
        }
        _ => return Err(Error::Protocol("invalid fetch type")),
    };
    done(&c)?;
    Ok(value)
}
pub fn encode_fetch_ok(value: &FetchOk) -> Result<Vec<u8>> {
    let mut b = vec![u8::from(value.end_of_track)];
    location(value.end, &mut b);
    parameters(&value.parameters, FETCH_OK, &mut b)?;
    b.extend(encode_properties(&value.track_properties)?);
    encode_control(FETCH_OK, &b)
}
pub fn decode_fetch_ok(input: &[u8]) -> Result<FetchOk> {
    let mut c = body(input, FETCH_OK)?;
    let end_of_track = match c.byte()? {
        0 => false,
        1 => true,
        _ => return Err(Error::Protocol("invalid end of track")),
    };
    let end = take_location(&mut c)?;
    let parameters = take_parameters(&mut c, FETCH_OK)?;
    let track_properties = decode_properties(c.rest(), Limits::default())?;
    Ok(FetchOk {
        end_of_track,
        end,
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
        request.namespace = vec![vec![1; 4096]];
        request.track = Vec::new();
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
    fn standalone_end_object_zero_means_entire_group() {
        let value = Fetch::Standalone {
            request_id: 0,
            namespace: vec![vec![0xff]],
            track: Vec::new(),
            start: Location {
                group_id: 8,
                object_id: 90,
            },
            end: Location {
                group_id: 8,
                object_id: 0,
            },
            parameters: Vec::new(),
        };
        assert_eq!(decode_fetch(&encode_fetch(&value).unwrap()).unwrap(), value);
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
        };
        assert!(encode_request_error(&error).is_err());
    }
}
