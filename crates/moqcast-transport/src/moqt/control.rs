use super::codec::*;
use super::*;
use crate::TransportError;
use moqcast_core::TrackName;

pub fn encode_publish(request: &Request) -> Result<Vec<u8>, TransportError> {
    let mut body = encode_request_common(request)?;
    varint(
        request
            .track_alias
            .ok_or_else(|| TransportError::Protocol("PUBLISH requires a track alias".into()))?,
        &mut body,
    )?;
    encode_parameters(&request.parameters, &mut body)?;
    encode_key_value_pairs(&request.track_properties, &mut body)?;
    encode_control(PUBLISH, &body)
}

/// Encodes the first and only message of a MOQT control stream. The
/// implementation option is a length-prefixed key-value pair (type 0x07).
pub fn encode_setup(setup: &Setup) -> Result<Vec<u8>, TransportError> {
    let mut body = Vec::new();
    varint(SETUP_OPTION_IMPLEMENTATION, &mut body)?;
    bytes_prefixed(setup.implementation.as_bytes(), &mut body)?;
    encode_control(SETUP, &body)
}

pub fn decode_setup(input: &[u8]) -> Result<Setup, TransportError> {
    let (kind, body) = decode_control(input)?;
    if kind != SETUP {
        return Err(TransportError::Protocol(
            "expected SETUP on control stream".into(),
        ));
    }
    let mut cursor = VarintCursor::new(body);
    let mut previous_type = 0_u64;
    let mut implementation = None;
    while !cursor.remaining().is_empty() {
        let delta_type = cursor.varint()?;
        let option_type = previous_type
            .checked_add(delta_type)
            .ok_or_else(|| TransportError::Protocol("SETUP option type overflow".into()))?;
        previous_type = option_type;
        // Odd option types are byte values; even types are a single varint.
        // Unknown options are deliberately consumed and ignored as required
        // by draft-18 section 10.3.
        if option_type & 1 == 1 {
            let value = cursor.bytes_prefixed()?;
            if option_type == SETUP_OPTION_IMPLEMENTATION {
                if implementation.is_some() {
                    return Err(TransportError::Protocol(
                        "duplicate MOQT_IMPLEMENTATION option".into(),
                    ));
                }
                implementation = Some(String::from_utf8(value.to_vec()).map_err(|_| {
                    TransportError::Protocol("MOQT implementation is not UTF-8".into())
                })?);
            }
        } else {
            let _ = cursor.varint()?;
        }
    }
    Ok(Setup {
        implementation: implementation.unwrap_or_default(),
    })
}

pub fn encode_publish_ok() -> Result<Vec<u8>, TransportError> {
    encode_request_ok(&[], &[])
}

pub fn encode_request_ok(
    parameters: &[Parameter],
    track_properties: &[KeyValuePair],
) -> Result<Vec<u8>, TransportError> {
    let mut body = Vec::new();
    encode_parameters(parameters, &mut body)?;
    encode_key_value_pairs(track_properties, &mut body)?;
    encode_control(REQUEST_OK, &body)
}

pub fn encode_subscribe(request: &Request) -> Result<Vec<u8>, TransportError> {
    let mut body = encode_request_common(request)?;
    encode_parameters(&request.parameters, &mut body)?;
    encode_control(SUBSCRIBE, &body)
}

pub fn encode_subscribe_ok(track_alias: u64) -> Result<Vec<u8>, TransportError> {
    encode_subscribe_ok_with(track_alias, &[], &[])
}

pub fn encode_subscribe_ok_with(
    track_alias: u64,
    parameters: &[Parameter],
    track_properties: &[KeyValuePair],
) -> Result<Vec<u8>, TransportError> {
    let mut body = Vec::new();
    varint(track_alias, &mut body)?;
    encode_parameters(parameters, &mut body)?;
    encode_key_value_pairs(track_properties, &mut body)?;
    encode_control(SUBSCRIBE_OK, &body)
}

pub fn decode_request(input: &[u8]) -> Result<(u64, Request), TransportError> {
    let (message_type, body) = decode_control(input)?;
    if message_type != PUBLISH && message_type != SUBSCRIBE {
        return Err(TransportError::Protocol(format!(
            "expected PUBLISH or SUBSCRIBE, got {message_type:#x}"
        )));
    }
    let mut c = VarintCursor::new(body);
    let request_id = c.varint()?;
    let namespace = decode_namespace(&mut c)?;
    let track = TrackName(
        String::from_utf8(c.bytes_prefixed()?.to_vec())
            .map_err(|e| TransportError::Protocol(format!("track name is not UTF-8: {e}")))?,
    );
    let track_alias = if message_type == PUBLISH {
        Some(c.varint()?)
    } else {
        None
    };
    let parameters = decode_parameters(&mut c)?;
    let track_properties = if message_type == PUBLISH {
        decode_key_value_pairs(&mut c)?
    } else if !c.remaining().is_empty() {
        return Err(TransportError::Protocol(
            "SUBSCRIBE contains trailing Track Properties".into(),
        ));
    } else {
        Vec::new()
    };
    Ok((
        message_type,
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

/// Returns the first control message type after validating the framing.  A
/// request dispatcher uses this before selecting the message-specific parser.
pub fn decode_control_type(input: &[u8]) -> Result<u64, TransportError> {
    Ok(decode_control(input)?.0)
}

pub fn decode_subscribe_ok(input: &[u8]) -> Result<u64, TransportError> {
    let (kind, body) = decode_control(input)?;
    if kind != SUBSCRIBE_OK {
        return Err(TransportError::Protocol("expected SUBSCRIBE_OK".into()));
    }
    let mut c = VarintCursor::new(body);
    let alias = c.varint()?;
    let _parameters = decode_parameters(&mut c)?;
    let _track_properties = decode_key_value_pairs(&mut c)?;
    Ok(alias)
}

pub fn decode_publish_ok(input: &[u8]) -> Result<(), TransportError> {
    match decode_request_response(input)? {
        RequestResponse::Ok {
            track_properties, ..
        } if track_properties.is_empty() => Ok(()),
        RequestResponse::Ok { .. } => Err(TransportError::Protocol(
            "PUBLISH_OK contains Track Properties".into(),
        )),
        RequestResponse::Error(error) => Err(TransportError::Protocol(format!(
            "PUBLISH rejected ({:#x}): {}",
            error.code, error.reason
        ))),
    }
}

pub fn encode_request_error(error: &RequestError) -> Result<Vec<u8>, TransportError> {
    if error.reason.len() > 1024 {
        return Err(TransportError::Protocol(
            "REQUEST_ERROR reason exceeds 1024 bytes".into(),
        ));
    }
    let mut body = Vec::new();
    varint(error.code, &mut body)?;
    varint(error.retry_interval, &mut body)?;
    bytes_prefixed(error.reason.as_bytes(), &mut body)?;
    encode_control(REQUEST_ERROR, &body)
}

pub fn decode_request_response(input: &[u8]) -> Result<RequestResponse, TransportError> {
    let (kind, body) = decode_control(input)?;
    let mut c = VarintCursor::new(body);
    match kind {
        REQUEST_OK => {
            let parameters = decode_parameters(&mut c)?;
            let track_properties = decode_key_value_pairs(&mut c)?;
            Ok(RequestResponse::Ok {
                parameters,
                track_properties,
            })
        }
        REQUEST_ERROR => {
            let code = c.varint()?;
            let retry_interval = c.varint()?;
            let reason = String::from_utf8(c.bytes_prefixed()?.to_vec()).map_err(|_| {
                TransportError::Protocol("REQUEST_ERROR reason is not UTF-8".into())
            })?;
            if reason.len() > 1024 || !c.remaining().is_empty() {
                return Err(TransportError::Protocol("invalid REQUEST_ERROR".into()));
            }
            Ok(RequestResponse::Error(RequestError {
                code,
                retry_interval,
                reason,
            }))
        }
        _ => Err(TransportError::Protocol(format!(
            "expected REQUEST_OK or REQUEST_ERROR, got {kind:#x}"
        ))),
    }
}

pub fn encode_publish_done(done: &PublishDone) -> Result<Vec<u8>, TransportError> {
    if done.reason.len() > 1024 {
        return Err(TransportError::Protocol(
            "PUBLISH_DONE reason exceeds 1024 bytes".into(),
        ));
    }
    let mut body = Vec::new();
    varint(done.status_code, &mut body)?;
    varint(done.stream_count, &mut body)?;
    bytes_prefixed(done.reason.as_bytes(), &mut body)?;
    encode_control(PUBLISH_DONE, &body)
}

pub fn decode_publish_done(input: &[u8]) -> Result<PublishDone, TransportError> {
    let (kind, body) = decode_control(input)?;
    if kind != PUBLISH_DONE {
        return Err(TransportError::Protocol("expected PUBLISH_DONE".into()));
    }
    let mut c = VarintCursor::new(body);
    let status_code = c.varint()?;
    let stream_count = c.varint()?;
    let reason = String::from_utf8(c.bytes_prefixed()?.to_vec())
        .map_err(|_| TransportError::Protocol("PUBLISH_DONE reason is not UTF-8".into()))?;
    if reason.len() > 1024 || !c.remaining().is_empty() {
        return Err(TransportError::Protocol("invalid PUBLISH_DONE".into()));
    }
    Ok(PublishDone {
        status_code,
        stream_count,
        reason,
    })
}

pub fn encode_joining_fetch(fetch: &JoiningFetch) -> Result<Vec<u8>, TransportError> {
    encode_fetch(&Fetch::RelativeJoining {
        request_id: fetch.request_id,
        joining_request_id: fetch.joining_request_id,
        joining_start_groups: fetch.joining_start_groups,
        parameters: Vec::new(),
    })
}

pub fn decode_joining_fetch(input: &[u8]) -> Result<JoiningFetch, TransportError> {
    match decode_fetch(input)? {
        Fetch::RelativeJoining {
            request_id,
            joining_request_id,
            joining_start_groups,
            parameters,
        } if parameters.is_empty() => Ok(JoiningFetch {
            request_id,
            joining_request_id,
            joining_start_groups,
        }),
        Fetch::RelativeJoining { .. } => Err(TransportError::Protocol(
            "joining FETCH parameters not supported by this convenience API".into(),
        )),
        _ => Err(TransportError::Protocol(
            "expected relative joining FETCH".into(),
        )),
    }
}

pub fn encode_fetch(fetch: &Fetch) -> Result<Vec<u8>, TransportError> {
    let mut body = Vec::new();
    match fetch {
        Fetch::Standalone {
            request_id,
            namespace,
            track,
            start,
            end,
            parameters,
        } => {
            varint(*request_id, &mut body)?;
            varint(1, &mut body)?;
            encode_namespace(namespace, &mut body)?;
            bytes_prefixed(track.0.as_bytes(), &mut body)?;
            encode_location(*start, &mut body)?;
            encode_location(*end, &mut body)?;
            encode_parameters(parameters, &mut body)?;
        }
        Fetch::RelativeJoining {
            request_id,
            joining_request_id,
            joining_start_groups,
            parameters,
        } => {
            varint(*request_id, &mut body)?;
            varint(2, &mut body)?;
            varint(*joining_request_id, &mut body)?;
            varint(*joining_start_groups, &mut body)?;
            encode_parameters(parameters, &mut body)?;
        }
        Fetch::AbsoluteJoining {
            request_id,
            joining_request_id,
            joining_start_group,
            parameters,
        } => {
            varint(*request_id, &mut body)?;
            varint(3, &mut body)?;
            varint(*joining_request_id, &mut body)?;
            varint(*joining_start_group, &mut body)?;
            encode_parameters(parameters, &mut body)?;
        }
    }
    encode_control(FETCH, &body)
}

pub fn decode_fetch(input: &[u8]) -> Result<Fetch, TransportError> {
    let (kind, body) = decode_control(input)?;
    if kind != FETCH {
        return Err(TransportError::Protocol("expected FETCH".into()));
    }
    let mut c = VarintCursor::new(body);
    let request_id = c.varint()?;
    let fetch_type = c.varint()?;
    match fetch_type {
        1 => {
            let namespace = decode_namespace(&mut c)?;
            let track = TrackName(
                String::from_utf8(c.bytes_prefixed()?.to_vec())
                    .map_err(|_| TransportError::Protocol("track name is not UTF-8".into()))?,
            );
            let start = decode_location(&mut c)?;
            let end = decode_location(&mut c)?;
            if end < start {
                return Err(TransportError::Protocol(
                    "FETCH end location precedes start location".into(),
                ));
            }
            let parameters = decode_parameters(&mut c)?;
            if !c.remaining().is_empty() {
                return Err(TransportError::Protocol("trailing FETCH bytes".into()));
            }
            Ok(Fetch::Standalone {
                request_id,
                namespace,
                track,
                start,
                end,
                parameters,
            })
        }
        2 | 3 => {
            let joining_request_id = c.varint()?;
            let joining_start = c.varint()?;
            let parameters = decode_parameters(&mut c)?;
            if !c.remaining().is_empty() {
                return Err(TransportError::Protocol("trailing FETCH bytes".into()));
            }
            if fetch_type == 2 {
                Ok(Fetch::RelativeJoining {
                    request_id,
                    joining_request_id,
                    joining_start_groups: joining_start,
                    parameters,
                })
            } else {
                Ok(Fetch::AbsoluteJoining {
                    request_id,
                    joining_request_id,
                    joining_start_group: joining_start,
                    parameters,
                })
            }
        }
        _ => Err(TransportError::Protocol(format!(
            "invalid FETCH type {fetch_type:#x}"
        ))),
    }
}

pub fn encode_fetch_ok(ok: &FetchOk) -> Result<Vec<u8>, TransportError> {
    let mut body = vec![u8::from(ok.end_of_track)];
    varint(ok.end_group_id, &mut body)?;
    varint(ok.end_object_id, &mut body)?;
    varint(0, &mut body)?; // no parameters or track properties
    encode_control(FETCH_OK, &body)
}

pub fn decode_fetch_ok(input: &[u8]) -> Result<FetchOk, TransportError> {
    let (kind, body) = decode_control(input)?;
    if kind != FETCH_OK {
        return Err(TransportError::Protocol("expected FETCH_OK".into()));
    }
    let mut c = VarintCursor::new(body);
    let end_of_track = match c.byte()? {
        0 => false,
        1 => true,
        _ => {
            return Err(TransportError::Protocol(
                "invalid FETCH_OK end-of-track".into(),
            ))
        }
    };
    let end_group_id = c.varint()?;
    let end_object_id = c.varint()?;
    let _parameters = decode_parameters(&mut c)?;
    let _track_properties = decode_key_value_pairs(&mut c)?;
    Ok(FetchOk {
        end_of_track,
        end_group_id,
        end_object_id,
    })
}
