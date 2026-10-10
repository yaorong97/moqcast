//! Authorized replay lookup and MOQT FETCH response encoding.

use super::{fanout::unix_timestamp_us, RelayState};
use moqcast_core::{Namespace, TrackName};
use moqcast_transport::moqt;
use std::sync::Arc;

/// Fixed joining boundary captured at subscription establishment. Cached
/// objects may still be evicted; this context never pins historical payloads.
pub(super) struct JoiningFetchContext {
    pub(super) request_id: u64,
    pub(super) namespace: Namespace,
    pub(super) track: TrackName,
    pub(super) largest: Option<(u64, u64)>,
}

impl JoiningFetchContext {
    pub(super) async fn capture(
        state: &RelayState,
        request_id: u64,
        namespace: Namespace,
        track: TrackName,
    ) -> Self {
        let cache = state.replay_cache.lock().await;
        let largest = cache.largest_location(&namespace, &track);
        Self {
            request_id,
            namespace,
            track,
            largest,
        }
    }
}

pub(super) async fn handle_fetch_request(
    connection: &wtransport::Connection,
    state: &Arc<RelayState>,
    joining: &JoiningFetchContext,
    response: &mut wtransport::stream::SendStream,
    fetch: moqt::Fetch,
) -> anyhow::Result<()> {
    let subscription_namespace = &joining.namespace;
    let subscription_track = &joining.track;
    let is_joining = !matches!(&fetch, moqt::Fetch::Standalone { .. });
    let (request_id, namespace, track, start, requested_end) = match fetch {
        moqt::Fetch::Standalone {
            request_id,
            namespace,
            track,
            start,
            end,
            parameters,
        } => {
            if parameters.iter().any(|parameter| parameter.kind != 0x03) {
                return send_fetch_error(
                    response,
                    moqt::REQUEST_ERROR_NOT_SUPPORTED,
                    "FETCH parameters are not supported",
                )
                .await;
            }
            (request_id, namespace, track, start, end)
        }
        moqt::Fetch::RelativeJoining {
            request_id,
            joining_request_id,
            joining_start_groups,
            parameters,
        } => {
            if parameters.iter().any(|parameter| parameter.kind != 0x03) {
                return send_fetch_error(
                    response,
                    moqt::REQUEST_ERROR_NOT_SUPPORTED,
                    "FETCH parameters are not supported",
                )
                .await;
            }
            if joining_request_id != joining.request_id {
                return send_fetch_error(
                    response,
                    moqt::REQUEST_ERROR_INVALID_JOINING_REQUEST_ID,
                    "unknown joining subscription",
                )
                .await;
            }
            let latest = joining.largest;
            let Some((group_id, object_id)) = latest else {
                return send_fetch_error(
                    response,
                    moqt::REQUEST_ERROR_INVALID_RANGE,
                    "track has no cached objects",
                )
                .await;
            };
            let start_group = group_id.saturating_sub(joining_start_groups);
            (
                request_id,
                subscription_namespace.clone(),
                subscription_track.clone(),
                moqt::Location {
                    group_id: start_group,
                    object_id: 0,
                },
                moqt::Location {
                    group_id,
                    object_id: object_id.saturating_add(1),
                },
            )
        }
        moqt::Fetch::AbsoluteJoining {
            request_id,
            joining_request_id,
            joining_start_group,
            parameters,
        } => {
            if parameters.iter().any(|parameter| parameter.kind != 0x03) {
                return send_fetch_error(
                    response,
                    moqt::REQUEST_ERROR_NOT_SUPPORTED,
                    "FETCH parameters are not supported",
                )
                .await;
            }
            if joining_request_id != joining.request_id {
                return send_fetch_error(
                    response,
                    moqt::REQUEST_ERROR_INVALID_JOINING_REQUEST_ID,
                    "unknown joining subscription",
                )
                .await;
            }
            let latest = joining.largest;
            let Some((group_id, object_id)) = latest else {
                return send_fetch_error(
                    response,
                    moqt::REQUEST_ERROR_INVALID_RANGE,
                    "track has no cached objects",
                )
                .await;
            };
            (
                request_id,
                subscription_namespace.clone(),
                subscription_track.clone(),
                moqt::Location {
                    group_id: joining_start_group,
                    object_id: 0,
                },
                moqt::Location {
                    group_id,
                    object_id: object_id.saturating_add(1),
                },
            )
        }
    };
    if namespace != *subscription_namespace || track != *subscription_track {
        return send_fetch_error(
            response,
            moqt::REQUEST_ERROR_UNAUTHORIZED,
            "FETCH track does not match subscription",
        )
        .await;
    }
    let (objects, largest) = {
        let replay_cache = state.replay_cache.lock().await;
        (
            replay_cache.fetch_range(
                &namespace,
                &track,
                (start.group_id, start.object_id),
                (requested_end.group_id, requested_end.object_id),
            ),
            if is_joining {
                joining.largest
            } else {
                replay_cache.largest_location(&namespace, &track)
            },
        )
    };
    let Some((largest_group_id, largest_object_id)) = largest else {
        return send_fetch_error(
            response,
            moqt::REQUEST_ERROR_INVALID_RANGE,
            "track has no cached objects",
        )
        .await;
    };
    if start
        > (moqt::Location {
            group_id: largest_group_id,
            object_id: largest_object_id,
        })
    {
        return send_fetch_error(
            response,
            moqt::REQUEST_ERROR_INVALID_RANGE,
            "FETCH starts beyond available objects",
        )
        .await;
    }
    let end = moqt::FetchOk {
        end_of_track: false,
        end_group_id: requested_end.group_id.min(largest_group_id),
        end_object_id: if requested_end.group_id > largest_group_id
            || requested_end.object_id > largest_object_id.saturating_add(1)
        {
            largest_object_id.saturating_add(1)
        } else {
            requested_end.object_id
        },
    };
    response.write_all(&moqt::encode_fetch_ok(&end)?).await?;
    response.finish().await?;
    let mut bytes = Vec::new();
    moqt::append_fetch_header(&mut bytes, request_id)?;
    for object in objects {
        object.append_fetch_object(&mut bytes, unix_timestamp_us())?;
    }
    let mut stream = connection.open_uni().await?.await?;
    stream.write_all(&bytes).await?;
    stream.finish().await?;
    Ok(())
}

pub(super) async fn send_fetch_error(
    response: &mut wtransport::stream::SendStream,
    code: u64,
    reason: &str,
) -> anyhow::Result<()> {
    response
        .write_all(&moqt::encode_request_error(&moqt::RequestError {
            code,
            retry_interval: 0,
            reason: reason.into(),
        })?)
        .await?;
    response.finish().await?;
    Ok(())
}
