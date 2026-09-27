//! Authorized replay lookup and MOQT FETCH response encoding.

use super::{fanout::unix_timestamp_us, RelayState};
use moqcast_core::{Namespace, TrackName};
use moqcast_transport::moqt;
use std::sync::Arc;

pub(super) async fn handle_fetch_request(
    connection: &wtransport::Connection,
    state: &Arc<RelayState>,
    subscription_namespace: &Namespace,
    subscription_track: &TrackName,
    response: &mut wtransport::stream::SendStream,
    fetch: moqt::Fetch,
) -> anyhow::Result<()> {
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
            if joining_request_id != 0 {
                return send_fetch_error(
                    response,
                    moqt::REQUEST_ERROR_INVALID_JOINING_REQUEST_ID,
                    "unknown joining subscription",
                )
                .await;
            }
            let latest = state
                .replay_cache
                .lock()
                .await
                .largest_location(subscription_namespace, subscription_track);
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
            if joining_request_id != 0 {
                return send_fetch_error(
                    response,
                    moqt::REQUEST_ERROR_INVALID_JOINING_REQUEST_ID,
                    "unknown joining subscription",
                )
                .await;
            }
            let latest = state
                .replay_cache
                .lock()
                .await
                .largest_location(subscription_namespace, subscription_track);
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
            replay_cache.largest_location(&namespace, &track),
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
    let fetched = objects
        .into_iter()
        .filter_map(|object| {
            let mut object = (*object).clone();
            object.header.timing.relay_fanout_timestamp_us = unix_timestamp_us();
            object.to_subgroup(0).ok()
        })
        .collect::<Vec<_>>();
    let bytes = moqt::encode_fetch_stream(request_id, &fetched)?;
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
