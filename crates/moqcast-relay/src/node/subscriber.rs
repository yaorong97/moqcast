use super::{
    connection::{read_all_stream, read_request, MoqtControlStreams},
    fanout::wall_clock_timestamp_us,
    stats::RelayTrackStats,
    RelayState,
};
use moqcast_core::{Namespace, ObjectPriority, TrackName};
use moqcast_transport::moqt;
use std::{sync::Arc, time::Duration};
use tokio::{sync::Mutex, time::timeout};
use tracing::{info, warn};

const SUBSCRIBER_STREAM_WRITE_TIMEOUT: Duration = Duration::from_secs(5);
const SUBSCRIBER_STREAM_RESET_CODE: u32 = 0x4d43;

pub(super) async fn handle_subscriber(
    connection: wtransport::Connection,
    state: Arc<RelayState>,
    namespace: Namespace,
    _control_streams: MoqtControlStreams,
) -> anyhow::Result<()> {
    let (mut response, mut request_stream) = connection.accept_bi().await?;
    let (kind, request) = read_request(&mut request_stream).await?;
    if kind != moqt::SUBSCRIBE {
        response
            .write_all(&moqt::encode_request_error(&moqt::RequestError {
                code: moqt::REQUEST_ERROR_NOT_SUPPORTED,
                retry_interval: 0,
                reason: "subscriber sessions require SUBSCRIBE".into(),
            })?)
            .await?;
        response.finish().await?;
        anyhow::bail!("subscriber opened non-SUBSCRIBE request stream");
    }
    if request.namespace != namespace {
        response
            .write_all(&moqt::encode_request_error(&moqt::RequestError {
                code: moqt::REQUEST_ERROR_UNAUTHORIZED,
                retry_interval: 0,
                reason: "SUBSCRIBE namespace does not match authenticated token".into(),
            })?)
            .await?;
        response.finish().await?;
        anyhow::bail!("SUBSCRIBE namespace does not match the authenticated token");
    }
    if request.request_id & 1 != 0 {
        response
            .write_all(&moqt::encode_request_error(&moqt::RequestError {
                code: moqt::REQUEST_ERROR_NOT_SUPPORTED,
                retry_interval: 0,
                reason: "client request IDs must be even".into(),
            })?)
            .await?;
        response.finish().await?;
        anyhow::bail!("invalid SUBSCRIBE request ID");
    }
    let track = request.track;
    if request
        .parameters
        .iter()
        .any(|parameter| parameter.kind != 0x03)
    {
        response
            .write_all(&moqt::encode_request_error(&moqt::RequestError {
                code: moqt::REQUEST_ERROR_NOT_SUPPORTED,
                retry_interval: 0,
                reason: "SUBSCRIBE parameters are not supported".into(),
            })?)
            .await?;
        response.finish().await?;
        anyhow::bail!("unsupported SUBSCRIBE parameters");
    }
    let track_alias = 1;
    let subscriber_id = {
        let mut next = state.next_subscriber_id.lock().await;
        let id = *next;
        *next += 1;
        id
    };
    let Some(subscriber) = state
        .try_add_subscriber(subscriber_id, namespace.clone(), track.clone())
        .await
    else {
        response
            .write_all(&moqt::encode_request_error(&moqt::RequestError {
                code: moqt::REQUEST_ERROR_NOT_SUPPORTED,
                retry_interval: 1_000,
                reason: "relay subscriber limit reached".into(),
            })?)
            .await?;
        response.finish().await?;
        anyhow::bail!("relay subscriber limit reached");
    };
    let queue = Arc::clone(&subscriber.queue);
    let cursor = Arc::clone(&subscriber.cursor);
    if let Err(error) = response
        .write_all(&moqt::encode_subscribe_ok(track_alias)?)
        .await
    {
        state.remove_subscriber(subscriber_id).await;
        return Err(error.into());
    }
    info!(
        subscriber_id,
        track = %track.0,
        "Relay subscriber connected"
    );
    {
        let mut stats = state.stats.lock().await;
        stats.subscriber_connections += 1;
        stats.active_subscribers += 1;
    }

    // Historical objects are deliberately not sent as part of SUBSCRIBE.
    // Each subsequent bidi stream is dispatched by its first request message;
    // FETCH therefore cannot race with another accept_bi() consumer.
    let fetch_connection = connection.clone();
    let fetch_catalog = Arc::clone(&state);
    let fetch_namespace = namespace.clone();
    let fetch_track = track.clone();
    let fetch_request_ids = Arc::new(Mutex::new(std::collections::HashSet::from([
        request.request_id
    ])));
    let fetch_task = tokio::spawn(async move {
        while let Ok((mut response, mut request_stream)) = fetch_connection.accept_bi().await {
            let Ok(bytes) = read_all_stream(&mut request_stream).await else {
                continue;
            };
            match moqt::decode_fetch(&bytes) {
                Ok(fetch) => {
                    let request_id = match &fetch {
                        moqt::Fetch::Standalone { request_id, .. }
                        | moqt::Fetch::RelativeJoining { request_id, .. }
                        | moqt::Fetch::AbsoluteJoining { request_id, .. } => *request_id,
                    };
                    let valid_request_id = {
                        let mut request_ids = fetch_request_ids.lock().await;
                        request_id & 1 == 0
                            && !request_ids.contains(&request_id)
                            // The set also contains the original SUBSCRIBE
                            // ID so it cannot be reused as a FETCH ID.
                            && request_ids.len().saturating_sub(1)
                                < fetch_catalog.limits.max_fetch_requests_per_subscriber
                            && request_ids.insert(request_id)
                    };
                    if !valid_request_id {
                        let _ = send_fetch_error(
                            &mut response,
                            moqt::REQUEST_ERROR_NOT_SUPPORTED,
                            "invalid or duplicate client request ID",
                        )
                        .await;
                        continue;
                    }
                    let _ = handle_fetch_request(
                        &fetch_connection,
                        &fetch_catalog,
                        &fetch_namespace,
                        &fetch_track,
                        &mut response,
                        fetch,
                    )
                    .await;
                }
                Err(_) => {
                    let _ = response
                        .write_all(
                            &moqt::encode_request_error(&moqt::RequestError {
                                code: moqt::REQUEST_ERROR_NOT_SUPPORTED,
                                retry_interval: 0,
                                reason: "subscriber session accepts FETCH after SUBSCRIBE".into(),
                            })
                            .unwrap_or_default(),
                        )
                        .await;
                    let _ = response.finish().await;
                }
            }
        }
    });

    let mut sent_streams = 0_u64;
    let mut stream: Option<wtransport::stream::SendStream> = None;
    let mut waiting_for_keyframe = false;
    while let Some(object) = queue.pop(&cursor).await {
        let priority = object.header.priority;
        let datagram = object.header.payload_kind == moqcast_core::PayloadKind::EncodedAudioBatch;
        let frame_result = if datagram {
            object
                .to_object_datagram(track_alias)
                .and_then(|object| moqt::encode_object_datagram(&object))
        } else {
            object
                .to_subgroup(track_alias)
                .and_then(|group| moqt::encode_subgroup(&group))
        };
        let Ok(frame): Result<Vec<u8>, _> = frame_result else {
            continue;
        };
        if datagram {
            if let Err(error) = connection.send_datagram(&frame) {
                warn!(subscriber_id, %error, "subscriber datagram send failed; dropping unreliable object");
                record_datagram_fanout_failure(&state, &namespace, &track).await;
                continue;
            }
        } else {
            if waiting_for_keyframe && priority == ObjectPriority::VideoDelta {
                let (dropped_delta, dropped_non_delta) = cursor.record_dropped_object(priority);
                record_subscriber_stream_recovery(
                    &state,
                    &namespace,
                    &track,
                    dropped_delta,
                    dropped_non_delta,
                    false,
                )
                .await;
                continue;
            }
            if priority == ObjectPriority::VideoKeyframe {
                if let Some(mut previous_stream) = stream.take() {
                    // A keyframe starts a self-contained GOP. For live playback,
                    // bytes from the previous reliable stream are stale once the
                    // replacement GOP exists, so reset them instead of letting
                    // QUIC deliver old media ahead of the new keyframe.
                    let _ = previous_stream
                        .reset(wtransport::VarInt::from_u32(SUBSCRIBER_STREAM_RESET_CODE));
                }
                waiting_for_keyframe = false;
            }
            if stream.is_none() {
                stream = match connection.open_uni().await {
                    Ok(opening) => match opening.await {
                        Ok(stream) => {
                            sent_streams += 1;
                            Some(stream)
                        }
                        Err(error) => {
                            warn!(subscriber_id, %error, "subscriber stream open failed");
                            break;
                        }
                    },
                    Err(error) => {
                        warn!(subscriber_id, %error, "subscriber stream open failed");
                        break;
                    }
                };
            }
            let write_result = {
                let Some(active_stream) = stream.as_mut() else {
                    break;
                };
                timeout(
                    SUBSCRIBER_STREAM_WRITE_TIMEOUT,
                    active_stream.write_all(&frame),
                )
                .await
            };
            match write_result {
                Ok(Ok(())) => continue,
                Ok(Err(error)) => {
                    warn!(
                        subscriber_id,
                        %error,
                        "subscriber stream write failed; replacing media stream"
                    );
                }
                Err(_) => {
                    warn!(
                        subscriber_id,
                        timeout_ms = SUBSCRIBER_STREAM_WRITE_TIMEOUT.as_millis(),
                        "subscriber stream write exceeded live latency budget; resetting stale stream"
                    );
                }
            }
            if let Some(mut stale_stream) = stream.take() {
                let _ =
                    stale_stream.reset(wtransport::VarInt::from_u32(SUBSCRIBER_STREAM_RESET_CODE));
            }
            let (dropped_delta, dropped_non_delta) = cursor.record_dropped_object(priority);
            record_subscriber_stream_recovery(
                &state,
                &namespace,
                &track,
                dropped_delta,
                dropped_non_delta,
                true,
            )
            .await;
            waiting_for_keyframe = true;
            continue;
        }
    }
    if let Some(mut stream) = stream {
        let _ = stream.finish().await;
    }
    fetch_task.abort();
    let _ = fetch_task.await;

    // SUBSCRIBE's response direction remains open until the publisher has
    // stopped all data delivery.  This is the draft-18 PUBLISH_DONE
    // lifecycle; late-opening subgroup streams are accounted for by the
    // stream count.
    let _ = response
        .write_all(&moqt::encode_publish_done(&moqt::PublishDone {
            status_code: moqt::PUBLISH_DONE_TRACK_ENDED,
            stream_count: sent_streams,
            reason: "subscription ended".into(),
        })?)
        .await;
    let _ = response.finish().await;

    let removed = state.remove_subscriber(subscriber_id).await.is_some();
    if removed {
        let mut stats = state.stats.lock().await;
        stats.active_subscribers = stats.active_subscribers.saturating_sub(1);
    }
    info!(subscriber_id, "Relay subscriber disconnected");
    Ok(())
}

async fn record_subscriber_stream_recovery(
    state: &Arc<RelayState>,
    namespace: &Namespace,
    track: &TrackName,
    dropped_delta: u64,
    dropped_non_delta: u64,
    slow_event: bool,
) {
    let mut stats = state.stats.lock().await;
    stats.subscriber_queue_dropped_delta += dropped_delta;
    stats.subscriber_queue_dropped_non_delta += dropped_non_delta;
    if slow_event {
        stats.slow_subscribers += 1;
    }
    let namespace_path = namespace.as_moq_path();
    let track_stats = stats
        .tracks
        .entry(format!("{namespace_path}/track/{}", track.0))
        .or_insert_with(|| RelayTrackStats {
            namespace: namespace_path,
            track: track.0.clone(),
            ..RelayTrackStats::default()
        });
    track_stats.subscriber_queue_dropped_delta += dropped_delta;
    track_stats.subscriber_queue_dropped_non_delta += dropped_non_delta;
    if slow_event {
        track_stats.slow_subscribers += 1;
    }
}

async fn record_datagram_fanout_failure(
    state: &Arc<RelayState>,
    namespace: &Namespace,
    track: &TrackName,
) {
    let mut stats = state.stats.lock().await;
    stats.fanout_datagram_send_failures += 1;
    let namespace = namespace.as_moq_path();
    let track_stats = stats
        .tracks
        .entry(format!("{namespace}/track/{}", track.0))
        .or_insert_with(|| RelayTrackStats {
            namespace,
            track: track.0.clone(),
            ..RelayTrackStats::default()
        });
    track_stats.fanout_datagram_send_failures += 1;
}

async fn handle_fetch_request(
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
                .catalog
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
                .catalog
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
        let catalog = state.catalog.lock().await;
        (
            catalog.fetch_range(
                &namespace,
                &track,
                (start.group_id, start.object_id),
                (requested_end.group_id, requested_end.object_id),
            ),
            catalog.largest_location(&namespace, &track),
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
            object.header.timing.relay_fanout_timestamp_us = wall_clock_timestamp_us();
            object.to_subgroup(0).ok()
        })
        .collect::<Vec<_>>();
    let bytes = moqt::encode_fetch_stream(request_id, &fetched)?;
    let mut stream = connection.open_uni().await?.await?;
    stream.write_all(&bytes).await?;
    stream.finish().await?;
    Ok(())
}

async fn send_fetch_error(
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

#[cfg(test)]
mod tests {
    use moqcast_core::{ObjectPriority, TrackName};
    use moqcast_transport::MediaObject;

    #[test]
    fn video_delta_uses_reliable_stream_delivery() {
        let object = MediaObject {
            header: moqcast_core::MediaObjectHeader {
                track: TrackName("camera/main/video".to_string()),
                group_id: 1,
                object_id: 0,
                sequence: 1,
                timing: moqcast_core::MediaObjectTiming::legacy(1),
                duration_us: None,
                priority: ObjectPriority::VideoDelta,
                payload_kind: moqcast_core::PayloadKind::EncodedVideoChunk,
            },
            payload: vec![1, 2, 3],
        };

        assert_eq!(
            object.header.priority.delivery(),
            moqcast_core::ObjectDelivery::ReliableStream
        );
    }
}
