//! Publisher control requests and namespace lifecycle ownership.

use super::{
    connection::{read_control_message, read_request, MoqtControlStreams},
    publisher_ingest::{handle_publisher_data_streams, handle_publisher_datagrams},
    RelayState,
};
use moqcast_core::{Namespace, TrackName};
use moqcast_transport::moqt;
use std::{collections::HashMap, sync::Arc};
use tokio::sync::Mutex;
use tracing::{info, warn};

pub(super) async fn handle_publisher(
    connection: wtransport::Connection,
    state: Arc<RelayState>,
    namespace: Namespace,
    control_streams: MoqtControlStreams,
) -> anyhow::Result<()> {
    if !state.try_activate_publisher(&namespace).await {
        warn!(namespace = %namespace.as_moq_path(), "rejecting duplicate publisher for namespace");
        anyhow::bail!("relay already has an active publisher for this namespace");
    }

    let result = handle_publisher_connection(
        connection,
        Arc::clone(&state),
        namespace.clone(),
        control_streams,
    )
    .await;

    let cleared = state.deactivate_publisher(&namespace).await;
    info!(namespace = %namespace.as_moq_path(), cleared, "publisher disconnected; cleared replay groups");
    result
}

async fn handle_publisher_connection(
    connection: wtransport::Connection,
    state: Arc<RelayState>,
    namespace: Namespace,
    _control_streams: MoqtControlStreams,
) -> anyhow::Result<()> {
    let (mut response, mut request_stream) = connection.accept_bi().await?;
    let (kind, request) = read_request(&mut request_stream).await?;
    let mut request_ids = std::collections::HashSet::new();
    if kind != moqt::PUBLISH {
        response
            .write_all(&moqt::encode_request_error(&moqt::RequestError {
                code: moqt::REQUEST_ERROR_NOT_SUPPORTED,
                retry_interval: 0,
                reason: "publisher sessions require PUBLISH".into(),
            })?)
            .await?;
        response.finish().await?;
        anyhow::bail!("publisher opened non-PUBLISH request stream");
    }
    if request.namespace != namespace {
        response
            .write_all(&moqt::encode_request_error(&moqt::RequestError {
                code: moqt::REQUEST_ERROR_UNAUTHORIZED,
                retry_interval: 0,
                reason: "PUBLISH namespace does not match authenticated token".into(),
            })?)
            .await?;
        response.finish().await?;
        anyhow::bail!("PUBLISH namespace does not match the authenticated token");
    }
    let track_alias = request
        .track_alias
        .ok_or_else(|| anyhow::anyhow!("PUBLISH has no alias"))?;
    if request.request_id & 1 != 0 {
        response
            .write_all(&moqt::encode_request_error(&moqt::RequestError {
                code: moqt::REQUEST_ERROR_NOT_SUPPORTED,
                retry_interval: 0,
                reason: "client request IDs must be even".into(),
            })?)
            .await?;
        response.finish().await?;
        anyhow::bail!("invalid PUBLISH request ID");
    }
    if !request_ids.insert(request.request_id) {
        anyhow::bail!("duplicate MOQT request ID {}", request.request_id);
    }
    if request
        .parameters
        .iter()
        .any(|parameter| parameter.kind != 0x03)
        || !request.track_properties.is_empty()
    {
        response
            .write_all(&moqt::encode_request_error(&moqt::RequestError {
                code: moqt::REQUEST_ERROR_NOT_SUPPORTED,
                retry_interval: 0,
                reason: "PUBLISH parameters or Track Properties are not supported".into(),
            })?)
            .await?;
        response.finish().await?;
        anyhow::bail!("unsupported PUBLISH options");
    }
    if !state
        .try_register_published_track(&namespace, &request.track)
        .await
    {
        response
            .write_all(&moqt::encode_request_error(&moqt::RequestError {
                code: moqt::REQUEST_ERROR_NOT_SUPPORTED,
                retry_interval: 1_000,
                reason: "relay track limit reached for namespace".into(),
            })?)
            .await?;
        response.finish().await?;
        anyhow::bail!("relay track limit reached for namespace");
    }
    let aliases = Arc::new(Mutex::new(HashMap::from([(
        track_alias,
        request.track.clone(),
    )])));
    response.write_all(&moqt::encode_publish_ok()?).await?;
    response.finish().await?;
    let publish_request = wait_for_publish_done(request_stream);
    info!(namespace = %namespace.as_moq_path(), track = %request.track.0, track_alias, "accepted MOQT PUBLISH");

    let controls = connection.clone();
    let control_aliases = Arc::clone(&aliases);
    let control_request_ids = Arc::new(Mutex::new(request_ids));
    let control_namespace = namespace.clone();
    let control_state = Arc::clone(&state);
    let control_task = tokio::spawn(async move {
        let mut publish_requests = tokio::task::JoinSet::new();
        while let Ok((mut response, mut request_stream)) = controls.accept_bi().await {
            let Ok((kind, request)) = read_request(&mut request_stream).await else {
                continue;
            };
            let Some(alias) = (kind == moqt::PUBLISH)
                .then_some(request.track_alias)
                .flatten()
            else {
                let _ = response
                    .write_all(
                        &moqt::encode_request_error(&moqt::RequestError {
                            code: moqt::REQUEST_ERROR_NOT_SUPPORTED,
                            retry_interval: 0,
                            reason: "publisher sessions accept PUBLISH only".into(),
                        })
                        .unwrap_or_default(),
                    )
                    .await;
                let _ = response.finish().await;
                continue;
            };
            let request_id_accepted = {
                let mut request_ids = control_request_ids.lock().await;
                request.request_id & 1 == 0
                    && request_ids.len() < control_state.limits.max_tracks_per_namespace
                    && request_ids.insert(request.request_id)
            };
            if !request_id_accepted {
                let _ = response
                    .write_all(
                        &moqt::encode_request_error(&moqt::RequestError {
                            code: moqt::REQUEST_ERROR_NOT_SUPPORTED,
                            retry_interval: 0,
                            reason: "invalid, duplicate, or over-limit client request ID".into(),
                        })
                        .unwrap_or_default(),
                    )
                    .await;
                let _ = response.finish().await;
                continue;
            }
            if request.namespace != control_namespace {
                let _ = response
                    .write_all(
                        &moqt::encode_request_error(&moqt::RequestError {
                            code: moqt::REQUEST_ERROR_UNAUTHORIZED,
                            retry_interval: 0,
                            reason: "PUBLISH namespace does not match authenticated token".into(),
                        })
                        .unwrap_or_default(),
                    )
                    .await;
                let _ = response.finish().await;
                continue;
            }
            if request
                .parameters
                .iter()
                .any(|parameter| parameter.kind != 0x03)
                || !request.track_properties.is_empty()
            {
                let _ = response
                    .write_all(
                        &moqt::encode_request_error(&moqt::RequestError {
                            code: moqt::REQUEST_ERROR_NOT_SUPPORTED,
                            retry_interval: 0,
                            reason: "PUBLISH parameters or Track Properties are not supported"
                                .into(),
                        })
                        .unwrap_or_default(),
                    )
                    .await;
                let _ = response.finish().await;
                continue;
            }
            if control_aliases.lock().await.contains_key(&alias) {
                let _ = response
                    .write_all(
                        &moqt::encode_request_error(&moqt::RequestError {
                            code: moqt::REQUEST_ERROR_NOT_SUPPORTED,
                            retry_interval: 0,
                            reason: "duplicate track alias".into(),
                        })
                        .unwrap_or_default(),
                    )
                    .await;
                let _ = response.finish().await;
                continue;
            }
            if control_aliases.lock().await.len() >= control_state.limits.max_tracks_per_namespace {
                let _ = response
                    .write_all(
                        &moqt::encode_request_error(&moqt::RequestError {
                            code: moqt::REQUEST_ERROR_NOT_SUPPORTED,
                            retry_interval: 1_000,
                            reason: "relay publish alias limit reached for namespace".into(),
                        })
                        .unwrap_or_default(),
                    )
                    .await;
                let _ = response.finish().await;
                continue;
            }
            if !control_state
                .try_register_published_track(&control_namespace, &request.track)
                .await
            {
                let _ = response
                    .write_all(
                        &moqt::encode_request_error(&moqt::RequestError {
                            code: moqt::REQUEST_ERROR_NOT_SUPPORTED,
                            retry_interval: 1_000,
                            reason: "relay track limit reached for namespace".into(),
                        })
                        .unwrap_or_default(),
                    )
                    .await;
                let _ = response.finish().await;
                continue;
            }
            control_aliases
                .lock()
                .await
                .insert(alias, request.track.clone());
            if response
                .write_all(&moqt::encode_publish_ok().unwrap_or_default())
                .await
                .is_err()
            {
                break;
            }
            let _ = response.finish().await;
            info!(
                namespace = %control_namespace.as_moq_path(),
                track = %request.track.0,
                track_alias = alias,
                "accepted additional MOQT PUBLISH"
            );
            publish_requests.spawn(wait_for_publish_done(request_stream));
        }
    });
    // The initial PUBLISH request stream owns this publisher session. Data,
    // datagram and additional-PUBLISH tasks are children and are always
    // stopped before namespace ownership is released.
    let data_connection = connection.clone();
    let data_state = Arc::clone(&state);
    let data_namespace = namespace.clone();
    let data_aliases = Arc::clone(&aliases);
    let data_task = tokio::spawn(async move {
        handle_publisher_data_streams(data_connection, data_state, data_namespace, data_aliases)
            .await
    });
    let datagram_task = tokio::spawn(handle_publisher_datagrams(
        connection, state, namespace, aliases,
    ));
    let _ = publish_request.await;
    control_task.abort();
    data_task.abort();
    datagram_task.abort();
    let _ = control_task.await;
    let _ = data_task.await;
    let _ = datagram_task.await;
    Ok(())
}

async fn wait_for_publish_done(
    mut stream: wtransport::stream::RecvStream,
) -> Option<moqt::PublishDone> {
    loop {
        let message = read_control_message(&mut stream).await.ok()?;
        if let Ok(done) = moqt::decode_publish_done(&message) {
            return Some(done);
        }
    }
}
