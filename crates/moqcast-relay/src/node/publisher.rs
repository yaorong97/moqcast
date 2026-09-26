use super::{
    connection::{read_control_message, read_request, MoqtControlStreams},
    fanout::{ingest_and_broadcast_object, record_datagram_ingest},
    RelayState,
};
use moqcast_core::{Namespace, TrackName};
use moqcast_transport::{moqt, MediaObject};
use std::{collections::HashMap, sync::Arc, time::Instant};
use tokio::sync::Mutex;
use tracing::{info, warn};

pub(super) async fn try_acquire_publisher(state: &RelayState, namespace: &Namespace) -> bool {
    state
        .active_publisher_namespaces
        .lock()
        .await
        .insert(namespace.as_moq_path())
}

pub(super) async fn release_publisher(state: &RelayState, namespace: &Namespace) {
    state
        .active_publisher_namespaces
        .lock()
        .await
        .remove(&namespace.as_moq_path());
}

pub(super) async fn handle_publisher(
    connection: wtransport::Connection,
    state: Arc<RelayState>,
    namespace: Namespace,
    control_streams: MoqtControlStreams,
) -> anyhow::Result<()> {
    {
        let mut stats = state.stats.lock().await;
        stats.publisher_connections += 1;
    }
    if !try_acquire_publisher(&state, &namespace).await {
        warn!(namespace = %namespace.as_moq_path(), "rejecting duplicate publisher for namespace");
        anyhow::bail!("relay already has an active publisher for this namespace");
    }

    {
        let mut stats = state.stats.lock().await;
        stats.active_publishers += 1;
    }

    let result = handle_publisher_connection(
        connection,
        Arc::clone(&state),
        namespace.clone(),
        control_streams,
    )
    .await;

    {
        let mut stats = state.stats.lock().await;
        stats.active_publishers = stats.active_publishers.saturating_sub(1);
    }
    let cleared = state.catalog.lock().await.clear_namespace(&namespace);
    state
        .stats
        .lock()
        .await
        .clear_namespace_tracks(&namespace.as_moq_path());
    state.clear_published_tracks(&namespace).await;
    release_publisher(&state, &namespace).await;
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
    let publish_request = tokio::spawn(wait_for_publish_done(request_stream));
    info!(namespace = %namespace.as_moq_path(), track = %request.track.0, track_alias, "accepted MOQT PUBLISH");

    let controls = connection.clone();
    let control_aliases = Arc::clone(&aliases);
    let control_request_ids = Arc::new(Mutex::new(request_ids));
    let control_namespace = namespace.clone();
    let control_state = Arc::clone(&state);
    tokio::spawn(async move {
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
            if request.request_id & 1 != 0
                || !control_request_ids.lock().await.insert(request.request_id)
            {
                let _ = response
                    .write_all(
                        &moqt::encode_request_error(&moqt::RequestError {
                            code: moqt::REQUEST_ERROR_NOT_SUPPORTED,
                            retry_interval: 0,
                            reason: "invalid or duplicate client request ID".into(),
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
            tokio::spawn(wait_for_publish_done(request_stream));
        }
    });
    // Receiving datagrams and unidirectional streams are independent.  Do
    // not use `select!`: a transient end in one direction must not cancel the
    // other half of an active PUBLISH subscription.
    let data_connection = connection.clone();
    let data_state = Arc::clone(&state);
    let data_namespace = namespace.clone();
    let data_aliases = Arc::clone(&aliases);
    let data = tokio::spawn(async move {
        handle_publisher_data_streams(data_connection, data_state, data_namespace, data_aliases)
            .await
    });
    let datagrams = handle_publisher_datagrams(connection, state, namespace, aliases).await;
    let _ = publish_request.await;
    data.abort();
    let _ = data.await;
    datagrams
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

async fn handle_publisher_data_streams(
    connection: wtransport::Connection,
    state: Arc<RelayState>,
    namespace: Namespace,
    aliases: Arc<Mutex<HashMap<u64, TrackName>>>,
) -> anyhow::Result<()> {
    let mut total_objects = 0_usize;
    let mut total_bytes = 0_usize;
    let mut last_log_at = Instant::now();
    let mut interval_objects = 0_usize;
    let mut interval_bytes = 0_usize;

    loop {
        let mut stream = match connection.accept_uni().await {
            Ok(stream) => stream,
            Err(error) => {
                info!(%error, "publisher uni stream accept ended");
                break;
            }
        };
        let mut buffer = Vec::new();
        let mut read_buffer = vec![0_u8; 16 * 1024];
        loop {
            let read = match stream.read(&mut read_buffer).await {
                Ok(Some(read)) => read,
                Ok(None) => break,
                Err(error) => {
                    warn!(%error, "failed to read publisher uni stream");
                    break;
                }
            };
            buffer.extend_from_slice(&read_buffer[..read]);
            loop {
                let (subgroup, consumed) = match moqt::decode_subgroup_prefix(&buffer) {
                    Ok(decoded) => decoded,
                    Err(moqcast_transport::TransportError::IncompleteFrame) => break,
                    Err(error) => {
                        warn!(%error, bytes = buffer.len(), "failed to decode publisher subgroup");
                        buffer.clear();
                        break;
                    }
                };
                buffer.drain(..consumed);
                let Some(track) = aliases.lock().await.get(&subgroup.track_alias).cloned() else {
                    warn!(
                        track_alias = subgroup.track_alias,
                        "dropping MOQT subgroup with unknown track alias"
                    );
                    continue;
                };
                let object = MediaObject::from_subgroup(track.clone(), subgroup)?;
                total_bytes += consumed;
                interval_bytes += consumed;
                ingest_and_broadcast_object(&state, &namespace, object, consumed).await;
                total_objects += 1;
                interval_objects += 1;
                if last_log_at.elapsed().as_secs_f32() >= 1.0 {
                    info!(
                        interval_objects,
                        interval_bytes,
                        total_objects,
                        total_bytes,
                        "ingested MOQT subgroup objects"
                    );
                    interval_objects = 0;
                    interval_bytes = 0;
                    last_log_at = Instant::now();
                }
            }
            if buffer.len() > 16 * 1024 * 1024 {
                warn!(
                    bytes = buffer.len(),
                    "publisher uni stream buffer exceeded limit"
                );
                break;
            }
        }
    }

    info!(total_objects, total_bytes, "MOQT PUBLISH connection closed");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::RelayState;
    use moqcast_core::Namespace;

    fn namespace(room_id: &str, publisher_id: &str) -> Namespace {
        Namespace {
            tenant_id: "demo".to_string(),
            room_id: moqcast_core::RoomId(room_id.to_string()),
            publisher_id: moqcast_core::UserId(publisher_id.to_string()),
        }
    }

    #[tokio::test]
    async fn publisher_lock_is_scoped_to_namespace() {
        let state = RelayState::default();
        let first = namespace("room-a", "publisher-a");
        let other_room = namespace("room-b", "publisher-a");
        let duplicate = namespace("room-a", "publisher-a");

        assert!(try_acquire_publisher(&state, &first).await);
        assert!(try_acquire_publisher(&state, &other_room).await);
        assert!(!try_acquire_publisher(&state, &duplicate).await);
        release_publisher(&state, &first).await;
        assert!(try_acquire_publisher(&state, &duplicate).await);
    }
}

async fn handle_publisher_datagrams(
    connection: wtransport::Connection,
    state: Arc<RelayState>,
    namespace: Namespace,
    aliases: Arc<Mutex<HashMap<u64, TrackName>>>,
) -> anyhow::Result<()> {
    loop {
        let datagram = match connection.receive_datagram().await {
            Ok(datagram) => datagram,
            Err(error) => {
                info!(%error, "publisher datagram receive ended");
                break;
            }
        };
        let bytes = datagram.payload();
        let object_datagram = match moqt::decode_object_datagram(&bytes) {
            Ok(object_datagram) => object_datagram,
            Err(error) => {
                warn!(%error, bytes = bytes.len(), "dropping invalid publisher datagram");
                continue;
            }
        };
        let Some(track) = aliases
            .lock()
            .await
            .get(&object_datagram.track_alias)
            .cloned()
        else {
            warn!(
                track_alias = object_datagram.track_alias,
                "dropping MOQT datagram with unknown track alias"
            );
            continue;
        };
        let object = MediaObject::from_object_datagram(track, object_datagram)?;
        record_datagram_ingest(&state, &namespace, &object.header.track, bytes.len() as u64).await;
        ingest_and_broadcast_object(&state, &namespace, object, bytes.len()).await;
    }
    Ok(())
}
