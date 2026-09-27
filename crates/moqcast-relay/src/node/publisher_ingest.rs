//! Publisher object stream and datagram ingest loops.

use super::{
    fanout::{ingest_and_broadcast_object, record_datagram_ingest},
    RelayState,
};
use moqcast_core::{Namespace, TrackName};
use moqcast_transport::{moqt, MediaObject};
use std::{collections::HashMap, sync::Arc, time::Instant};
use tokio::sync::Mutex;
use tracing::{info, warn};

pub(super) async fn handle_publisher_data_streams(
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

pub(super) async fn handle_publisher_datagrams(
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
