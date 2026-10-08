//! Publisher object stream and datagram ingest loops.

use super::{fanout::ingest_object, RelayState};
use moqcast_core::{Namespace, TrackName};
use moqcast_transport::{media::MediaObject, moqt};
use std::{collections::HashMap, sync::Arc, time::Instant};
use tokio::sync::Mutex;
use tracing::{info, warn};

pub(super) async fn run_stream_ingest(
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
        let mut buffer_start = 0usize;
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
                let (subgroup, consumed) = match moqt::decode_subgroup_prefix(
                    &buffer[buffer_start..],
                ) {
                    Ok(decoded) => decoded,
                    Err(moqcast_transport::TransportError::IncompleteFrame) => break,
                    Err(error) => {
                        warn!(%error, bytes = buffer.len(), "failed to decode publisher subgroup");
                        buffer.clear();
                        buffer_start = 0;
                        break;
                    }
                };
                buffer_start += consumed;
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
                ingest_object(&state, &namespace, object, consumed).await;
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
            if buffer_start >= 64 * 1024 || buffer_start * 2 >= buffer.len() {
                buffer.drain(..buffer_start);
                buffer_start = 0;
            }
            if buffer.len().saturating_sub(buffer_start) > 16 * 1024 * 1024 {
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

pub(super) async fn run_datagram_ingest(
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
        state.stats.lock().await.record_datagram_ingest(
            &namespace,
            &object.header.track,
            bytes.len() as u64,
        );
        ingest_object(&state, &namespace, object, bytes.len()).await;
    }
    Ok(())
}
