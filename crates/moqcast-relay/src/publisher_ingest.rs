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
        let mut decoder = moqt::IncrementalSubgroupDecoder::new();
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
            let aliases_guard = aliases.lock().await;
            let subgroups = decoder.push_with(&read_buffer[..read], |subgroup| {
                let object = aliases_guard
                    .get(&subgroup.track_alias)
                    .map(|track| MediaObject::from_subgroup_ref(track.clone(), subgroup));
                (subgroup.track_alias, object)
            });
            drop(aliases_guard);
            let subgroups = match subgroups {
                Ok(subgroups) => subgroups,
                Err(error) => {
                    warn!(%error, "failed to decode publisher subgroup");
                    continue;
                }
            };
            for ((track_alias, object), consumed) in subgroups {
                let Some(object) = object else {
                    warn!(
                        track_alias,
                        "dropping MOQT subgroup with unknown track alias"
                    );
                    continue;
                };
                let object = object?;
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
