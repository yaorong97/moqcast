//! Publisher object stream and datagram ingest loops.

use super::{fanout::ingest_object, RelayState};
use moqcast_core::{Namespace, TrackName};
use moqcast_transport::{media::MediaObject, moqt};
use std::{collections::HashMap, sync::Arc, time::Instant};
use tokio::{sync::Mutex, task::JoinSet};
use tracing::{info, warn};

// Bound readers (and their staged media) per publisher. At capacity the sole
// acceptor stops accepting; QUIC applies backpressure to additional streams.
const MAX_PUBLISHER_STREAM_READERS: usize = 64;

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

    let mut readers = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            error = connection.closed() => {
                info!(%error, "publisher connection closed");
                break;
            }
            completed = readers.join_next(), if !readers.is_empty() => {
                match completed {
                    Some(Ok(Ok(consumed))) => {
                        total_objects += 1;
                        total_bytes += consumed;
                        interval_objects += 1;
                        interval_bytes += consumed;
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
                    Some(Ok(Err(error))) => warn!(%error, "dropping invalid publisher uni stream"),
                    Some(Err(error)) => warn!(%error, "publisher uni stream reader failed"),
                    None => {}
                }
            }
            accepted = connection.accept_uni(), if readers.len() < MAX_PUBLISHER_STREAM_READERS => {
                match accepted {
                    Ok(stream) => {
                        readers.spawn(read_stream_object(
                            stream,
                            Arc::clone(&state),
                            namespace.clone(),
                            Arc::clone(&aliases),
                        ));
                    }
                    Err(error) => {
                        info!(%error, "publisher uni stream accept ended");
                        break;
                    }
                }
            }
        }
    }
    // Dropping the JoinSet also aborts children if this supervisor is cancelled.
    readers.abort_all();
    while readers.join_next().await.is_some() {}

    info!(total_objects, total_bytes, "MOQT PUBLISH connection closed");
    Ok(())
}

async fn read_stream_object(
    mut stream: wtransport::RecvStream,
    state: Arc<RelayState>,
    namespace: Namespace,
    aliases: Arc<Mutex<HashMap<u64, TrackName>>>,
) -> anyhow::Result<usize> {
    let mut decoder = moqt::IncrementalSubgroupDecoder::new();
    let mut read_buffer = vec![0_u8; 16 * 1024];
    let mut staged = None;
    while let Some(read) = stream.read(&mut read_buffer).await? {
        let aliases_guard = aliases.lock().await;
        let subgroups = decoder.push_with(&read_buffer[..read], |subgroup| {
            let track = aliases_guard
                .get(&subgroup.track_alias)
                .cloned()
                .ok_or_else(|| {
                    anyhow::anyhow!("unknown publisher track alias {}", subgroup.track_alias)
                })?;
            // Convert the borrowed payload directly into the final media allocation.
            Ok::<_, anyhow::Error>(MediaObject::from_subgroup_ref(track, subgroup)?)
        });
        drop(aliases_guard);
        for (object, consumed) in subgroups? {
            anyhow::ensure!(staged.is_none(), "multiple objects on publisher uni stream");
            staged = Some((object?, consumed));
        }
    }
    // A decoded prefix is not an ingestable object until clean EOF. This rejects
    // trailing bytes, another header, truncation, and resets without fanout.
    decoder.finish()?;
    let (object, consumed) = staged.ok_or_else(|| anyhow::anyhow!("empty publisher uni stream"))?;
    ingest_object(&state, &namespace, object, consumed).await;
    Ok(consumed)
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
        let object = match MediaObject::from_object_datagram(track, object_datagram) {
            Ok(object) => object,
            Err(error) => {
                warn!(%error, bytes = bytes.len(), "dropping invalid publisher datagram media");
                continue;
            }
        };
        state.stats.lock().await.record_datagram_ingest(
            &namespace,
            &object.header.track,
            bytes.len() as u64,
        );
        ingest_object(&state, &namespace, object, bytes.len()).await;
    }
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    use moqcast_core::{
        MediaObjectHeader, MediaObjectTiming, ObjectPriority, PayloadKind, RoomId, UserId,
    };
    use std::time::Duration;
    use tokio::time::timeout;
    use wtransport::{ClientConfig, Endpoint, Identity, ServerConfig};

    async fn loopback() -> anyhow::Result<(
        Endpoint<wtransport::endpoint::endpoint_side::Server>,
        Endpoint<wtransport::endpoint::endpoint_side::Client>,
        wtransport::Connection,
        wtransport::Connection,
    )> {
        let server = Endpoint::server(
            ServerConfig::builder()
                .with_bind_address("127.0.0.1:0".parse()?)
                .with_identity(Identity::self_signed(["localhost", "127.0.0.1"])?)
                .build(),
        )?;
        let client = Endpoint::client(
            ClientConfig::builder()
                .with_bind_default()
                .with_no_cert_validation()
                .build(),
        )?;
        let (accepted, connected) = tokio::join!(
            async { server.accept().await.await?.accept().await },
            client.connect(format!("https://{}/moq", server.local_addr()?)),
        );
        Ok((server, client, accepted?, connected?))
    }

    fn namespace() -> Namespace {
        Namespace {
            tenant_id: "test".into(),
            room_id: RoomId("ingest".into()),
            publisher_id: UserId("publisher".into()),
        }
    }

    fn aliases() -> Arc<Mutex<HashMap<u64, TrackName>>> {
        Arc::new(Mutex::new(HashMap::from([(7, TrackName("video".into()))])))
    }

    fn object(id: u64) -> MediaObject {
        MediaObject {
            header: MediaObjectHeader {
                track: TrackName("video".into()),
                group_id: id,
                object_id: 0,
                sequence: id,
                timing: MediaObjectTiming::legacy(1),
                duration_us: None,
                priority: ObjectPriority::VideoKeyframe,
                payload_kind: PayloadKind::EncodedVideoChunk,
            },
            payload: vec![7; 32],
        }
    }

    async fn wait_for_objects(state: &RelayState, count: u64) -> anyhow::Result<()> {
        timeout(Duration::from_secs(3), async {
            loop {
                if state.stats.lock().await.ingested_objects >= count {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await?;
        assert_eq!(state.stats.lock().await.ingested_objects, count);
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_readers_stage_until_eof_and_release_on_close() -> anyhow::Result<()> {
        timeout(Duration::from_secs(15), async {
            let (_server, _client, server_connection, connection) = loopback().await?;
            let state = Arc::new(RelayState::default());
            let aliases = aliases();
            let weak_state = Arc::downgrade(&state);
            let weak_aliases = Arc::downgrade(&aliases);
            let handler = tokio::spawn(run_stream_ingest(
                server_connection,
                Arc::clone(&state),
                namespace(),
                Arc::clone(&aliases),
            ));
            // Leave a complete object open. A later stream must be ingested
            // independently, while this prefix must not reach stats or replay.
            let mut stalled = connection.open_uni().await?.await?;
            stalled.write_all(&object(0).encode_subgroup(7)?).await?;
            let mut invalid = connection.open_uni().await?.await?;
            let mut bad = object(1).to_subgroup(7)?;
            bad.payload = vec![0xff];
            invalid.write_all(&moqt::encode_subgroup(&bad)?).await?;
            invalid.finish().await?;
            for id in 2..6 {
                let mut stream = connection.open_uni().await?.await?;
                stream.write_all(&object(id).encode_subgroup(7)?).await?;
                stream.finish().await?;
                wait_for_objects(&state, id - 1).await?;
            }
            assert_eq!(
                state
                    .replay_cache
                    .lock()
                    .await
                    .object_count(&namespace(), &TrackName("video".into())),
                4
            );
            stalled.finish().await?;
            wait_for_objects(&state, 5).await?;

            // Keep the reader set full and make sure connection.closed() can
            // still stop the supervisor without any new incoming streams.
            let mut open = Vec::new();
            for _ in 0..MAX_PUBLISHER_STREAM_READERS {
                let mut stream = connection.open_uni().await?.await?;
                stream.write_all(&object(10).encode_subgroup(7)?).await?;
                open.push(stream);
            }
            timeout(Duration::from_secs(3), async {
                while Arc::strong_count(&aliases) != MAX_PUBLISHER_STREAM_READERS + 2 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await?;
            let mut queued = connection.open_uni().await?.await?;
            queued.write_all(&object(11).encode_subgroup(7)?).await?;
            queued.finish().await?;
            tokio::time::sleep(Duration::from_millis(30)).await;
            assert_eq!(state.stats.lock().await.ingested_objects, 5);
            assert_eq!(
                Arc::strong_count(&aliases),
                MAX_PUBLISHER_STREAM_READERS + 2
            );
            open.pop().expect("full reader set").finish().await?;
            wait_for_objects(&state, 7).await?;
            let mut replacement = connection.open_uni().await?.await?;
            replacement
                .write_all(&object(12).encode_subgroup(7)?)
                .await?;
            open.push(replacement);
            timeout(Duration::from_secs(3), async {
                while Arc::strong_count(&aliases) != MAX_PUBLISHER_STREAM_READERS + 2 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await?;
            connection.close(wtransport::VarInt::from_u32(0), b"test complete");
            timeout(Duration::from_secs(3), handler).await???;
            drop(state);
            drop(aliases);
            assert!(weak_state.upgrade().is_none());
            assert!(weak_aliases.upgrade().is_none());
            Ok::<_, anyhow::Error>(())
        })
        .await?
    }

    #[tokio::test]
    async fn invalid_streams_never_ingest_staged_media() -> anyhow::Result<()> {
        timeout(Duration::from_secs(15), async {
            let (_server, _client, server_connection, connection) = loopback().await?;
            let state = Arc::new(RelayState::default());
            let aliases = aliases();
            let valid = object(0).encode_subgroup(7)?;
            let mut invalid_media = object(0).to_subgroup(7)?;
            invalid_media.payload = vec![0xff];
            let mut two_headers = valid.clone();
            two_headers.extend_from_slice(&valid);
            let mut trailing = valid.clone();
            trailing.push(0);
            let cases = [
                Vec::new(),
                valid[..2].to_vec(),
                valid[..valid.len() - 1].to_vec(),
                two_headers,
                trailing,
                moqt::encode_subgroup(&invalid_media)?,
                object(0).encode_subgroup(99)?,
                valid.clone(), // reset after a complete prefix
            ];
            for (index, bytes) in cases.iter().enumerate() {
                let reader_connection = server_connection.clone();
                let reader_state = Arc::clone(&state);
                let reader_aliases = Arc::clone(&aliases);
                let (accepted_tx, accepted_rx) = tokio::sync::oneshot::channel();
                let reader = tokio::spawn(async move {
                    let stream = reader_connection.accept_uni().await?;
                    let _ = accepted_tx.send(());
                    read_stream_object(stream, reader_state, namespace(), reader_aliases).await
                });
                let mut stream = connection.open_uni().await?.await?;
                stream.write_all(bytes).await?;
                if index == cases.len() - 1 {
                    // A reset before the WebTransport stream header arrives can
                    // prevent accept_uni from ever seeing this stream.
                    timeout(Duration::from_secs(3), accepted_rx).await??;
                    tokio::time::sleep(Duration::from_millis(30)).await;
                    stream.reset(wtransport::VarInt::from_u32(1))?;
                } else {
                    stream.finish().await?;
                }
                assert!(
                    timeout(Duration::from_secs(3), reader).await??.is_err(),
                    "case {index}"
                );
                assert_eq!(state.stats.lock().await.ingested_objects, 0, "case {index}");
                assert_eq!(
                    state
                        .replay_cache
                        .lock()
                        .await
                        .object_count(&namespace(), &TrackName("video".into())),
                    0
                );
            }
            // Trailing bytes in a later read also invalidate the staged object.
            let reader_connection = server_connection.clone();
            let reader_state = Arc::clone(&state);
            let reader_aliases = Arc::clone(&aliases);
            let reader = tokio::spawn(async move {
                read_stream_object(
                    reader_connection.accept_uni().await?,
                    reader_state,
                    namespace(),
                    reader_aliases,
                )
                .await
            });
            let mut stream = connection.open_uni().await?.await?;
            stream.write_all(&valid).await?;
            tokio::time::sleep(Duration::from_millis(30)).await;
            assert_eq!(state.stats.lock().await.ingested_objects, 0);
            stream.write_all(&valid).await?;
            stream.finish().await?;
            assert!(reader.await?.is_err());
            assert_eq!(state.stats.lock().await.ingested_objects, 0);
            connection.close(wtransport::VarInt::from_u32(0), b"test complete");
            Ok::<_, anyhow::Error>(())
        })
        .await?
    }

    #[tokio::test]
    async fn malformed_datagram_media_does_not_stop_ingest() -> anyhow::Result<()> {
        timeout(Duration::from_secs(15), async {
            let (_server, _client, server_connection, connection) = loopback().await?;
            let state = Arc::new(RelayState::default());
            let handler = tokio::spawn(run_datagram_ingest(
                server_connection,
                Arc::clone(&state),
                namespace(),
                aliases(),
            ));
            let mut bad = object(0).to_object_datagram(7)?;
            bad.payload = vec![0xff];
            connection.send_datagram(&moqt::encode_object_datagram(&bad)?)?;
            connection.send_datagram([0xff])?;
            connection.send_datagram(&object(0).encode_object_datagram(99)?)?;
            let valid = object(1).encode_object_datagram(7)?;
            connection.send_datagram(&valid)?;
            wait_for_objects(&state, 1).await?;
            assert_eq!(state.stats.lock().await.ingested_datagram_objects, 1);
            assert_eq!(state.stats.lock().await.ingested_bytes, valid.len() as u64);
            connection.close(wtransport::VarInt::from_u32(0), b"test complete");
            timeout(Duration::from_secs(3), handler).await???;
            Ok::<_, anyhow::Error>(())
        })
        .await?
    }
}
