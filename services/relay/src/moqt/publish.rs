use super::{
    control::{reject, ControlReader},
    storage::{self, DatagramFlags, Key, Registry, Stored},
    RegisterError, Session, StateUnavailable, IO_TIMEOUT,
};
use bytes::Bytes;
use moqcast_transport::moqt::{self as wire, protocol as p};
use std::sync::Arc;
use wtransport::{
    stream::{RecvStream, SendStream},
    VarInt,
};

#[derive(Clone)]
pub(super) enum TrackAlias {
    Active {
        key: Arc<Key>,
        generation: uuid::Uuid,
    },
    Retired,
}

pub(super) struct Publication {
    session: Arc<Session>,
    key: Key,
    alias: u64,
    generation: uuid::Uuid,
}

impl Publication {
    pub(super) fn register(
        session: Arc<Session>,
        key: Key,
        alias: u64,
        generation: uuid::Uuid,
        request: &p::Request,
    ) -> Result<Self, RegisterError> {
        let largest = request.parameters.iter().find_map(|p| {
            if let (9, p::ParameterValue::Location(l)) = (p.kind, &p.value) {
                Some(*l)
            } else {
                None
            }
        });
        session
            .registry()?
            .register_publication(
                &key,
                generation,
                &request.track_properties,
                largest,
                &session.state.limits,
            )
            .map_err(RegisterError::Rejected)?;
        Ok(Self {
            session,
            key,
            alias,
            generation,
        })
    }

    fn finish(&self, stream_count: u64) -> Result<(), StateUnavailable> {
        self.session
            .registry()?
            .finish_publication(&self.key, stream_count);
        Ok(())
    }

    fn completion_waiter(
        &self,
    ) -> Result<Option<tokio::sync::futures::OwnedNotified>, StateUnavailable> {
        Ok(self
            .session
            .registry()?
            .publication_waiter(&self.key, self.generation))
    }
}

impl Drop for Publication {
    fn drop(&mut self) {
        if let Ok(mut aliases) = self.session.lock(&self.session.aliases, "track aliases") {
            aliases.insert(self.alias, TrackAlias::Retired);
        }
        if let Ok(mut registry) = self.session.registry() {
            registry.unregister_publication(&self.key, self.generation);
        }
    }
}

pub(super) async fn publish(
    session: Arc<Session>,
    mut send: SendStream,
    recv: RecvStream,
    request: p::Request,
    key: Key,
) -> anyhow::Result<()> {
    if storage::validate_properties(&request.track_properties).is_err() {
        return reject(&mut send, 0x14, "track extension not supported or invalid").await;
    }
    let generation = uuid::Uuid::new_v4();
    let alias = request
        .track_alias
        .ok_or_else(|| anyhow::anyhow!("missing publish alias"))?;
    let registered = {
        let mut aliases = session.lock(&session.aliases, "track aliases")?;
        if aliases.contains_key(&alias) {
            session
                .connection
                .close(VarInt::from_u32(5), b"duplicate track alias");
            anyhow::bail!("duplicate track alias")
        }
        // Wrap the per-publish `Key` in an `Arc` exactly once and share
        // it with both `receive_objects` and `receive_datagram`. Hot datagram
        // traffic used to allocate a fresh `Key` copy per packet here —
        // rewriting the entry as `Arc<Key>` bounds the namespace+track
        // memory to a single allocation per (session, alias) lifetime.
        let result =
            Publication::register(session.clone(), key.clone(), alias, generation, &request);
        if result.is_ok() {
            aliases.insert(
                alias,
                TrackAlias::Active {
                    key: Arc::new(key.clone()),
                    generation,
                },
            );
        }
        result
    };
    let publication = match registered {
        Ok(publication) => publication,
        Err(RegisterError::Rejected(code)) => {
            return reject(&mut send, code, "publication rejected").await;
        }
        Err(RegisterError::State(error)) => return Err(error.into()),
    };
    // Wake any subscribers blocked in the rendezvous loop waiting
    // for this track entry to exist. The per-track `Notify` cannot
    // do this job because it lives on the `Track` entry which
    // didn't exist until `Publication::register` just created it;
    // subscribers that arrived before the publisher registered
    // would otherwise be turned away with `0x10`. Firing the
    // global notify here is the rendezvous counterpart of the
    // per-track wake at `REQUEST_OK` below; the per-track wake
    // covers the "drain after publish" case (track already
    // existed), this one covers the "subscriber arrived first"
    // case.
    session.state.created.notify_waiters();
    let forward = request
        .parameters
        .iter()
        .find_map(|p| {
            if p.kind == 16 {
                if let p::ParameterValue::Uint8(v) = p.value {
                    Some(v)
                } else {
                    None
                }
            } else {
                None
            }
        })
        .unwrap_or(1);
    let ack = if forward == 0 {
        vec![p::Parameter {
            kind: 16,
            value: p::ParameterValue::Uint8(1),
        }]
    } else {
        Vec::new()
    };
    send.write_all(&p::encode_request_ok(&ack, &[])?).await?;
    // Wake only the waiters for *this* track. Under the registry
    // lock so the waker (here) and the future-side waiter
    // (`subscribe`'s `track.notify.notified()`) coordinate on the
    // same `Arc<Notify>` — without the lock the `notified()`
    // handle could be picked up before the `notify_waiters()` is
    // issued and the wakeup would be lost.
    session.registry()?.notify_track(&key);
    let mut messages = ControlReader::spawn(recv);
    tokio::select! {
        _ = send.stopped() => {}
        next = messages.next() => {
            if let Ok(bytes) = next {
                if p::decode_control_type(&bytes)? != p::PUBLISH_DONE {
                    session.close_protocol("unexpected publication message");
                    anyhow::bail!("unexpected publication message");
                }
                let done = p::decode_publish_done(&bytes)?;
                publication.finish(done.stream_count)?;
                let deadline = tokio::time::Instant::now() + IO_TIMEOUT;
                while let Some(notified) = publication.completion_waiter()? {
                    tokio::select! {
                        _ = notified => {},
                        _ = tokio::time::sleep_until(deadline) => break,
                        _ = session.connection.closed() => break,
                    }
                }
            }
        }
        _ = session.connection.closed() => {}
    }
    drop(publication);
    Ok(())
}

pub(super) async fn receive_objects(
    session: Arc<Session>,
    mut recv: RecvStream,
) -> anyhow::Result<()> {
    let mut reader = wire::ChunkedSubgroupReader::new(wire::Limits::default());
    let mut chunks: [Bytes; 16] = Default::default();
    let mut publication = None;
    let mut first = true;
    // Total budget for the SubgroupHeader to be fully
    // parsed. tokio::time::timeout_at uses a wall-clock
    // deadline; bytes arriving reset the timer, but the
    // header_deadline itself does not advance, so a
    // publisher that trickles 1 B / 14s never completes
    // the header and trips the deadline after ~15s of
    // cumulative parked-and-resumed time.
    let header_deadline = tokio::time::Instant::now() + IO_TIMEOUT;
    let mut stream_guard: Option<IncomingStream> = None;
    loop {
        // Header not yet fully parsed: enforce a TOTAL
        // deadline across the cumulative active time the
        // receiver has spent reading header bytes.
        // `timeout_at` measures from a fixed wall-clock
        // instant, so a publisher that stalls for
        // IO_TIMEOUT between bytes trips the deadline
        // even if individual reads each completed in
        // microseconds. After the header is parsed, idle
        // gaps are legal MOQT and the connection-level
        // liveness backstop applies.
        let read = if publication.is_none() {
            match tokio::time::timeout_at(
                header_deadline,
                recv.quic_stream_mut().read_chunks(&mut chunks),
            )
            .await
            {
                Ok(read) => read,
                Err(_elapsed) => {
                    // Publisher opened a unidirectional
                    // object stream and never sent a
                    // complete SubgroupHeader. Treat as a
                    // protocol violation — the spawn
                    // supervisor will call close_protocol.
                    recv.stop(VarInt::from_u32(1));
                    return Err(anyhow::anyhow!(
                        "object stream header did not complete within {IO_TIMEOUT:?}"
                    ));
                }
            }
        } else {
            recv.quic_stream_mut().read_chunks(&mut chunks).await
        };
        // Keep stream resets distinct from MOQT errors at the session boundary.
        let Some(n) = read.map_err(wtransport::error::StreamReadError::from)? else {
            break;
        };
        for chunk in &mut chunks[..n] {
            let objects = reader.push(std::mem::take(chunk))?;
            let Some(header) = reader.header() else {
                continue;
            };
            let alias = header.track_alias;
            let (k, generation) = match &mut publication {
                Some(publication) => publication,
                slot => match resolve_alias(&session, alias)? {
                    Some(TrackAlias::Active { key, generation }) => slot.insert((key, generation)),
                    Some(TrackAlias::Retired) => {
                        recv.stop(VarInt::from_u32(1));
                        return Ok(());
                    }
                    None => anyhow::bail!("unknown incoming track alias"),
                },
            };
            for mut object in objects {
                // A stream can outlive its PUBLISH request. If the same session
                // replaces the publication, discard bytes from the old generation
                // without letting its cleanup path affect the replacement.
                let k_ref: &Key = k.as_ref();
                if !publication_is_current(&session, alias, k_ref, *generation)? {
                    recv.stop(VarInt::from_u32(1));
                    return Ok(());
                }
                if header.priority.is_none() {
                    object.priority = publisher_priority(&*session.registry()?, k_ref)?;
                }
                if stream_guard.is_none() {
                    let subgroup = object
                        .subgroup_id
                        .ok_or_else(|| anyhow::anyhow!("missing incoming subgroup"))?;
                    let opened = session.registry()?.open_stream(
                        k_ref,
                        *generation,
                        object.group_id,
                        subgroup,
                    );
                    if let Err(error) = opened {
                        if !publication_is_current(&session, alias, k_ref, *generation)? {
                            recv.stop(VarInt::from_u32(1));
                            return Ok(());
                        }
                        return Err(error);
                    }
                    stream_guard = Some(IncomingStream {
                        session: session.clone(),
                        key: k_ref.clone(),
                        generation: *generation,
                        group: object.group_id,
                        subgroup,
                        finished: false,
                    });
                }
                let stored = Arc::new(Stored {
                    object,
                    header: Some(header.clone()),
                    datagram: None,
                    first: first && header.first_object,
                    received: std::time::Instant::now(),
                });
                storage::validate_properties(&stored.object.properties)?;
                first = false;
                let payload_len = stored.object.payload.len() as u64;
                let ingested = session.registry()?.ingest(k_ref, *generation, stored);
                let accepted = match ingested {
                    Ok(accepted) => accepted,
                    Err(error) => {
                        if !publication_is_current(&session, alias, k_ref, *generation)? {
                            recv.stop(VarInt::from_u32(1));
                            return Ok(());
                        }
                        return Err(error);
                    }
                };
                if !accepted {
                    continue;
                }
                let mut stats = session.state.counters();
                stats.ingested_objects += 1;
                stats.ingested_bytes += payload_len;
            }
        }
    }
    reader.finish()?;
    if let Some(mut guard) = stream_guard {
        guard.finished = true;
        session.registry()?.finish_stream(
            &guard.key,
            guard.generation,
            guard.group,
            guard.subgroup,
        );
        // `finish_stream` wakes the per-track `Notify` itself; no
        // global notifier to invoke here.
    }
    Ok(())
}

fn publication_is_current(
    session: &Session,
    alias: u64,
    key: &Key,
    generation: uuid::Uuid,
) -> Result<bool, StateUnavailable> {
    Ok(matches!(
        session.lock(&session.aliases, "track aliases")?.get(&alias),
        Some(TrackAlias::Active { key: current_key, generation: current_generation })
            if **current_key == *key && *current_generation == generation
    ))
}

fn resolve_alias(session: &Session, alias: u64) -> Result<Option<TrackAlias>, StateUnavailable> {
    Ok(session
        .lock(&session.aliases, "track aliases")?
        .get(&alias)
        .cloned())
}

struct IncomingStream {
    session: Arc<Session>,
    key: Key,
    group: u64,
    subgroup: u64,
    finished: bool,
    generation: uuid::Uuid,
}
impl Drop for IncomingStream {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        if let Ok(mut registry) = self.session.registry() {
            // `reset_stream` wakes waiters when it removes the stream.
            registry.reset_stream(&self.key, self.generation, self.group, self.subgroup);
        }
    }
}
pub(super) fn receive_datagram(session: &Session, bytes: &[u8]) -> anyhow::Result<()> {
    let datagram = wire::Datagram::decode_for_storage(bytes, wire::Limits::default())?;
    match resolve_alias(session, datagram.track_alias)? {
        Some(TrackAlias::Active { key, generation }) => {
            ingest_datagram(session, &key, generation, datagram)
        }
        Some(TrackAlias::Retired) => Ok(()),
        None => anyhow::bail!("unknown datagram alias"),
    }
}

fn ingest_datagram(
    session: &Session,
    key: &Key,
    generation: uuid::Uuid,
    mut datagram: wire::Datagram<wire::StreamPayload>,
) -> anyhow::Result<()> {
    let mut registry = session.registry()?;
    if datagram.priority.is_none() {
        datagram.object.priority = match publisher_priority(&registry, key) {
            Ok(priority) => priority,
            Err(_) if !registry.owns_publication(key, generation) => return Ok(()),
            Err(error) => return Err(error),
        };
    }
    // Reuse the per-publish `Arc<Key>` from `session.aliases` rather
    // than allocating a fresh `Key` copy per datagram. Hot tracks can
    // deliver thousands of datagrams per second; copying the full
    // namespace + track bytes on each one put the cache budget outside
    // what `Stored::bytes()` actually accounts for.
    let stored = Arc::new(Stored {
        object: datagram.object,
        header: None,
        datagram: Some(DatagramFlags {
            zero_object_id: datagram.zero_object_id,
            end_of_group: datagram.end_of_group,
            status_present: datagram.status_present,
        }),
        first: true,
        received: std::time::Instant::now(),
    });
    let payload_len = stored.object.payload.len() as u64;
    let accepted = match registry.ingest(key, generation, stored) {
        Ok(accepted) => accepted,
        // The publication can retire after we resolve its alias.
        Err(_) if !registry.owns_publication(key, generation) => return Ok(()),
        Err(error) => return Err(error),
    };
    drop(registry);
    if !accepted {
        return Ok(());
    }
    let mut stats = session.state.counters();
    stats.ingested_objects += 1;
    stats.ingested_bytes += payload_len;
    stats.ingested_datagram_objects += 1;
    stats.ingested_datagram_bytes += payload_len;
    Ok(())
}

fn publisher_priority(registry: &Registry, key: &Key) -> anyhow::Result<u8> {
    let metadata = registry
        .track_metadata(key)
        .ok_or_else(|| anyhow::anyhow!("unpublished priority"))?;
    if let Some(v) = storage::property_value(&metadata.properties, 14) {
        return u8::try_from(v).map_err(|_| anyhow::anyhow!("invalid publisher priority"));
    }
    Ok(128)
}

#[cfg(test)]
mod tests {
    use super::{receive_datagram, Publication, TrackAlias};
    use crate::moqt::{
        storage::Key,
        tests::support::{key, loopback, object, poison, stored, test_session},
        MoqtRelayState,
    };
    use moqcast_transport::moqt::{self as wire, protocol as p, Location, Property, PropertyValue};
    use std::{sync::Arc, time::Duration};
    use wtransport::VarInt;

    #[tokio::test]
    async fn poisoned_alias_lock_closes_session_and_releases_publication() {
        let (server, client, _se, _ce) = loopback().await;
        let state = Arc::new(MoqtRelayState::default());
        let session = test_session(server, state.clone());
        let key = key();
        let request = p::Request {
            request_id: 0,
            namespace: key.namespace.clone(),
            track: key.track.clone(),
            track_alias: Some(0),
            parameters: vec![],
            track_properties: vec![],
        };
        let generation = uuid::Uuid::new_v4();
        let publication =
            Publication::register(session.clone(), key, 0, generation, &request).unwrap();
        assert_eq!(state.snapshot().unwrap().active_publishers, 1);

        poison(&session.aliases);
        drop(publication);

        let error = tokio::time::timeout(Duration::from_secs(5), client.closed())
            .await
            .expect("poisoned session state must close the connection");
        let wtransport::error::ConnectionError::ApplicationClosed(close) = error else {
            panic!("expected application close, got {error:?}");
        };
        assert_eq!(close.code(), VarInt::from_u32(1));
        assert_eq!(state.snapshot().unwrap().active_publishers, 0);
    }

    #[tokio::test]
    async fn republish_resets_cache_location_and_properties_as_one_generation() {
        let (server, _client, _se, _ce) = loopback().await;
        let state = Arc::new(MoqtRelayState::default());
        let session = test_session(server, state.clone());
        let key = key();
        let mut request = p::Request {
            request_id: 0,
            namespace: key.namespace.clone(),
            track: key.track.clone(),
            track_alias: Some(0),
            parameters: vec![],
            track_properties: vec![Property {
                kind: 101,
                value: PropertyValue::Bytes(b"old-codec".to_vec()),
            }],
        };
        let first = uuid::Uuid::new_v4();
        let publication =
            Publication::register(session.clone(), key.clone(), 0, first, &request).unwrap();
        state
            .inner
            .lock()
            .unwrap()
            .ingest(&key, first, stored(1, 0))
            .unwrap();
        let old_snapshot = state
            .inner
            .lock()
            .unwrap()
            .fetch_snapshot(
                &key,
                Location {
                    group_id: 1,
                    object_id: 0,
                },
                Location {
                    group_id: 1,
                    object_id: 0,
                },
            )
            .unwrap();
        drop(publication);
        request.track_properties = vec![Property {
            kind: 101,
            value: PropertyValue::Bytes(b"new-codec".to_vec()),
        }];
        let second = uuid::Uuid::new_v4();
        let _replacement =
            Publication::register(session, key.clone(), 1, second, &request).unwrap();
        assert_eq!(
            state
                .inner
                .lock()
                .unwrap()
                .track_metadata(&key)
                .unwrap()
                .largest,
            None
        );
        assert!(state.snapshot().unwrap().replay_groups.is_empty());
        let mut replacement_object = (*stored(1, 0)).clone();
        replacement_object.object.payload =
            wire::StreamPayload::copy_from_slice(b"new-camera-frame");
        assert!(state
            .inner
            .lock()
            .unwrap()
            .ingest(&key, second, Arc::new(replacement_object))
            .unwrap());
        let snapshot = state
            .inner
            .lock()
            .unwrap()
            .fetch_snapshot(
                &key,
                Location {
                    group_id: 1,
                    object_id: 0,
                },
                Location {
                    group_id: 1,
                    object_id: 0,
                },
            )
            .unwrap();
        assert_eq!(snapshot.track.generation, second);
        assert_eq!(snapshot.track.properties, request.track_properties);
        assert_eq!(
            snapshot.objects[0].object.payload.to_bytes().as_ref(),
            b"new-camera-frame"
        );
        assert_eq!(old_snapshot.track.generation, first);
        assert_eq!(
            old_snapshot.objects[0].object.payload,
            stored(1, 0).object.payload
        );
        assert_ne!(old_snapshot.track.properties, snapshot.track.properties);
    }

    #[tokio::test]
    async fn duplicate_datagrams_preserve_global_and_track_ingress_totals() {
        let (server, _client, _se, _ce) = loopback().await;
        let state = Arc::new(MoqtRelayState::default());
        let session = test_session(server, state.clone());
        let key = key();
        let owner = uuid::Uuid::new_v4();
        state.inner.lock().unwrap().test_publish(key.clone(), owner);
        session.aliases.lock().unwrap().insert(
            1,
            TrackAlias::Active {
                key: Arc::new(key),
                generation: owner,
            },
        );
        let mut object = object(1, 0);
        object.subgroup_id = None;
        let datagram = wire::Datagram {
            track_alias: 1,
            priority: Some(37),
            object,
            zero_object_id: false,
            end_of_group: false,
            status_present: false,
        }
        .encode(wire::Limits::default())
        .unwrap();
        receive_datagram(&session, &datagram).unwrap();
        receive_datagram(&session, &datagram).unwrap();
        let snapshot = state.snapshot().unwrap();
        assert_eq!(snapshot.ingested_objects, 1);
        assert_eq!(snapshot.track_stats[0].ingested_objects, 1);
    }

    #[tokio::test]
    async fn late_datagrams_do_not_interrupt_another_track_on_the_same_connection() {
        let (server, _client, _se, _ce) = loopback().await;
        let state = Arc::new(MoqtRelayState::default());
        let session = test_session(server, state.clone());
        let retired_key = key();
        let live_key = Key {
            track: b"live".to_vec(),
            ..retired_key.clone()
        };
        let register = |alias, key: &Key| {
            let generation = uuid::Uuid::new_v4();
            let request = p::Request {
                request_id: alias * 2,
                namespace: key.namespace.clone(),
                track: key.track.clone(),
                track_alias: Some(alias),
                parameters: vec![],
                track_properties: vec![],
            };
            let publication =
                Publication::register(session.clone(), key.clone(), alias, generation, &request)
                    .unwrap();
            session.aliases.lock().unwrap().insert(
                alias,
                TrackAlias::Active {
                    key: Arc::new(key.clone()),
                    generation,
                },
            );
            (publication, generation)
        };
        let (retiring, retired_generation) = register(1, &retired_key);
        let (_live, _) = register(2, &live_key);
        let encode = |track_alias| {
            let mut object = object(1, 0);
            object.subgroup_id = None;
            wire::Datagram {
                track_alias,
                priority: None,
                object,
                zero_object_id: false,
                end_of_group: false,
                status_present: false,
            }
            .encode(wire::Limits::default())
            .unwrap()
        };
        let late = encode(1);

        // Model a receiver that resolved the old alias before the registry
        // released that generation. Its lookup still returns the old binding.
        state
            .inner
            .lock()
            .unwrap()
            .unregister_publication(&retired_key, retired_generation);
        receive_datagram(&session, &late).unwrap();

        drop(retiring);
        receive_datagram(&session, &late).unwrap();
        receive_datagram(&session, &encode(2)).unwrap();
        assert!(receive_datagram(&session, &encode(3)).is_err());

        let snapshot = state.snapshot().unwrap();
        assert_eq!(snapshot.active_publishers, 1);
        assert_eq!(snapshot.ingested_datagram_objects, 1);
        let registry = state.inner.lock().unwrap();
        assert_eq!(registry.track_metadata(&retired_key).unwrap().largest, None);
        assert_eq!(
            registry.track_metadata(&live_key).unwrap().largest,
            Some(Location {
                group_id: 1,
                object_id: 0
            })
        );
    }
}
