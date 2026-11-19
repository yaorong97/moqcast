use super::{
    control::{reject, ControlReader},
    storage::{self, Key, Stored},
    RegisterError, Session, StateUnavailable, IO_TIMEOUT,
};
use moqcast_transport::moqt::{self as wire, protocol as p};
use std::sync::Arc;
use wtransport::{
    stream::{RecvStream, SendStream},
    VarInt,
};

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

    fn complete(&self) -> Result<bool, StateUnavailable> {
        Ok(self.session.registry()?.publication_complete(&self.key))
    }
}

impl Drop for Publication {
    fn drop(&mut self) {
        if let Ok(mut aliases) = self.session.lock(&self.session.aliases, "track aliases") {
            aliases.remove(&self.alias);
        }
        if let Ok(mut aliases) = self
            .session
            .lock(&self.session.retired_aliases, "retired aliases")
        {
            aliases.insert(self.alias);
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
    {
        let mut aliases = session.lock(&session.aliases, "track aliases")?;
        if aliases.contains_key(&alias)
            || session
                .lock(&session.retired_aliases, "retired aliases")?
                .contains(&alias)
        {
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
        let key_arc = Arc::new(key.clone());
        aliases.insert(alias, (key_arc, generation));
    }
    let publication =
        match Publication::register(session.clone(), key.clone(), alias, generation, &request) {
            Ok(p) => p,
            Err(error) => {
                session
                    .lock(&session.aliases, "track aliases")?
                    .remove(&alias);
                return match error {
                    RegisterError::Rejected(code) => {
                        reject(&mut send, code, "publication rejected").await
                    }
                    RegisterError::State(error) => Err(error.into()),
                };
            }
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
                while !publication.complete()? {
                    let notify = session.registry()?.track_notify(&key);
                    let Some(notify) = notify else { break };
                    let notified = notify.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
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
    let mut reader = wire::SubgroupReader::new(wire::Limits::default());
    let mut buffer = vec![0; 16384];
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
            match tokio::time::timeout_at(header_deadline, recv.read(&mut buffer)).await {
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
            recv.read(&mut buffer).await
        };
        let Some(n) = read? else { break };
        let objects = reader.push(&buffer[..n])?;
        let Some(header) = reader.header() else {
            continue;
        };
        let alias = header.track_alias;
        let (k, generation) = match &mut publication {
            Some(publication) => publication,
            slot => {
                if session
                    .lock(&session.retired_aliases, "retired aliases")?
                    .contains(&alias)
                {
                    recv.stop(VarInt::from_u32(1));
                    return Ok(());
                }
                let publication = session
                    .lock(&session.aliases, "track aliases")?
                    .get(&alias)
                    .cloned()
                    .ok_or_else(|| anyhow::anyhow!("unknown incoming track alias"))?;
                slot.insert(publication)
            }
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
                object.priority = publisher_priority(&session, k_ref)?;
            }
            if stream_guard.is_none() {
                let subgroup = object
                    .subgroup_id
                    .ok_or_else(|| anyhow::anyhow!("missing incoming subgroup"))?;
                let opened =
                    session
                        .registry()?
                        .open_stream(k_ref, *generation, object.group_id, subgroup);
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
    Ok(session
        .lock(&session.aliases, "track aliases")?
        .get(&alias)
        .is_some_and(|(current_key, current_generation)| {
            **current_key == *key && *current_generation == generation
        }))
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
    let mut datagram = wire::Datagram::decode(bytes, wire::Limits::default())?;
    if session
        .lock(&session.retired_aliases, "retired aliases")?
        .contains(&datagram.track_alias)
    {
        return Ok(());
    }
    let (key_arc, generation) = session
        .lock(&session.aliases, "track aliases")?
        .get(&datagram.track_alias)
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("unknown datagram alias"))?;
    if datagram.priority.is_none() {
        datagram.object.priority = publisher_priority(session, key_arc.as_ref())?;
    }
    // Reuse the per-publish `Arc<Key>` from `session.aliases` rather
    // than allocating a fresh `Key` copy per datagram. Hot tracks can
    // deliver thousands of datagrams per second; copying the full
    // namespace + track bytes on each one put the cache budget outside
    // what `Stored::bytes()` actually accounts for.
    let stored = Arc::new(Stored {
        object: datagram.object.clone(),
        header: None,
        datagram: Some(datagram),
        first: true,
        received: std::time::Instant::now(),
    });
    let payload_len = stored.object.payload.len() as u64;
    let accepted = session
        .registry()?
        .ingest(key_arc.as_ref(), generation, stored)?;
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

fn publisher_priority(session: &Session, key: &Key) -> anyhow::Result<u8> {
    let registry = session.registry()?;
    let metadata = registry
        .track_metadata(key)
        .ok_or_else(|| anyhow::anyhow!("unpublished priority"))?;
    if let Some(v) = storage::property_value(&metadata.properties, 14) {
        return u8::try_from(v).map_err(|_| anyhow::anyhow!("invalid publisher priority"));
    }
    Ok(128)
}
