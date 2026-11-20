use super::{
    control::{reject, ControlReader},
    live_output::LiveOutput,
    storage::{self, Event, Key, TrackCounters, TrackMetadata},
    validate_auth_parameters, Joining, RegisterError, Session, IO_TIMEOUT,
};
use moqcast_transport::moqt::{self as wire, protocol as p};
use std::{sync::Arc, time::Duration};
use tokio::sync::mpsc;
use wtransport::{
    stream::{RecvStream, SendStream},
    VarInt,
};

struct Subscription {
    session: Arc<Session>,
    key: Key,
    request: u64,
}
impl Subscription {
    fn register(
        session: Arc<Session>,
        key: Key,
        request: u64,
    ) -> Result<
        (
            Self,
            mpsc::Receiver<Event>,
            TrackMetadata,
            Arc<TrackCounters>,
        ),
        RegisterError,
    > {
        let (receiver, metadata, track_counters) = session
            .registry()?
            .subscribe(
                &key,
                session.id,
                request,
                session.state.limits.max_subscribers,
            )
            .map_err(RegisterError::Rejected)?;
        Ok((
            Self {
                session,
                key,
                request,
            },
            receiver,
            metadata,
            track_counters,
        ))
    }
}
impl Drop for Subscription {
    fn drop(&mut self) {
        if let Ok(mut subscriptions) = self.session.joining_subscriptions() {
            subscriptions.remove(&self.request);
        }
        if let Ok(mut registry) = self.session.registry() {
            registry.unsubscribe(&self.key, self.session.id, self.request);
        }
    }
}

#[derive(Clone, Default)]
struct Filter {
    start: wire::Location,
    end_group: Option<u64>,
    forward: bool,
    priority: u8,
}
impl Filter {
    fn parse(params: &[p::Parameter], largest: Option<wire::Location>) -> anyhow::Result<Self> {
        let mut filter = Self {
            forward: true,
            priority: 128,
            ..Self::default()
        };
        for p in params {
            match (p.kind, &p.value) {
                (16, p::ParameterValue::Uint8(v)) => filter.forward = *v == 1,
                (32, p::ParameterValue::Uint8(v)) => filter.priority = *v,
                (33, p::ParameterValue::Bytes(bytes)) => {
                    let mut cursor = bytes.as_slice();
                    let mut int = || -> anyhow::Result<u64> {
                        let (v, n) = wire::decode_varint(cursor)?;
                        cursor = &cursor[n..];
                        Ok(v)
                    };
                    let kind = int()?;
                    match kind {
                        1 => {
                            filter.start = largest
                                .map(|l| wire::Location {
                                    group_id: l.group_id.saturating_add(1),
                                    object_id: 0,
                                })
                                .unwrap_or_default()
                        }
                        2 => {
                            filter.start = largest
                                .map(|l| wire::Location {
                                    group_id: l.group_id,
                                    object_id: l.object_id.saturating_add(1),
                                })
                                .unwrap_or_default()
                        }
                        3 | 4 => {
                            filter.start = wire::Location {
                                group_id: int()?,
                                object_id: int()?,
                            };
                            if kind == 4 {
                                filter.end_group = Some(
                                    filter
                                        .start
                                        .group_id
                                        .checked_add(int()?)
                                        .ok_or_else(|| anyhow::anyhow!("filter overflow"))?,
                                )
                            }
                        }
                        _ => anyhow::bail!("invalid subscription filter"),
                    };
                    if !cursor.is_empty() {
                        anyhow::bail!("trailing filter bytes")
                    }
                }
                _ => {}
            }
        }
        Ok(filter)
    }
    fn accepts<P>(&self, obj: &wire::Object<P>) -> bool {
        self.forward
            && obj.location() >= self.start
            && self.end_group.is_none_or(|end| obj.group_id <= end)
    }
}

/// Outcome of one iteration of the subscribe rendezvous loop.
/// Distinguishes "the publisher is on its way" (`Woke`) from
/// "we gave up waiting" (`TimedOut`, only arm that should call
/// `reject(2, ...)`) from "the peer went away" (`PeerClosed`,
/// which must return `Ok(())` so a normal client disconnect
/// during rendezvous doesn't try to send a timeout error on a half-closed stream.
enum RendezvousOutcome {
    Woke,
    TimedOut,
    PeerClosed,
}

pub(super) async fn subscribe(
    session: Arc<Session>,
    mut send: SendStream,
    recv: RecvStream,
    request: p::Request,
    key: Key,
) -> anyhow::Result<()> {
    let rendezvous = request
        .parameters
        .iter()
        .find_map(|p| {
            if p.kind == 4 {
                if let p::ParameterValue::VarInt(v) = p.value {
                    Some(v.min(15000))
                } else {
                    None
                }
            } else {
                None
            }
        })
        .unwrap_or(0);
    let deadline = tokio::time::Instant::now() + Duration::from_millis(rendezvous);
    let (subscription, mut events, metadata, track_counters) = loop {
        // Per-track rendezvous. Look up the `Arc<Notify>` for this
        // key under the registry lock, drop the lock, and await the
        // wake on the cloned handle. The publisher's `REQUEST_OK`
        // and the `finish_stream` / `IncomingStream::drop` paths all
        // notify *this* track's `Notify` so we don't get spurious
        // wakeups for unrelated tracks that the prior global
        // `Notify` design produced.
        //
        // The per-track `Notify` only exists once the track entry
        // does — it lives on the `Track` struct. When a subscriber
        // arrives before the publisher registers, the per-track
        // lookup returns `None` and we additionally arm the global
        // `state.created` notify (woken by the publisher right after
        // it inserts the entry) so the rendezvous still progresses.
        let notify = session.registry()?.track_notify(&key);
        // Arm *both* the global and per-track notify futures before
        // `Subscription::register`. The arm must happen before the
        // call: a `notify_waiters()` that lands between the registry
        // read and the `enable()` would otherwise be lost. The
        // `tokio::pin!` reborrows a fresh `Notified` future on every
        // iteration so any prior `notify_waiters()` is honored.
        let created_notified = session.state.created.notified();
        tokio::pin!(created_notified);
        created_notified.as_mut().enable();
        match Subscription::register(session.clone(), key.clone(), request.request_id) {
            Ok(result) => break result,
            Err(RegisterError::Rejected(0x10)) if rendezvous > 0 => {
                // The track entry is not yet present (or has no
                // owner). Wait for either a "track was created"
                // wake (publisher just registered), a per-track
                // wake (publisher flipped `REQUEST_OK` or the
                // entry was refreshed), the rendezvous deadline,
                // or the connection closing. The loop retries
                // `Subscription::register` on every iteration so
                // any number of publishers can register in
                // sequence and we only stop when one of them
                // sticks.
                //
                // `PeerClosed` covers the two arms that mean
                // "the subscriber went away" — `send.stopped()`
                // (the bi-stream's send half is finished or
                // reset) and `session.connection.closed()` (the
                // whole QUIC connection is gone). Pre-refactor
                // these were `return Ok(())`; collapsing them
                // into the timeout arm produced a spurious
                // "publisher rendezvous timed out" reject-write
                // attempt on a half-closed stream and a
                // `tracing::debug!(%error,"MOQT request ended")`
                // log noise on every normal client disconnect.
                let rendezvous_outcome = match notify.as_ref() {
                    Some(track_notify) => {
                        let track_notified = track_notify.notified();
                        tokio::pin!(track_notified);
                        track_notified.as_mut().enable();
                        tokio::select! {
                            _ = &mut created_notified => RendezvousOutcome::Woke,
                            _ = &mut track_notified => RendezvousOutcome::Woke,
                            _ = tokio::time::sleep_until(deadline) => RendezvousOutcome::TimedOut,
                            _ = send.stopped() => RendezvousOutcome::PeerClosed,
                            _ = session.connection.closed() => RendezvousOutcome::PeerClosed,
                        }
                    }
                    None => tokio::select! {
                        _ = &mut created_notified => RendezvousOutcome::Woke,
                        _ = tokio::time::sleep_until(deadline) => RendezvousOutcome::TimedOut,
                        _ = send.stopped() => RendezvousOutcome::PeerClosed,
                        _ = session.connection.closed() => RendezvousOutcome::PeerClosed,
                    },
                };
                match rendezvous_outcome {
                    RendezvousOutcome::Woke => {} // loop and retry `Subscription::register`
                    RendezvousOutcome::TimedOut => {
                        return reject(&mut send, 2, "publisher rendezvous timed out").await;
                    }
                    RendezvousOutcome::PeerClosed => return Ok(()),
                }
            }
            Err(RegisterError::Rejected(0x10)) => {
                return reject(&mut send, 0x10, "track is not registered").await
            }
            Err(RegisterError::Rejected(code)) => {
                return reject(&mut send, code, "subscription rejected").await
            }
            Err(RegisterError::State(error)) => return Err(error.into()),
        }
    };
    let mut filter = Filter::parse(&request.parameters, metadata.largest)
        .inspect_err(|_| session.close_protocol("invalid filter"))?;
    let alias = session
        .next_alias
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    session.joining_subscriptions()?.insert(
        request.request_id,
        Joining {
            key: key.clone(),
            generation: metadata.generation,
            location: metadata.largest,
            forward: filter.forward,
        },
    );
    let params = metadata
        .largest
        .map(|l| {
            vec![p::Parameter {
                kind: 9,
                value: p::ParameterValue::Location(l),
            }]
        })
        .unwrap_or_default();
    send.write_all(&p::encode_subscribe_ok(
        alias,
        &params,
        &metadata.properties,
    )?)
    .await?;
    let mut output = LiveOutput::new(
        session.connection.clone(),
        alias,
        filter.priority,
        session.state.clone(),
        track_counters,
    );
    let mut messages = ControlReader::spawn(recv);
    let mut maintenance = tokio::time::interval(Duration::from_millis(25));
    loop {
        tokio::select! {
            _ = maintenance.tick() => output.reap_finished().await?,
            _ = send.stopped() => break,
            _ = session.connection.closed() => break,
            next = messages.next() => {
                let bytes = match next {
                    Ok(b) => b,
                    Err(_) => break,
                };
                if p::decode_control_type(&bytes)? != p::REQUEST_UPDATE {
                    session.close_protocol("unexpected subscription message");
                    anyhow::bail!("unexpected subscription message");
                }
                let (id, params) = p::decode_request_update(&bytes)?;
                session.request_id(id)?;
                if validate_auth_parameters(&params).is_err() {
                    reject(&mut send, 1, "authorization update not supported").await?;
                    break;
                }
                let largest = session
                    .registry()?
                    .track_metadata(&key)
                    .and_then(|track| track.largest);
                let updated = Filter::parse(&params, largest)?;
                let was_forward = filter.forward;
                for p in &params {
                    match p.kind {
                        16 => filter.forward = updated.forward,
                        32 => filter.priority = updated.priority,
                        33 => {
                            filter.start = updated.start;
                            filter.end_group = updated.end_group;
                        }
                        _ => {}
                    }
                }
                output.set_priority(filter.priority);
                let joining = if !was_forward && filter.forward {
                    largest
                } else {
                    None
                };
                if let Some(j) = session.joining_subscriptions()?.get_mut(&request.request_id) {
                    j.forward = filter.forward;
                    if !was_forward && filter.forward {
                        j.location = largest;
                    }
                }
                let ack = joining
                    .map(|l| {
                        vec![p::Parameter {
                            kind: 9,
                            value: p::ParameterValue::Location(l),
                        }]
                    })
                    .unwrap_or_default();
                send.write_all(&p::encode_request_ok(&ack, &[])?).await?;
            }
            event = events.recv() => match event {
                Some(Event::Object(stored)) => {
                    if filter.accepts(&stored.object)
                        && !storage::expired(&stored, &metadata.properties)
                    {
                        output.send_fresh(&stored, &metadata.properties).await?;
                    }
                }
                Some(Event::Fin { group, subgroup }) => output.finish(group, subgroup).await?,
                Some(Event::Reset { group, subgroup }) => output.reset(group, subgroup),
                Some(Event::Done) => {
                    output.finish_all().await?;
                    send.write_all(&p::encode_publish_done(&p::PublishDone {
                        status_code: 2,
                        stream_count: output.stream_count(),
                        reason: "upstream publication ended".into(),
                    })?)
                    .await?;
                    tokio::time::timeout(IO_TIMEOUT, send.finish()).await??;
                    break;
                }
                None => {
                    let _ = send.reset(VarInt::from_u32(9));
                    break;
                }
            }
        }
    }
    drop(output);
    drop(subscription);
    Ok(())
}
