use super::{
    control::{reject, ControlReader},
    live_output::LiveOutput,
    storage::{self, Event, Key, TrackCounters, TrackMetadata},
    validate_auth_parameters, RegisterError, Session, IO_TIMEOUT,
};
use moqcast_transport::moqt::{
    self as wire, group_order, parameter, property, protocol as p, publish_done, request_error,
    session_error, stream_error,
};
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
        if let Ok(mut registry) = self.session.registry() {
            registry.unsubscribe(&self.key, self.session.id, self.request);
        }
    }
}

#[derive(Clone, Default)]
struct Filter {
    start: wire::Location,
    end: Option<wire::Location>,
    forward: bool,
    priority: u8,
    group_order: u8,
}
impl Filter {
    fn parse(params: &[p::Parameter], largest: Option<wire::Location>) -> anyhow::Result<Self> {
        let mut filter = Self {
            forward: true,
            priority: wire::priority::DEFAULT_SUBSCRIBER,
            group_order: group_order::ASCENDING,
            ..Self::default()
        };
        for p in params {
            match (p.kind, &p.value) {
                (parameter::PAUSED, p::ParameterValue::Uint8(v)) => filter.forward = *v == 0,
                (parameter::SUBSCRIBER_PRIORITY, p::ParameterValue::Uint8(v)) => {
                    filter.priority = *v
                }
                (parameter::GROUP_ORDER, p::ParameterValue::Uint8(v)) => filter.group_order = *v,
                (parameter::LOCATION_FILTER, p::ParameterValue::LocationFilter(f)) => {
                    let (start, end) = f.resolve(largest, false)?;
                    filter.start = start;
                    filter.end = end;
                }
                _ => {}
            }
        }
        Ok(filter)
    }

    fn location_filter(&self) -> p::LocationFilter {
        match self.end {
            None => p::LocationFilter::AbsoluteStart(self.start),
            Some(end) => p::LocationFilter::AbsoluteRange {
                start: self.start,
                end_group_delta: end.group_id - self.start.group_id,
                end_object: end.object_id,
            },
        }
    }

    fn accepts<P>(&self, obj: &wire::Object<P>) -> bool {
        self.forward
            && obj.location() >= self.start
            && self.end.is_none_or(|end| obj.location() <= end)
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
            if p.kind == parameter::RENDEZVOUS_TIMEOUT {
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
            Err(RegisterError::Rejected(request_error::DOES_NOT_EXIST)) if rendezvous > 0 => {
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
                        return reject(
                            &mut send,
                            request_error::TIMEOUT,
                            "publisher rendezvous timed out",
                        )
                        .await;
                    }
                    RendezvousOutcome::PeerClosed => return Ok(()),
                }
            }
            Err(RegisterError::Rejected(request_error::DOES_NOT_EXIST)) => {
                return reject(
                    &mut send,
                    request_error::DOES_NOT_EXIST,
                    "track is not registered",
                )
                .await
            }
            Err(RegisterError::Rejected(code)) => {
                return reject(&mut send, code, "subscription rejected").await
            }
            Err(RegisterError::State(error)) => return Err(error.into()),
        }
    };
    let mut filter = match Filter::parse(&request.parameters, metadata.largest) {
        Ok(filter) => filter,
        Err(error)
            if matches!(
                error.downcast_ref::<wire::Error>(),
                Some(wire::Error::Protocol(_))
            ) =>
        {
            return reject(
                &mut send,
                request_error::INVALID_RANGE,
                "invalid location range",
            )
            .await
        }
        Err(error) => {
            session.close_error(
                session_error::DELTA_ENCODING_OVERFLOW,
                "invalid location filter",
            );
            return Err(error);
        }
    };
    if !request
        .parameters
        .iter()
        .any(|p| p.kind == parameter::GROUP_ORDER)
    {
        filter.group_order = storage::property_value(
            &metadata.properties,
            property::DEFAULT_PUBLISHER_GROUP_ORDER,
        )
        .unwrap_or(u64::from(group_order::ASCENDING)) as u8;
    }
    let alias = session
        .next_alias
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let params = metadata
        .largest
        .map(|l| {
            vec![p::Parameter {
                kind: parameter::LARGEST_OBJECT,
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
    let mut fill_tasks = tokio::task::JoinSet::new();
    let fill_count = Arc::new(std::sync::atomic::AtomicU64::new(0));
    super::fetch::spawn_fill(
        &mut fill_tasks,
        session.clone(),
        &key,
        &request.parameters,
        request.request_id,
        !filter.forward,
        super::fetch::FillContext {
            largest: metadata.largest,
            generation: metadata.generation,
            filter: Some(filter.location_filter()),
            priority: filter.priority,
            group_order: filter.group_order,
            opened: fill_count.clone(),
        },
    )?;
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
            _ = fill_tasks.join_next(), if !fill_tasks.is_empty() => {},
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
                let (id, params) = p::decode_request_update(&bytes).inspect_err(|e| session.close_error(e.session_error_code(session_error::MALFORMED_MESSAGE), "invalid request update"))?;
                session.request_id(id)?;
                if validate_auth_parameters(&params).is_err() {
                    send.write_all(&p::encode_request_error(&p::RequestError { code: request_error::UNAUTHORIZED, retry_interval: 0, reason: "authorization update not supported".into(), details: vec![] })?).await?;
                    continue;
                }
                if super::has_range_filters(&params) {
                    send.write_all(&p::encode_request_error(&p::RequestError { code: request_error::INVALID_FILTER, retry_interval: 0, reason: "MAX_FILTER_RANGES is zero".into(), details: vec![] })?).await?;
                    continue;
                }
                let largest = session
                    .registry()?
                    .track_metadata(&key)
                    .and_then(|track| track.largest);
                let updated = match Filter::parse(&params, largest) {
                    Ok(filter) => filter,
                    Err(error) if matches!(error.downcast_ref::<wire::Error>(), Some(wire::Error::Protocol(_))) => {
                        send.write_all(&p::encode_request_error(&p::RequestError { code: request_error::INVALID_RANGE, retry_interval: 0, reason: "invalid location range".into(), details: vec![] })?).await?;
                        continue;
                    }
                    Err(error) => { session.close_error(session_error::DELTA_ENCODING_OVERFLOW, "invalid location filter"); return Err(error); }
                };
                let was_forward = filter.forward;
                for p in &params {
                    match p.kind {
                        parameter::PAUSED => filter.forward = updated.forward,
                        parameter::SUBSCRIBER_PRIORITY => filter.priority = updated.priority,
                        parameter::LOCATION_FILTER => {
                            filter.start = updated.start;
                            filter.end = updated.end;
                        }
                        _ => {}
                    }
                }
                output.set_priority(filter.priority);
                let resumed_at = if !was_forward && filter.forward {
                    largest
                } else {
                    None
                };
                super::fetch::spawn_fill(&mut fill_tasks, session.clone(), &key, &params, id, !filter.forward,
                    super::fetch::FillContext { largest, generation: metadata.generation, filter: Some(filter.location_filter()),
                        priority: filter.priority, group_order: filter.group_order, opened: fill_count.clone() })?;
                let ack = resumed_at.or_else(|| if filter.forward && params.iter().any(|p| p.kind == parameter::FILL_PARAMETERS) { largest } else { None })
                    .map(|l| {
                        vec![p::Parameter {
                            kind: parameter::LARGEST_OBJECT,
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
                    while let Some(result) = fill_tasks.join_next().await {
                        let _ = result;
                    }
                    send.write_all(&p::encode_publish_done(&p::PublishDone {
                        status_code: publish_done::TRACK_ENDED,
                        stream_count: output.stream_count() + fill_count.load(std::sync::atomic::Ordering::Relaxed),
                        reason: "upstream publication ended".into(),
                    })?)
                    .await?;
                    tokio::time::timeout(IO_TIMEOUT, send.finish()).await??;
                    break;
                }
                None => {
                    let _ = send.reset(VarInt::from_u32(stream_error::EXCESSIVE_LOAD));
                    break;
                }
            }
        }
    }
    drop(output);
    drop(subscription);
    Ok(())
}
