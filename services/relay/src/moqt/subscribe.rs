use super::{
    control::{reject, write_control, ControlReader},
    fetch::{spawn_fill, FillAdmission, FillContext},
    live_output::LiveOutput,
    storage::{self, Event, Key, TrackCounters, TrackMetadata},
    validate_auth_parameters, Session, TrackError,
};
use moqcast_transport::moqt::{
    self as wire, group_order, parameter, property, protocol as p, publish_done, request_error,
    session_error, stream_error,
};
use std::{
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::{sync::mpsc, task::JoinSet};
use wtransport::{
    stream::{RecvStream, SendStream},
    VarInt,
};

pub(super) async fn subscribe(
    session: Arc<Session>,
    mut send: SendStream,
    recv: RecvStream,
    request: p::Request,
    key: Key,
) -> anyhow::Result<()> {
    let Some(mut subscription) =
        Subscription::wait_for_publication(&session, &key, &request, &mut send).await?
    else {
        return Ok(());
    };
    let Some(mut delivery) = subscription.start(&mut send, &request.parameters).await? else {
        return Ok(());
    };
    let mut messages = ControlReader::spawn(recv);
    let mut maintenance = tokio::time::interval(Duration::from_millis(25));
    loop {
        tokio::select! {
            _ = delivery.fill_tasks.join_next(), if !delivery.fill_tasks.is_empty() => {},
            _ = maintenance.tick() => delivery.output.reap_finished().await?,
            _ = send.stopped() => break,
            _ = session.connection.closed() => break,
            next = messages.next() => {
                let Ok(bytes) = next else { break };
                delivery.handle_update(&subscription, &mut send, &bytes).await?;
            }
            event = subscription.events.recv() => match event {
                Some(Event::Object(stored)) => {
                    if delivery.filter.accepts(&stored.object) {
                        delivery.output.send_fresh(&stored).await?;
                    }
                }
                Some(Event::Fin { group, subgroup }) => delivery.output.finish(group, subgroup).await?,
                Some(Event::Reset { group, subgroup }) => delivery.output.reset(group, subgroup),
                Some(Event::Done) => {
                    delivery.finish(&mut send).await?;
                    break;
                }
                None => {
                    let _ = send.reset(VarInt::from_u32(stream_error::EXCESSIVE_LOAD));
                    break;
                }
            }
        }
    }
    drop(delivery);
    drop(subscription);
    Ok(())
}

struct Subscription {
    session: Arc<Session>,
    key: Key,
    request: u64,
    events: mpsc::Receiver<Event>,
    metadata: TrackMetadata,
    track_counters: Arc<TrackCounters>,
}

impl Subscription {
    fn register(session: &Arc<Session>, key: &Key, request: u64) -> Result<Self, TrackError> {
        let (events, metadata, track_counters) = session.subscribe_track(key, request)?;
        Ok(Self {
            session: session.clone(),
            key: key.clone(),
            request,
            events,
            metadata,
            track_counters,
        })
    }

    async fn wait_for_publication(
        session: &Arc<Session>,
        key: &Key,
        request: &p::Request,
        send: &mut SendStream,
    ) -> anyhow::Result<Option<Self>> {
        let timeout = request
            .parameters
            .iter()
            .find_map(|p| match (p.kind, &p.value) {
                (parameter::RENDEZVOUS_TIMEOUT, p::ParameterValue::VarInt(ms)) => {
                    Some((*ms).min(15_000))
                }
                _ => None,
            })
            .unwrap_or(0);
        let deadline = tokio::time::Instant::now() + Duration::from_millis(timeout);
        loop {
            // Capture both notify_waiters generations before registration. A track
            // that doesn't exist yet can only wake us through the creation notice.
            let created = session.state.created.notified();
            let changed = session
                .track_notify(key)?
                .map(|notify| notify.notified_owned());
            match Self::register(session, key, request.request_id) {
                Ok(subscription) => return Ok(Some(subscription)),
                Err(TrackError::Rejected(request_error::DOES_NOT_EXIST)) if timeout > 0 => {}
                Err(TrackError::Rejected(code)) => {
                    let reason = if code == request_error::DOES_NOT_EXIST {
                        "track is not registered"
                    } else {
                        "subscription rejected"
                    };
                    reject(send, code, reason).await?;
                    return Ok(None);
                }
                Err(TrackError::State(error)) => return Err(error.into()),
            }

            tokio::select! {
                _ = created => continue,
                _ = async {
                    match changed {
                        Some(notified) => notified.await,
                        None => std::future::pending().await,
                    }
                } => continue,
                _ = tokio::time::sleep_until(deadline) => {
                    reject(send, request_error::TIMEOUT, "publisher rendezvous timed out").await?;
                    return Ok(None);
                }
                _ = send.stopped() => return Ok(None),
                _ = session.connection.closed() => return Ok(None),
            }
        }
    }

    async fn start(
        &self,
        send: &mut SendStream,
        params: &[p::Parameter],
    ) -> anyhow::Result<Option<Delivery>> {
        let largest = self.metadata.largest;
        let Some(mut filter) = self.parse_filter(params, largest)? else {
            reject(send, request_error::INVALID_RANGE, "invalid location range").await?;
            return Ok(None);
        };
        if !params.iter().any(|p| p.kind == parameter::GROUP_ORDER) {
            filter.group_order = storage::property_value(
                &self.metadata.properties,
                property::DEFAULT_PUBLISHER_GROUP_ORDER,
            )
            .unwrap_or(u64::from(group_order::ASCENDING)) as u8;
        }
        let alias = self.session.next_alias.fetch_add(1, Ordering::Relaxed);
        let response = p::encode_subscribe_ok(
            alias,
            largest_parameter(largest).as_slice(),
            &self.metadata.properties,
        )?;
        write_control(send, &response, false).await?;

        let mut delivery = Delivery {
            output: LiveOutput::new(
                self.session.connection.clone(),
                alias,
                filter.priority,
                self.session.state.clone(),
                self.track_counters.clone(),
            ),
            filter,
            fill_tasks: JoinSet::new(),
            fill_count: Arc::new(AtomicU64::new(0)),
        };
        delivery.spawn_fill(self, params, self.request, largest, &filter)?;
        Ok(Some(delivery))
    }

    fn parse_filter(
        &self,
        params: &[p::Parameter],
        largest: Option<wire::Location>,
    ) -> anyhow::Result<Option<Filter>> {
        match Filter::parse(params, largest) {
            Ok(filter) => Ok(Some(filter)),
            Err(wire::Error::Protocol(_)) => Ok(None),
            Err(error) => {
                self.session.close_error(
                    session_error::DELTA_ENCODING_OVERFLOW,
                    "invalid location filter",
                );
                Err(error.into())
            }
        }
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        self.session.unsubscribe_track(&self.key, self.request);
    }
}

#[derive(Clone, Copy, Default)]
struct Filter {
    start: wire::Location,
    end: Option<wire::Location>,
    forward: bool,
    priority: u8,
    group_order: u8,
}
impl Filter {
    fn parse(params: &[p::Parameter], largest: Option<wire::Location>) -> wire::Result<Self> {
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

    fn apply_update(&mut self, params: &[p::Parameter], updated: Self) {
        for param in params {
            match param.kind {
                parameter::PAUSED => self.forward = updated.forward,
                parameter::SUBSCRIBER_PRIORITY => self.priority = updated.priority,
                parameter::LOCATION_FILTER => {
                    self.start = updated.start;
                    self.end = updated.end;
                }
                _ => {}
            }
        }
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

struct Delivery {
    output: LiveOutput,
    filter: Filter,
    fill_tasks: JoinSet<()>,
    fill_count: Arc<AtomicU64>,
}

impl Delivery {
    fn spawn_fill(
        &mut self,
        subscription: &Subscription,
        params: &[p::Parameter],
        id: u64,
        largest: Option<wire::Location>,
        filter: &Filter,
    ) -> anyhow::Result<FillAdmission> {
        spawn_fill(
            &mut self.fill_tasks,
            subscription.session.clone(),
            &subscription.key,
            params,
            id,
            !filter.forward,
            FillContext {
                largest,
                generation: subscription.metadata.generation,
                filter: Some(filter.location_filter()),
                priority: filter.priority,
                group_order: filter.group_order,
                opened: self.fill_count.clone(),
            },
        )
    }

    async fn handle_update(
        &mut self,
        subscription: &Subscription,
        send: &mut SendStream,
        bytes: &[u8],
    ) -> anyhow::Result<()> {
        let session = &subscription.session;
        if p::decode_control_type(bytes)? != p::REQUEST_UPDATE {
            session.close_protocol("unexpected subscription message");
            anyhow::bail!("unexpected subscription message");
        }
        let (id, params) = p::decode_request_update(bytes).inspect_err(|e| {
            session.close_error(
                e.session_error_code(session_error::MALFORMED_MESSAGE),
                "invalid request update",
            )
        })?;
        session.request_id(id)?;
        if validate_auth_parameters(&params).is_err() {
            return reject_update(
                send,
                request_error::UNAUTHORIZED,
                "authorization update not supported",
            )
            .await;
        }
        if super::has_range_filters(&params) {
            return reject_update(
                send,
                request_error::INVALID_FILTER,
                "MAX_FILTER_RANGES is zero",
            )
            .await;
        }
        let largest = session.largest_location(&subscription.key)?;
        let Some(updated) = subscription.parse_filter(&params, largest)? else {
            return reject_update(send, request_error::INVALID_RANGE, "invalid location range")
                .await;
        };

        let mut next = self.filter;
        next.apply_update(&params, updated);
        if let FillAdmission::AtCapacity =
            self.spawn_fill(subscription, &params, id, largest, &next)?
        {
            return reject_update(
                send,
                request_error::INTERNAL_ERROR,
                "FILL concurrency limit",
            )
            .await;
        }
        let fill_requested = params.iter().any(|p| p.kind == parameter::FILL_PARAMETERS);
        let ack = largest.filter(|_| next.forward && (!self.filter.forward || fill_requested));
        self.filter = next;
        self.output.set_priority(next.priority);
        let response = p::encode_request_ok(largest_parameter(ack).as_slice(), &[])?;
        write_control(send, &response, false).await
    }

    async fn finish(&mut self, send: &mut SendStream) -> anyhow::Result<()> {
        self.output.finish_all().await?;
        while self.fill_tasks.join_next().await.is_some() {}
        let response = p::encode_publish_done(&p::PublishDone {
            status_code: publish_done::TRACK_ENDED,
            stream_count: self.output.stream_count() + self.fill_count.load(Ordering::Relaxed),
            reason: "upstream publication ended".into(),
        })?;
        write_control(send, &response, true).await
    }
}

fn largest_parameter(largest: Option<wire::Location>) -> Option<p::Parameter> {
    largest.map(|location| p::Parameter {
        kind: parameter::LARGEST_OBJECT,
        value: p::ParameterValue::Location(location),
    })
}

// Reject only this update. The subscription stream stays open.
async fn reject_update(send: &mut SendStream, code: u64, reason: &str) -> anyhow::Result<()> {
    let response = p::encode_request_error(&p::RequestError {
        code,
        retry_interval: 0,
        reason: reason.into(),
        details: Vec::new(),
    })?;
    write_control(send, &response, false).await
}
