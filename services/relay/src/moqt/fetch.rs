use super::{
    control::reject,
    storage::{FetchSnapshot, Key, PlannedRecord},
    MoqtRelayState, Session, IO_TIMEOUT,
};
use moqcast_transport::moqt::{self as wire, protocol as p};
use std::sync::Arc;
use wtransport::{
    stream::{RecvStream, SendStream},
    VarInt,
};

pub(super) async fn fetch_request(
    session: Arc<Session>,
    mut send: SendStream,
    mut recv: RecvStream,
    fetch: p::Fetch,
) -> anyhow::Result<()> {
    let _permit = match FetchPermit::new(session.clone()) {
        Some(p) => p,
        None => return reject(&mut send, 0, "FETCH concurrency limit").await,
    };
    let (key, start, end, generation) = match &fetch {
        p::Fetch::Standalone {
            namespace,
            track,
            start,
            end,
            ..
        } => (
            Key {
                namespace: namespace.clone(),
                track: track.clone(),
            },
            *start,
            *end,
            None,
        ),
        p::Fetch::RelativeJoining {
            joining_request_id,
            joining_start_groups,
            ..
        }
        | p::Fetch::AbsoluteJoining {
            joining_request_id,
            joining_start_group: joining_start_groups,
            ..
        } => {
            let Some(joining) = session.joining_subscription(*joining_request_id)? else {
                return reject(&mut send, 0x1b, "joining subscription does not exist").await;
            };
            if !joining.forward {
                return reject(&mut send, 0x11, "joining subscription is not forwarding").await;
            }
            let Some(location) = joining.location else {
                return reject(&mut send, 0x11, "joining subscription has no objects").await;
            };
            let group = if matches!(fetch, p::Fetch::RelativeJoining { .. }) {
                location.group_id.saturating_sub(*joining_start_groups)
            } else {
                *joining_start_groups
            };
            let end = wire::Location {
                group_id: location.group_id,
                object_id: location
                    .object_id
                    .checked_add(1)
                    .ok_or_else(|| anyhow::anyhow!("joining object overflow"))?,
            };
            (
                joining.key,
                wire::Location {
                    group_id: group,
                    object_id: 0,
                },
                end,
                Some(joining.generation),
            )
        }
    };
    if !session.authorize(&key, false) {
        return reject(&mut send, 1, "FETCH not authorized").await;
    }
    let _global_slot = match session.state.fetch_slots.clone().try_acquire_owned() {
        Ok(slot) => slot,
        Err(_) => return reject(&mut send, 0, "relay FETCH capacity exhausted").await,
    };
    let snapshot = {
        let registry = session.registry()?;
        registry
            .fetch_snapshot(&key, start, end)
            .and_then(|snapshot| {
                if generation.is_some_and(|expected| expected != snapshot.track.generation) {
                    Err(0x1b)
                } else {
                    Ok(snapshot)
                }
            })
    };
    let snapshot = match snapshot {
        Ok(s) => s,
        Err(code) => return reject(&mut send, code, "FETCH range unavailable").await,
    };
    let order = fetch
        .parameters()
        .iter()
        .find_map(|p| {
            if p.kind == 34 {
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
    let priority = fetch
        .parameters()
        .iter()
        .find_map(|p| {
            if let (32, p::ParameterValue::Uint8(v)) = (p.kind, &p.value) {
                Some(*v)
            } else {
                None
            }
        })
        .unwrap_or(128);
    let response = p::encode_fetch_ok(&p::FetchOk {
        end_of_track: snapshot.track.ended && snapshot.track.largest == Some(snapshot.end),
        end: snapshot.end,
        parameters: Vec::new(),
        track_properties: snapshot.track.properties.clone(),
    })?;
    let stopped = send.quic_stream().stopped();
    let mut output = None;
    // Cover admission-held setup as well as payload transfer. In particular,
    // waiting for uni-stream credit must remain cancellable and time bounded.
    let result = {
        let transfer = async {
            let output = output.insert(session.connection.open_uni().await?.await?);
            output.set_priority(255 - i32::from(priority));
            send.write_all(&response).await?;
            send_fetch(
                output,
                fetch.request_id(),
                snapshot,
                order == 2,
                &session.state,
            )
            .await?;
            send.finish().await?;
            Ok::<_, anyhow::Error>(())
        };
        tokio::pin!(transfer);
        tokio::select! {
            result = tokio::time::timeout(IO_TIMEOUT, &mut transfer) => {
                result.map_err(anyhow::Error::from).and_then(|r| r).map(|()| true)
            },
            _ = stopped => Ok(false),
            _ = monitor_fetch_request(&mut recv) => Ok(false),
            _ = session.connection.closed() => Ok(false),
        }
    };
    if !matches!(result, Ok(true)) {
        if let Some(output) = output.as_mut() {
            let _ = output.reset(VarInt::from_u32(1));
        }
        let _ = send.reset(VarInt::from_u32(1));
    }
    result.map(|_| ())
}
async fn monitor_fetch_request(recv: &mut RecvStream) {
    let mut b = [0; 1];
    if let Ok(None) = recv.read(&mut b).await {
        std::future::pending::<()>().await;
    }
}
struct FetchPermit(Arc<Session>);
impl FetchPermit {
    fn new(session: Arc<Session>) -> Option<Self> {
        let limit = session.state.limits.max_fetch_requests_per_subscriber;
        if session
            .fetches
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            >= limit
        {
            session
                .fetches
                .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
            None
        } else {
            Some(Self(session))
        }
    }
}
impl Drop for FetchPermit {
    fn drop(&mut self) {
        self.0
            .fetches
            .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
    }
}
async fn send_fetch(
    output: &mut SendStream,
    id: u64,
    snapshot: FetchSnapshot,
    descending: bool,
    state: &MoqtRelayState,
) -> anyhow::Result<()> {
    let order = if descending {
        wire::GroupOrder::Descending
    } else {
        wire::GroupOrder::Ascending
    };
    let mut writer = wire::FetchWriter::new(id, order, wire::Limits::default());
    output.write_all(writer.header_bytes()).await?;
    for plan in snapshot.plan(descending) {
        match plan {
            PlannedRecord::Object(index) => {
                let object = &snapshot.objects[index].object;
                let mut chunks = writer.write_object_chunks(object)?;
                tokio::time::timeout(
                    IO_TIMEOUT,
                    output.quic_stream_mut().write_all_chunks(&mut chunks),
                )
                .await??;
                let mut stats = state.counters();
                stats.replay_objects += 1;
                stats.replay_bytes += object.payload.len() as u64;
            }
            PlannedRecord::Range { kind, location } => {
                let record = wire::FetchRecord::EndOfRange { kind, location };
                let mut bytes = Vec::new();
                writer.write_record(&record, &mut bytes)?;
                tokio::time::timeout(IO_TIMEOUT, output.write_all(&bytes)).await??;
            }
        }
    }
    tokio::time::timeout(IO_TIMEOUT, output.finish()).await??;
    Ok(())
}
