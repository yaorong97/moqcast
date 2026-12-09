use super::{
    storage::{self, Stored, TrackCounters},
    MoqtRelayState, IO_TIMEOUT, MAX_OBJECT_STREAMS,
};
use moqcast_transport::moqt as wire;
use std::{
    collections::{hash_map::Entry, HashMap},
    sync::Arc,
    time::Duration,
};
use wtransport::{stream::SendStream, Connection, VarInt};

pub(super) struct LiveOutput {
    connection: Connection,
    alias: u64,
    priority: u8,
    state: Arc<MoqtRelayState>,
    streams: HashMap<(u64, u64), (SendStream, wire::SubgroupWriter)>,
    pending_fin: HashMap<(u64, u64), OutgoingFin>,
    deadlines: HashMap<(u64, u64), tokio::time::Instant>,
    stream_count: u64,
    /// Shared per-track `TrackCounters` stashed here at
    /// `LiveOutput::new` time. Lets `send` bump
    /// `fanout_objects` / `fanout_bytes` /
    /// `fanout_datagram_*` / `fanout_stream_objects` /
    /// `fanout_datagram_send_failures` with a single
    /// `Relaxed` fetch_add — no registry lock. The same
    /// `Arc` lives on `Track::counters`, so a slow-drop
    /// branch in `Registry::ingest` and a fanout
    /// success/failure branch in `LiveOutput::send`
    /// coordinate through plain atomic increments on a
    /// shared allocation, not a Mutex.
    track_counters: Arc<TrackCounters>,
}
impl LiveOutput {
    pub(super) fn new(
        connection: Connection,
        alias: u64,
        priority: u8,
        state: Arc<MoqtRelayState>,
        track_counters: Arc<TrackCounters>,
    ) -> Self {
        Self {
            connection,
            alias,
            priority,
            state,
            streams: HashMap::new(),
            stream_count: 0,
            pending_fin: HashMap::new(),
            deadlines: HashMap::new(),
            track_counters,
        }
    }

    pub(super) fn set_priority(&mut self, priority: u8) {
        self.priority = priority;
    }

    pub(super) fn stream_count(&self) -> u64 {
        self.stream_count
    }

    pub(super) async fn send_fresh(
        &mut self,
        stored: &Stored,
        properties: &[wire::Property],
    ) -> anyhow::Result<()> {
        let ttl = storage::property_value(
            &stored.object.properties,
            wire::property::MAX_CACHE_DURATION,
        )
        .or_else(|| storage::property_value(properties, wire::property::MAX_CACHE_DURATION));
        let remaining =
            ttl.map(|ms| Duration::from_millis(ms).saturating_sub(stored.received.elapsed()));
        let subgroup = stored.object.subgroup_id;
        if let (Some(remaining), Some(subgroup)) = (remaining, subgroup) {
            // Allow one ACK flight, capped independently of congestion. An
            // inflated RTT must not keep expired video queued for seconds.
            let ack_grace = self
                .connection
                .quic_connection()
                .rtt()
                .min(Duration::from_millis(500));
            self.deadlines
                .entry((stored.object.group_id, subgroup))
                .or_insert(tokio::time::Instant::now() + remaining + ack_grace);
        }
        match tokio::time::timeout(remaining.unwrap_or(IO_TIMEOUT), self.send(stored)).await {
            Ok(result) => result,
            Err(_) if ttl.is_some() => {
                if let Some(subgroup) = subgroup {
                    self.reset(stored.object.group_id, subgroup);
                }
                Ok(())
            }
            Err(error) => Err(error.into()),
        }
    }

    async fn send(&mut self, stored: &Stored) -> anyhow::Result<()> {
        self.reap_finished().await?;
        let payload_bytes = stored.object.payload.len() as u64;
        if let Some(flags) = stored.datagram {
            let d = wire::Datagram {
                track_alias: self.alias,
                object: stored.object.clone().map_payload(|p| p.to_bytes()),
                priority: Some(stored.object.priority),
                zero_object_id: flags.zero_object_id,
                end_of_group: flags.end_of_group,
                status_present: flags.status_present,
            };
            // Attribute the send failure to the source track before
            // short-circuiting, so the per-track counter reflects the
            // attempt even when the wire call fails. Lock-free
            // fetch_add on the shared `Arc<TrackCounters>` —
            // previously this took `state.inner.lock()` per
            // subscriber per object.
            if self
                .connection
                .send_datagram(d.encode(wire::Limits::default())?)
                .is_err()
            {
                self.track_counters
                    .fanout_datagram_send_failures
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                self.state.counters().fanout_datagram_send_failures += 1;
                anyhow::bail!("datagram send failed");
            }
            {
                let mut stats = self.state.counters();
                stats.fanout_objects += 1;
                stats.fanout_bytes += payload_bytes;
                stats.fanout_datagram_objects += 1;
            }
            self.track_counters
                .fanout_objects
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.track_counters
                .fanout_bytes
                .fetch_add(payload_bytes, std::sync::atomic::Ordering::Relaxed);
            self.track_counters
                .fanout_datagram_objects
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return Ok(());
        }
        let subgroup = stored
            .object
            .subgroup_id
            .ok_or_else(|| anyhow::anyhow!("missing subgroup"))?;
        let key = (stored.object.group_id, subgroup);
        let at_capacity = self.streams.len() + self.pending_fin.len() >= MAX_OBJECT_STREAMS;
        let (send, writer) = match self.streams.entry(key) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                anyhow::ensure!(!at_capacity, "too many outgoing subgroups");
                let mut header = stored
                    .header
                    .clone()
                    .ok_or_else(|| anyhow::anyhow!("missing subgroup header"))?;
                header.priority = Some(stored.object.priority);
                header.track_alias = self.alias;
                header.subgroup_id = wire::SubgroupIdMode::Explicit(subgroup);
                header.first_object = stored.first;
                let writer = wire::SubgroupWriter::new(header, wire::Limits::default())?;
                let send = self.connection.open_uni().await?.await?;
                send.set_priority(
                    255 - i32::from(self.priority) - i32::from(stored.object.priority),
                );
                self.stream_count += 1;
                let stream = entry.insert((send, writer));
                stream.0.write_all(stream.1.header_bytes()).await?;
                stream
            }
        };
        let mut chunks = writer.write_object_chunks(&stored.object)?;
        // Send the cached payload by reference. The timeout path resets the
        // stream if a partial write is cancelled, just as for write_all.
        send.quic_stream_mut().write_all_chunks(&mut chunks).await?;
        let mut stats = self.state.counters();
        stats.fanout_objects += 1;
        stats.fanout_bytes += payload_bytes;
        stats.fanout_stream_objects += 1;
        drop(stats);
        // Lock-free fanout counter bumps via the shared
        // `Arc<TrackCounters>`. No more `state.inner.lock()`
        // per subscriber per object on the hot path.
        self.track_counters
            .fanout_objects
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.track_counters
            .fanout_bytes
            .fetch_add(payload_bytes, std::sync::atomic::Ordering::Relaxed);
        self.track_counters
            .fanout_stream_objects
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }

    pub(super) fn reset(&mut self, group: u64, subgroup: u64) {
        if let Some((mut send, _)) = self.streams.remove(&(group, subgroup)) {
            let _ = send.reset(VarInt::from_u32(wire::stream_error::CANCELLED));
        }
        self.pending_fin.remove(&(group, subgroup));
        self.deadlines.remove(&(group, subgroup));
    }

    pub(super) async fn reap_finished(&mut self) -> anyhow::Result<()> {
        let ready: Vec<_> = self
            .pending_fin
            .iter()
            .filter(|(_, pending)| pending.handle.is_finished())
            .map(|(key, _)| *key)
            .collect();
        for key in ready {
            if let Some(mut pending) = self.pending_fin.remove(&key) {
                (&mut pending.handle).await??;
            }
        }
        Ok(())
    }

    pub(super) async fn finish(&mut self, group: u64, subgroup: u64) -> anyhow::Result<()> {
        self.reap_finished().await?;
        if let Some((mut send, _)) = self.streams.remove(&(group, subgroup)) {
            // Quinn's FIN enqueue is synchronous. Waiting for all bytes to be
            // ACKed here serializes unrelated subgroups at one object per RTT.
            send.quic_stream_mut().finish()?;
            let stopped = send.quic_stream().stopped();
            let live_deadline = self.deadlines.remove(&(group, subgroup));
            let deadline =
                live_deadline.unwrap_or_else(|| tokio::time::Instant::now() + IO_TIMEOUT);
            let handle = tokio::spawn(async move {
                let stopped = match tokio::time::timeout_at(deadline, stopped).await {
                    Ok(result) => result?,
                    Err(_) if live_deadline.is_some() => return Ok(()),
                    Err(error) => return Err(error.into()),
                };
                anyhow::ensure!(stopped.is_none(), "subscriber stopped subgroup");
                Ok(())
            });
            self.pending_fin
                .insert((group, subgroup), OutgoingFin { send, handle });
        }
        Ok(())
    }

    pub(super) async fn finish_all(&mut self) -> anyhow::Result<()> {
        let keys = self.streams.keys().copied().collect::<Vec<_>>();
        for (g, s) in keys {
            self.finish(g, s).await?;
        }
        // Keep handles in place so cancelling shutdown cannot detach work.
        for pending in self.pending_fin.values_mut() {
            (&mut pending.handle).await??;
        }
        self.pending_fin.clear();
        Ok(())
    }
}
struct OutgoingFin {
    send: SendStream,
    handle: tokio::task::JoinHandle<anyhow::Result<()>>,
}
impl Drop for OutgoingFin {
    fn drop(&mut self) {
        let _ = self
            .send
            .reset(VarInt::from_u32(wire::stream_error::CANCELLED));
        self.handle.abort();
    }
}
impl Drop for LiveOutput {
    fn drop(&mut self) {
        for (send, _) in self.streams.values_mut() {
            let _ = send.reset(VarInt::from_u32(wire::stream_error::CANCELLED));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::moqt::tests::support::loopback;

    #[tokio::test]
    async fn chunked_output_preserves_payload_terminal_status_and_fin() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let (server, client, _server_endpoint, _client_endpoint) = loopback().await;
            let mut output = LiveOutput::new(
                server,
                42,
                0,
                Arc::new(MoqtRelayState::default()),
                Arc::new(TrackCounters::default()),
            );
            let header = wire::SubgroupHeader {
                track_alias: 1,
                group_id: 3,
                subgroup_id: wire::SubgroupIdMode::Explicit(4),
                priority: Some(32),
                properties: true,
                end_of_group: false,
                first_object: true,
            };
            let first: wire::Object<wire::StreamPayload> = wire::Object {
                group_id: 3,
                object_id: 4,
                subgroup_id: Some(4),
                priority: 32,
                status: wire::ObjectStatus::Normal,
                properties: vec![wire::Property {
                    kind: wire::property::OBJECT_DELIVERY_TIMEOUT,
                    value: wire::PropertyValue::VarInt(7),
                }],
                payload: (0..120_000)
                    .map(|i| (i % 251) as u8)
                    .collect::<Vec<_>>()
                    .into(),
            };
            let terminal = wire::Object {
                object_id: 7,
                status: wire::ObjectStatus::EndOfGroup,
                properties: Vec::new(),
                payload: Default::default(),
                ..first.clone()
            };
            let send = async {
                for object in [&first, &terminal] {
                    output
                        .send(&Stored {
                            object: object.clone(),
                            header: Some(header.clone()),
                            datagram: None,
                            first: object.object_id == first.object_id,
                            received: std::time::Instant::now(),
                        })
                        .await
                        .unwrap();
                }
                output.finish(3, 4).await.unwrap();
            };
            let receive = async {
                let mut stream = client.accept_uni().await.unwrap();
                let mut reader = wire::SubgroupReader::new(wire::Limits::default());
                let mut actual = Vec::new();
                let mut buf = [0; 8192];
                while let Some(n) = stream.read(&mut buf).await.unwrap() {
                    actual.extend(reader.push(&buf[..n]).unwrap());
                }
                reader.finish().unwrap();
                assert_eq!(reader.header().unwrap().track_alias, 42);
                actual
            };
            let ((), actual) = tokio::join!(send, receive);
            assert_eq!(
                actual,
                [first, terminal].map(|object| object.map_payload(|payload| payload.to_bytes()))
            );
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn fin_enqueue_never_waits_for_ack_and_reset_retains_ownership() {
        let (server, _client, _server_endpoint, _client_endpoint) = loopback().await;
        let mut output = LiveOutput::new(
            server.clone(),
            0,
            0,
            Arc::new(MoqtRelayState::default()),
            Arc::new(TrackCounters::default()),
        );
        let mut send = server.open_uni().await.unwrap().await.unwrap();
        send.write_all(&[1, 2, 3]).await.unwrap();
        let writer = wire::SubgroupWriter::new(
            wire::SubgroupHeader {
                track_alias: 0,
                group_id: 1,
                subgroup_id: wire::SubgroupIdMode::Explicit(0),
                priority: Some(128),
                properties: false,
                end_of_group: false,
                first_object: false,
            },
            wire::Limits::default(),
        )
        .unwrap();
        output.streams.insert((1, 0), (send, writer));
        // Poll once without yielding to the peer's ACK processing. The old
        // implementation necessarily returned Pending here.
        {
            use std::future::Future;
            let mut finishing = std::pin::pin!(output.finish(1, 0));
            let ready =
                std::future::poll_fn(|cx| std::task::Poll::Ready(finishing.as_mut().poll(cx)))
                    .await;
            assert!(matches!(ready, std::task::Poll::Ready(Ok(()))));
        }
        assert_eq!(output.pending_fin.len(), 1);
        output.reset(1, 0);
        assert!(output.pending_fin.is_empty());
        assert!(server.quic_connection().close_reason().is_none());
    }
}
