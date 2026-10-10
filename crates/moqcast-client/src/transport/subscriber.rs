//! MOQT subscription and stream/datagram reception, including joining FETCH.

use anyhow::Result;
use moqcast_core::{Namespace, TrackName};
use moqcast_transport::{media::MediaObject, moqt};
use tokio::{
    sync::mpsc,
    task::{JoinHandle, JoinSet},
};
use wtransport::{endpoint::endpoint_side::Client as EndpointClient, Connection, Endpoint};

use super::{read_control_message, MoqtControlStreams, NativeConnection};

const RECEIVE_CHANNEL_CAPACITY: usize = 128;
const MAX_RECEIVE_STREAMS: usize = 32;
const MAX_FETCH_BYTES: usize = 16 * 1024 * 1024;

impl NativeConnection {
    pub(crate) async fn into_subscriber(
        self,
        namespace: Namespace,
        track: &str,
    ) -> Result<Subscriber> {
        let (mut request, mut response) = self.connection.open_bi().await?.await?;
        let mut request_ids = moqt::RequestIdAllocator::client();
        let subscribe_request_id = request_ids.next()?;
        let subscribe = moqt::Request {
            request_id: subscribe_request_id,
            namespace,
            track: TrackName(track.to_string()),
            track_alias: None,
            parameters: Vec::new(),
            track_properties: Vec::new(),
        };
        request
            .write_all(&moqt::encode_subscribe(&subscribe)?)
            .await?;
        request.finish().await?;
        let alias = moqt::decode_subscribe_ok(&read_control_message(&mut response).await?)?;
        let (tx, rx) = mpsc::channel(RECEIVE_CHANNEL_CAPACITY);
        let connection = self.connection.clone();
        let track = TrackName(track.to_string());
        let datagram_connection = self.connection.clone();
        let datagram_track = track.clone();
        let datagram_sender = tx.clone();
        let stream_track = track.clone();
        let stream_sender = tx.clone();
        let fetch_request_id = request_ids.next()?;
        let media_task = tokio::spawn(async move {
            receive_media(connection, stream_track, alias, stream_sender).await
        });
        let datagram_task = tokio::spawn(async move {
            receive_datagrams(datagram_connection, datagram_track, alias, datagram_sender).await
        });
        let fetch_connection = self.connection.clone();
        let fetch_task = tokio::spawn(async move {
            request_joining_fetch(fetch_connection, fetch_request_id, subscribe_request_id).await
        });
        Ok(Subscriber {
            receiver: rx,
            connection: self.connection,
            endpoint: self.endpoint,
            _control_streams: self.control_streams,
            tasks: [media_task, datagram_task, fetch_task],
        })
    }
}

pub struct Subscriber {
    receiver: mpsc::Receiver<MediaObject>,
    connection: Connection,
    endpoint: Endpoint<EndpointClient>,
    _control_streams: MoqtControlStreams,
    tasks: [JoinHandle<()>; 3],
}

impl Drop for Subscriber {
    fn drop(&mut self) {
        self.connection
            .close(wtransport::VarInt::from_u32(0), b"subscriber dropped");
        for task in &self.tasks {
            task.abort();
        }
    }
}

impl Subscriber {
    pub async fn next(&mut self) -> Option<MediaObject> {
        self.receiver.recv().await
    }
    pub fn connection(&self) -> &Connection {
        &self.connection
    }
    pub fn endpoint(&self) -> &Endpoint<EndpointClient> {
        &self.endpoint
    }
}
async fn receive_media(
    connection: Connection,
    track: TrackName,
    alias: u64,
    sender: mpsc::Sender<MediaObject>,
) {
    // Only this supervisor accepts streams. Completed readers are reaped even
    // while idle, and capacity includes readers blocked on channel delivery.
    let mut readers = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            _ = connection.closed() => break,
            _ = sender.closed() => break,
            completed = readers.join_next(), if !readers.is_empty() => {
                if let Some(Err(error)) = completed {
                    if !error.is_cancelled() {
                        eprintln!("MOQT subscriber stream reader failed: {error}");
                    }
                }
            },
            accepted = connection.accept_uni(), if readers.len() < MAX_RECEIVE_STREAMS => {
                let Ok(stream) = accepted else { break };
                let track = track.clone();
                let sender = sender.clone();
                readers.spawn(async move { receive_stream(stream, track, alias, sender).await });
            }
        }
    }
    readers.abort_all();
    while let Some(completed) = readers.join_next().await {
        if let Err(error) = completed {
            if !error.is_cancelled() {
                eprintln!("MOQT subscriber stream reader failed: {error}");
            }
        }
    }
    // If this supervisor itself is aborted, JoinSet's Drop still aborts readers.
}

async fn receive_stream(
    mut stream: wtransport::stream::RecvStream,
    track: TrackName,
    alias: u64,
    sender: mpsc::Sender<MediaObject>,
) {
    let mut decoder = moqt::IncrementalSubgroupDecoder::new();
    let mut fetch_buffer = Vec::new();
    let mut read_buffer = vec![0u8; 16 * 1024];
    let mut fetch_stream = None;
    let mut staged = None;
    loop {
        let read = tokio::select! {
            _ = sender.closed() => return,
            read = stream.read(&mut read_buffer) => read,
        };
        let read = match read {
            Ok(Some(0)) => continue,
            Ok(Some(read)) => read,
            Ok(None) => break, // Only a normal FIN validates staged data.
            Err(_) => return,
        };
        let fetch = *fetch_stream.get_or_insert(read_buffer[0] == moqt::FETCH_HEADER as u8);
        if fetch {
            if read > MAX_FETCH_BYTES - fetch_buffer.len() {
                return;
            }
            fetch_buffer.extend_from_slice(&read_buffer[..read]);
            continue;
        }
        let Ok(subgroups) = decoder.push_with(&read_buffer[..read], |subgroup| {
            (subgroup.track_alias == alias)
                .then(|| MediaObject::from_subgroup_ref(track.clone(), subgroup))
        }) else {
            return;
        };
        for (object, _) in subgroups {
            let Some(Ok(object)) = object else { return };
            if staged.replace(object).is_some() {
                return;
            }
        }
    }
    if fetch_stream == Some(true) {
        let Ok((_, objects)) = moqt::decode_fetch_stream(&fetch_buffer) else {
            return;
        };
        for subgroup in objects {
            let Ok(object) = MediaObject::from_subgroup(track.clone(), subgroup) else {
                continue;
            };
            if sender.send(object).await.is_err() {
                return;
            }
        }
    } else if decoder.finish().is_ok() {
        if let Some(object) = staged {
            let _ = sender.send(object).await;
        }
    }
}
async fn receive_datagrams(
    connection: Connection,
    track: TrackName,
    alias: u64,
    sender: mpsc::Sender<MediaObject>,
) {
    loop {
        let datagram = tokio::select! {
            _ = connection.closed() => return,
            _ = sender.closed() => return,
            datagram = connection.receive_datagram() => datagram,
        };
        let Ok(datagram) = datagram else { return };
        let Ok(object_datagram) = moqt::decode_object_datagram(&datagram.payload()) else {
            continue;
        };
        if object_datagram.track_alias != alias {
            continue;
        }
        let Ok(object) = MediaObject::from_object_datagram(track.clone(), object_datagram) else {
            continue;
        };
        tokio::select! {
            _ = connection.closed() => return,
            sent = sender.send(object) => {
                if sent.is_err() {
                    return;
                }
            }
        }
    }
}
async fn request_joining_fetch(connection: Connection, request_id: u64, joining_request_id: u64) {
    let Ok(opening) = connection.open_bi().await else {
        return;
    };
    let Ok((mut request, mut response)) = opening.await else {
        return;
    };
    let fetch = moqt::JoiningFetch {
        request_id,
        joining_request_id,
        joining_start_groups: 0,
    };
    if request
        .write_all(&moqt::encode_joining_fetch(&fetch).unwrap_or_default())
        .await
        .is_err()
    {
        return;
    }
    if request.finish().await.is_err() {
        return;
    }
    let _ = moqt::decode_fetch_ok(&read_all_stream(&mut response).await.unwrap_or_default());
}
async fn read_all_stream(stream: &mut wtransport::stream::RecvStream) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    let mut buffer = vec![0_u8; 16 * 1024];
    while let Some(read) = stream.read(&mut buffer).await? {
        output.extend_from_slice(&buffer[..read]);
        if output.len() > 16 * 1024 * 1024 {
            anyhow::bail!("MOQT stream is too large");
        }
    }
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;
    use moqcast_core::{
        MediaObjectHeader, MediaObjectTiming, ObjectPriority, PayloadKind, RoomId, UserId,
    };
    use std::time::Duration;
    use tokio::time::timeout;
    use wtransport::{ClientConfig, Identity, ServerConfig};

    const ALIAS: u64 = 7;

    struct Loopback {
        _server: Endpoint<wtransport::endpoint::endpoint_side::Server>,
        client: Endpoint<EndpointClient>,
        receiving: Connection,
        sending: Connection,
    }

    async fn loopback() -> Result<Loopback> {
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
        let url = format!("https://{}/moq", server.local_addr()?);
        let (receiving, sending) = tokio::try_join!(
            async { Ok::<_, anyhow::Error>(client.connect(url).await?) },
            async { Ok::<_, anyhow::Error>(server.accept().await.await?.accept().await?) },
        )?;
        Ok(Loopback {
            _server: server,
            client,
            receiving,
            sending,
        })
    }

    fn object(sequence: u64, size: usize) -> MediaObject {
        MediaObject {
            header: MediaObjectHeader {
                track: TrackName("video".into()),
                group_id: 1,
                object_id: sequence,
                sequence,
                timing: MediaObjectTiming::legacy(0),
                duration_us: None,
                priority: ObjectPriority::VideoKeyframe,
                payload_kind: PayloadKind::EncodedVideoChunk,
            },
            payload: vec![42; size],
        }
    }

    fn receiver(pair: &Loopback) -> (mpsc::Receiver<MediaObject>, JoinHandle<()>) {
        let (tx, rx) = mpsc::channel(RECEIVE_CHANNEL_CAPACITY);
        let task = tokio::spawn(receive_media(
            pair.receiving.clone(),
            TrackName("video".into()),
            ALIAS,
            tx,
        ));
        (rx, task)
    }

    async fn send(pair: &Loopback, bytes: &[u8]) -> Result<()> {
        let mut stream = pair.sending.open_uni().await?.await?;
        stream.write_all(bytes).await?;
        stream.finish().await?;
        Ok(())
    }

    #[tokio::test]
    async fn blocked_reader_does_not_block_valid_stream_and_waits_for_fin() -> Result<()> {
        timeout(Duration::from_secs(15), async {
            let pair = loopback().await?;
            let (mut rx, task) = receiver(&pair);
            let staged = object(0, 32);
            let mut blocked = pair.sending.open_uni().await?.await?;
            blocked.write_all(&staged.encode_subgroup(ALIAS)?).await?;
            assert!(timeout(Duration::from_millis(100), rx.recv())
                .await
                .is_err());
            let valid = object(1, 32);
            send(&pair, &valid.encode_subgroup(ALIAS)?).await?;
            assert_eq!(rx.recv().await, Some(valid));
            blocked.finish().await?;
            assert_eq!(rx.recv().await, Some(staged));
            drop(rx);
            task.await?;
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn fetch_accumulates_all_chunks_beyond_16k() -> Result<()> {
        timeout(Duration::from_secs(15), async {
            let pair = loopback().await?;
            let (mut rx, task) = receiver(&pair);
            let expected = object(2, 128 * 1024);
            let bytes = moqt::encode_fetch_stream(4, &[expected.to_subgroup(ALIAS)?])?;
            let mut stream = pair.sending.open_uni().await?.await?;
            for chunk in bytes.chunks(4096) {
                stream.write_all(chunk).await?;
            }
            assert!(timeout(Duration::from_millis(100), rx.recv())
                .await
                .is_err());
            stream.finish().await?;
            assert_eq!(rx.recv().await, Some(expected));
            drop(rx);
            task.await?;
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn oversized_fetch_is_rejected_without_poisoning_other_streams() -> Result<()> {
        timeout(Duration::from_secs(15), async {
            let pair = loopback().await?;
            let (mut rx, task) = receiver(&pair);
            let bytes =
                moqt::encode_fetch_stream(4, &[object(0, MAX_FETCH_BYTES).to_subgroup(ALIAS)?])?;
            assert!(bytes.len() > MAX_FETCH_BYTES);
            let mut stream = pair.sending.open_uni().await?.await?;
            // Exceed the cumulative bound across many individually small reads.
            for chunk in bytes.chunks(4096) {
                if stream.write_all(chunk).await.is_err() {
                    break;
                }
            }
            let _ = stream.finish().await;
            let valid = object(1, 32);
            send(&pair, &valid.encode_subgroup(ALIAS)?).await?;
            assert_eq!(rx.recv().await, Some(valid));
            assert!(timeout(Duration::from_millis(100), rx.recv())
                .await
                .is_err());
            drop(rx);
            task.await?;
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn malformed_truncated_reset_and_extra_streams_are_isolated() -> Result<()> {
        timeout(Duration::from_secs(15), async {
            let pair = loopback().await?;
            let (mut rx, task) = receiver(&pair);
            let invalid = object(0, 64).encode_subgroup(ALIAS)?;
            let mut extra = invalid.clone();
            extra.push(0);
            send(&pair, &extra).await?;
            let mut two = invalid.clone();
            two.extend_from_slice(&invalid);
            send(&pair, &two).await?;
            send(&pair, &invalid[..invalid.len() - 1]).await?;
            send(&pair, &[0xff, 0xff]).await?;
            // Give the reader time to stage the complete object before reset.
            let mut reset = pair.sending.open_uni().await?.await?;
            reset.write_all(&invalid).await?;
            assert!(timeout(Duration::from_millis(100), rx.recv())
                .await
                .is_err());
            reset.reset(wtransport::VarInt::from_u32(1))?;
            let fetch = moqt::encode_fetch_stream(4, &[object(0, 64).to_subgroup(ALIAS)?])?;
            send(&pair, &fetch[..fetch.len() - 1]).await?;
            let mut fetch_extra = fetch.clone();
            fetch_extra.push(0);
            send(&pair, &fetch_extra).await?;
            let mut reset_fetch = pair.sending.open_uni().await?.await?;
            reset_fetch.write_all(&fetch).await?;
            assert!(timeout(Duration::from_millis(100), rx.recv())
                .await
                .is_err());
            reset_fetch.reset(wtransport::VarInt::from_u32(1))?;
            let valid = object(99, 32);
            send(&pair, &valid.encode_subgroup(ALIAS)?).await?;
            assert_eq!(rx.recv().await, Some(valid));
            assert!(timeout(Duration::from_millis(100), rx.recv())
                .await
                .is_err());
            drop(rx);
            task.await?;
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn full_reader_capacity_resumes_and_shutdown_reclaims_readers() -> Result<()> {
        timeout(Duration::from_secs(15), async {
            let pair = loopback().await?;
            let (mut rx, task) = receiver(&pair);
            let mut blocked = Vec::new();
            for _ in 0..MAX_RECEIVE_STREAMS {
                let mut stream = pair.sending.open_uni().await?.await?;
                stream.write_all(&[0x50]).await?;
                blocked.push(stream);
            }
            // The following stream cannot be accepted until a reader exits.
            let valid = object(1, 32);
            send(&pair, &valid.encode_subgroup(ALIAS)?).await?;
            assert!(timeout(Duration::from_millis(100), rx.recv())
                .await
                .is_err());
            blocked[0].reset(wtransport::VarInt::from_u32(1))?;
            assert_eq!(rx.recv().await, Some(valid));
            drop(rx);
            task.await?;
            for stream in &mut blocked[1..] {
                let _ = stream.stopped().await;
            }
            let (tx, rx) = mpsc::channel(1);
            let datagrams = tokio::spawn(receive_datagrams(
                pair.receiving.clone(),
                TrackName("video".into()),
                ALIAS,
                tx,
            ));
            drop(rx);
            datagrams.await?;
            let (_rx, task) = receiver(&pair);
            pair.sending
                .close(wtransport::VarInt::from_u32(0), b"test complete");
            task.await?;
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn dropping_subscriber_closes_connection_and_aborts_native_tasks() -> Result<()> {
        timeout(Duration::from_secs(15), async {
            let pair = loopback().await?;
            let mut control_send = pair.receiving.open_uni().await?.await?;
            control_send.write_all(&[1]).await?;
            let mut peer_receive = pair.sending.accept_uni().await?;
            let mut peer_send = pair.sending.open_uni().await?.await?;
            peer_send.write_all(&[1]).await?;
            let control_receive = pair.receiving.accept_uni().await?;
            let native = NativeConnection {
                connection: pair.receiving.clone(),
                endpoint: pair.client,
                control_streams: MoqtControlStreams {
                    _send: control_send,
                    _receive: control_receive,
                },
            };
            let namespace = Namespace {
                tenant_id: "test".into(),
                room_id: RoomId("test".into()),
                publisher_id: UserId("publisher".into()),
            };
            let (subscriber, ()) =
                tokio::try_join!(native.into_subscriber(namespace, "video"), async {
                    let (mut response, mut request) = pair.sending.accept_bi().await?;
                    let _ = read_all_stream(&mut request).await?;
                    response
                        .write_all(&moqt::encode_subscribe_ok(ALIAS)?)
                        .await?;
                    response.finish().await?;
                    Ok::<_, anyhow::Error>(())
                },)?;
            let handles: Vec<_> = subscriber
                .tasks
                .iter()
                .map(JoinHandle::abort_handle)
                .collect();
            let mut blocked = pair.sending.open_uni().await?.await?;
            blocked.write_all(&[0x50]).await?;
            drop(subscriber);
            let _ = pair.sending.closed().await;
            while handles.iter().any(|handle| !handle.is_finished()) {
                tokio::task::yield_now().await;
            }
            let mut byte = [0];
            let _ = peer_receive.read(&mut byte).await;
            Ok(())
        })
        .await?
    }
}
