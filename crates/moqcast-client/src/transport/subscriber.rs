//! MOQT subscription and stream/datagram reception, including joining FETCH.

use anyhow::Result;
use moqcast_core::{Namespace, TrackName};
use moqcast_transport::{media::MediaObject, moqt};
use tokio::sync::mpsc;
use wtransport::{endpoint::endpoint_side::Client as EndpointClient, Connection, Endpoint};

use super::{read_control_message, MoqtControlStreams, NativeConnection};

const RECEIVE_CHANNEL_CAPACITY: usize = 128;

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
        tokio::spawn(
            async move { receive_media(connection, stream_track, alias, stream_sender).await },
        );
        tokio::spawn(async move {
            receive_datagrams(datagram_connection, datagram_track, alias, datagram_sender).await
        });
        let fetch_connection = self.connection.clone();
        let fetch_request_id = request_ids.next()?;
        tokio::spawn(async move {
            request_joining_fetch(fetch_connection, fetch_request_id, subscribe_request_id).await
        });
        Ok(Subscriber {
            receiver: rx,
            connection: self.connection,
            endpoint: self.endpoint,
            _control_streams: self.control_streams,
        })
    }
}

pub struct Subscriber {
    receiver: mpsc::Receiver<MediaObject>,
    connection: Connection,
    endpoint: Endpoint<EndpointClient>,
    _control_streams: MoqtControlStreams,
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
    loop {
        let Ok(mut stream) = connection.accept_uni().await else {
            break;
        };
        let mut decoder = moqt::IncrementalSubgroupDecoder::new();
        let mut fetch_buffer = Vec::new();
        let mut read_buffer = vec![0u8; 16 * 1024];
        let mut fetch_stream = false;
        let mut mode_known = false;
        while let Ok(Some(read)) = stream.read(&mut read_buffer).await {
            if !mode_known {
                fetch_buffer.extend_from_slice(&read_buffer[..read]);
            }
            if !mode_known && !fetch_buffer.is_empty() {
                fetch_stream = fetch_buffer[0] == moqt::FETCH_HEADER as u8;
                mode_known = true;
            }
            if fetch_stream {
                continue;
            }
            let Ok(subgroups) = decoder.push_with(&read_buffer[..read], |subgroup| {
                (subgroup.track_alias == alias)
                    .then(|| MediaObject::from_subgroup_ref(track.clone(), subgroup))
            }) else {
                continue;
            };
            for (object, _) in subgroups {
                let Some(Ok(object)) = object else {
                    continue;
                };
                if sender.send(object).await.is_err() {
                    return;
                }
            }
        }
        if fetch_stream {
            if let Ok((_, objects)) = moqt::decode_fetch_stream(&fetch_buffer) {
                for subgroup in objects {
                    let Ok(object) = MediaObject::from_subgroup(track.clone(), subgroup) else {
                        continue;
                    };
                    if sender.send(object).await.is_err() {
                        return;
                    }
                }
            }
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
        let Ok(datagram) = connection.receive_datagram().await else {
            break;
        };
        let Ok(object_datagram) = moqt::decode_object_datagram(&datagram.payload()) else {
            continue;
        };
        if object_datagram.track_alias != alias {
            continue;
        }
        let Ok(object) = MediaObject::from_object_datagram(track.clone(), object_datagram) else {
            continue;
        };
        if sender.send(object).await.is_err() {
            return;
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
