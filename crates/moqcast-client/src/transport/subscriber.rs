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
        let Ok(bytes) = read_all_stream(&mut stream).await else {
            continue;
        };
        if let Ok((_, objects)) = moqt::decode_fetch_stream(&bytes) {
            for subgroup in objects {
                let Ok(object) = MediaObject::from_subgroup(track.clone(), subgroup) else {
                    continue;
                };
                if sender.send(object).await.is_err() {
                    return;
                }
            }
        } else {
            let Ok(subgroup) = moqt::decode_subgroup(&bytes) else {
                continue;
            };
            if subgroup.track_alias != alias {
                continue;
            }
            let Ok(object) = MediaObject::from_subgroup(track.clone(), subgroup) else {
                continue;
            };
            if sender.send(object).await.is_err() {
                return;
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
    if moqt::decode_fetch_ok(&read_all_stream(&mut response).await.unwrap_or_default()).is_err() {
        return;
    }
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
