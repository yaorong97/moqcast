//! WebTransport connection setup and MOQT control stream ownership.
//!
//! Publisher and subscriber implementations retain the endpoint and control
//! streams for the lifetime of the media session.

mod publisher;
mod subscriber;

pub use publisher::Publisher;
pub use subscriber::Subscriber;

use anyhow::{Context, Result};
use moqcast_core::CreateSessionResponse;
use moqcast_transport::moqt;
use reqwest::Url;
use wtransport::{
    endpoint::endpoint_side::Client as EndpointClient, ClientConfig, Connection, Endpoint,
};

pub(crate) struct NativeConnection {
    connection: Connection,
    // Keep the endpoint alive for the entire QUIC session.
    endpoint: Endpoint<EndpointClient>,
    // The control stream must remain open for the lifetime of the session.
    control_streams: MoqtControlStreams,
}

impl NativeConnection {
    pub(crate) async fn connect(
        session: &CreateSessionResponse,
        subscriber: bool,
        allow_insecure_certificate: bool,
    ) -> Result<NativeConnection> {
        let mut media_url = Url::parse(&session.endpoint).context("invalid media endpoint")?;
        {
            let mut query = media_url.query_pairs_mut();
            query.append_pair("token", &session.token);
            if subscriber {
                query.append_pair("role", "subscriber");
            }
        }

        let config = if allow_insecure_certificate {
            ClientConfig::builder()
                .with_bind_default()
                .with_no_cert_validation()
                .build()
        } else {
            ClientConfig::builder()
                .with_bind_default()
                .with_native_certs()
                .build()
        };
        let endpoint = Endpoint::client(config).context("create WebTransport endpoint")?;
        let connection = endpoint
            .connect(media_url.as_str())
            .await
            .context("connect WebTransport media session")?;
        let control_streams = establish_moqt_session(&connection).await?;
        Ok(NativeConnection {
            connection,
            endpoint,
            control_streams,
        })
    }
}

struct MoqtControlStreams {
    _send: wtransport::stream::SendStream,
    _receive: wtransport::stream::RecvStream,
}

async fn establish_moqt_session(connection: &Connection) -> Result<MoqtControlStreams> {
    let mut control = connection.open_uni().await?.await?;
    control
        .write_all(&moqt::encode_setup(&moqt::Setup {
            implementation: "moqcast-native/0.1".into(),
        })?)
        .await?;
    let mut peer_control = connection.accept_uni().await?;
    let _setup = moqt::decode_setup(&read_control_message(&mut peer_control).await?)?;
    Ok(MoqtControlStreams {
        _send: control,
        _receive: peer_control,
    })
}
async fn read_control_message(stream: &mut wtransport::stream::RecvStream) -> Result<Vec<u8>> {
    let mut first = [0_u8; 1];
    stream.read_exact(&mut first).await?;
    let varint_len = 1_usize << (first[0] >> 6);
    let mut message = first.to_vec();
    if varint_len > 1 {
        let mut rest = vec![0_u8; varint_len - 1];
        stream.read_exact(&mut rest).await?;
        message.extend_from_slice(&rest);
    }
    let mut length = [0_u8; 2];
    stream.read_exact(&mut length).await?;
    let body_len = u16::from_be_bytes(length) as usize;
    message.extend_from_slice(&length);
    let mut body = vec![0_u8; body_len];
    stream.read_exact(&mut body).await?;
    message.extend_from_slice(&body);
    Ok(message)
}
