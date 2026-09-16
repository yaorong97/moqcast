use moqcast_core::{verify_media_token, Namespace, SessionRole};
use moqcast_transport::moqt::{self, Request};
use std::collections::HashMap;
use tracing::info;

#[derive(Debug)]
pub(super) struct SessionParams {
    pub(super) token: VerifiedMediaToken,
}

#[derive(Debug, Clone)]
pub(super) struct VerifiedMediaToken {
    pub(super) role: SessionRole,
    pub(super) namespace: Namespace,
}

impl SessionParams {
    pub(super) fn parse(path: &str, token_secret: Option<&str>) -> anyhow::Result<Self> {
        let query = path.split_once('?').map(|(_, query)| query).unwrap_or("");
        let params = query_params(query);
        let token = params
            .get("token")
            .ok_or_else(|| anyhow::anyhow!("missing media token"))?;
        let claims = verify_media_token(token, token_secret)
            .map_err(|error| anyhow::anyhow!("media token rejected: {error}"))?;
        let token = VerifiedMediaToken {
            role: claims.role,
            namespace: claims.namespace(),
        };

        if params.get("role").map(String::as_str) == Some("subscriber") {
            if !matches!(token.role, SessionRole::Subscriber) {
                return Err(anyhow::anyhow!(
                    "subscriber connection requires subscriber token"
                ));
            }
        } else if !matches!(token.role, SessionRole::Publisher) {
            return Err(anyhow::anyhow!(
                "publisher connection requires publisher token"
            ));
        }

        Ok(Self { token })
    }
}

fn query_params(query: &str) -> HashMap<String, String> {
    query
        .split('&')
        .filter(|part| !part.is_empty())
        .map(|part| {
            let (key, value) = part.split_once('=').unwrap_or((part, ""));
            (percent_decode(key), percent_decode(value))
        })
        .collect()
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut output = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' && index + 2 < bytes.len() {
            if let Ok(value) = u8::from_str_radix(&input[index + 1..index + 3], 16) {
                output.push(value);
                index += 3;
                continue;
            }
        }
        output.push(if bytes[index] == b'+' {
            b' '
        } else {
            bytes[index]
        });
        index += 1;
    }
    String::from_utf8_lossy(&output).into_owned()
}

pub(super) struct MoqtControlStreams {
    _send: wtransport::stream::SendStream,
    _receive: wtransport::stream::RecvStream,
}

pub(super) async fn establish_moqt_session(
    connection: &wtransport::Connection,
) -> anyhow::Result<MoqtControlStreams> {
    let mut control = connection.open_uni().await?.await?;
    control
        .write_all(&moqt::encode_setup(&moqt::Setup {
            implementation: "moqcast-relay/0.1".into(),
        })?)
        .await?;

    let mut peer_control = connection.accept_uni().await?;
    let setup = moqt::decode_setup(&read_setup_message(&mut peer_control).await?)?;
    info!(implementation = %setup.implementation, "completed peer MOQT SETUP");
    Ok(MoqtControlStreams {
        _send: control,
        _receive: peer_control,
    })
}

async fn read_setup_message(
    stream: &mut wtransport::stream::RecvStream,
) -> anyhow::Result<Vec<u8>> {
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

pub(super) async fn read_request(
    stream: &mut wtransport::stream::RecvStream,
) -> anyhow::Result<(u64, Request)> {
    let bytes = read_control_message(stream).await?;
    Ok(moqt::decode_request(&bytes)?)
}

/// Reads exactly one length-delimited MOQT control message.  A PUBLISH or
/// SUBSCRIBE request stream stays open after that first message, so waiting
/// for FIN here would incorrectly turn every established subscription into a
/// one-shot request.
pub(super) async fn read_control_message(
    stream: &mut wtransport::stream::RecvStream,
) -> anyhow::Result<Vec<u8>> {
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

pub(super) async fn read_all_stream(
    stream: &mut wtransport::stream::RecvStream,
) -> anyhow::Result<Vec<u8>> {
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
