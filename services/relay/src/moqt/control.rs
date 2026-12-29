use super::IO_TIMEOUT;
use moqcast_transport::moqt::{self as wire, protocol as p};
use std::time::Duration;
use tokio::sync::mpsc;
use wtransport::{
    stream::{RecvStream, SendStream},
    Connection, VarInt,
};

pub(super) async fn establish_control(
    connection: &Connection,
    timeout: Duration,
) -> anyhow::Result<(SendStream, RecvStream)> {
    let setup = tokio::time::timeout(timeout, async {
        let mut control_send = connection.open_uni().await?.await?;
        control_send
            .write_all(&p::encode_setup("moqcast-relay/moqt-draft-23")?)
            .await?;
        let mut control_recv = connection.accept_uni().await?;
        let setup = read_control(&mut control_recv).await?;
        p::decode_setup(&setup)?;
        Ok::<_, anyhow::Error>((control_send, control_recv))
    })
    .await;
    match setup {
        Ok(Ok(streams)) => Ok(streams),
        Ok(Err(error)) => {
            connection.close(
                VarInt::from_u32(wire::session_error::PROTOCOL_VIOLATION),
                b"MOQT setup failed",
            );
            Err(error)
        }
        Err(error) => {
            connection.close(
                VarInt::from_u32(wire::session_error::PROTOCOL_VIOLATION),
                b"MOQT setup timed out",
            );
            Err(error.into())
        }
    }
}

// Each framing reader owns its stream in one persistent task. Cancelling a
// select branch never discards a partially-read type, length or message body.
pub(super) struct ControlReader {
    messages: mpsc::Receiver<anyhow::Result<Vec<u8>>>,
    task: tokio::task::AbortHandle,
}
impl ControlReader {
    pub(super) fn spawn(mut stream: RecvStream) -> Self {
        let (tx, messages) = mpsc::channel(8);
        let task = tokio::spawn(async move {
            loop {
                let result = read_control(&mut stream).await;
                let failed = result.is_err();
                if tx.send(result).await.is_err() || failed {
                    break;
                }
            }
        });
        Self {
            messages,
            task: task.abort_handle(),
        }
    }

    pub(super) async fn next(&mut self) -> anyhow::Result<Vec<u8>> {
        self.messages
            .recv()
            .await
            .unwrap_or_else(|| Err(anyhow::anyhow!("control reader ended")))
    }
}
impl Drop for ControlReader {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn read_int(stream: &mut RecvStream) -> anyhow::Result<(u64, Vec<u8>)> {
    let mut first = [0];
    stream.read_exact(&mut first).await?;
    let len = first[0].leading_ones() as usize + 1;
    let mut bytes = vec![first[0]];
    if len > 1 {
        let mut rest = vec![0; len - 1];
        stream.read_exact(&mut rest).await?;
        bytes.extend(rest)
    }
    Ok((wire::decode_varint(&bytes)?.0, bytes))
}

pub(super) async fn read_control(stream: &mut RecvStream) -> anyhow::Result<Vec<u8>> {
    let (_, mut out) = read_int(stream).await?;
    let mut length = Vec::new();
    loop {
        let mut byte = [0];
        stream.read_exact(&mut byte).await?;
        length.push(byte[0]);
        match wire::decode_varint(&length) {
            Ok((_, _)) => break,
            Err(wire::Error::Incomplete) => continue,
            Err(error) => return Err(error.into()),
        }
    }
    let (n, _) = wire::decode_varint(&length)?;
    let n = usize::try_from(n).map_err(|_| anyhow::anyhow!("control message too large"))?;
    anyhow::ensure!(
        n <= wire::wire_limits::DEFAULT_CONTROL_MESSAGE_SIZE_LIMIT,
        "control message too large"
    );
    out.extend(length);
    let mut body = vec![0; n];
    stream.read_exact(&mut body).await?;
    out.extend(body);
    Ok(out)
}

/// A final reply shares one deadline with its FIN acknowledgement.
pub(super) async fn write_control(
    send: &mut SendStream,
    message: &[u8],
    finish: bool,
) -> anyhow::Result<()> {
    let write = async {
        send.write_all(message).await?;
        if finish {
            send.finish().await?;
        }
        Ok(())
    };
    match tokio::time::timeout(IO_TIMEOUT, write).await {
        Ok(result) => result,
        Err(error) => {
            // A cancelled write may have sent only part of the control frame.
            let _ = send.reset(VarInt::from_u32(wire::stream_error::CANCELLED));
            Err(error.into())
        }
    }
}

pub(super) async fn reject(send: &mut SendStream, code: u64, reason: &str) -> anyhow::Result<()> {
    let response = p::encode_request_error(&p::RequestError {
        code,
        retry_interval: 0,
        reason: reason.into(),
        details: Vec::new(),
    })?;
    write_control(send, &response, true).await
}

#[cfg(test)]
mod tests {
    use super::establish_control;
    use crate::moqt::tests::support::loopback;
    use std::time::Duration;

    #[tokio::test]
    async fn incomplete_moqt_setup_times_out_and_closes_the_connection() {
        for partial in [false, true] {
            let (server, client, _server_endpoint, _client_endpoint) = loopback().await;
            let mut held_stream = None;
            if partial {
                let mut stream = client.open_uni().await.unwrap().await.unwrap();
                stream.write_all(&[0]).await.unwrap();
                held_stream = Some(stream);
            }
            assert!(establish_control(&server, Duration::from_millis(50))
                .await
                .is_err());
            tokio::time::timeout(Duration::from_secs(2), client.closed())
                .await
                .unwrap();
            drop(held_stream);
        }
    }
}
