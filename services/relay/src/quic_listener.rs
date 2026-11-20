use anyhow::Context;
use std::thread::{self, JoinHandle};
use tokio::sync::oneshot;
use wtransport::{endpoint::endpoint_side::Server, Endpoint, ServerConfig};

pub(super) struct QuicListenerThread {
    stop: Option<(oneshot::Sender<()>, JoinHandle<()>)>,
}

impl QuicListenerThread {
    pub(super) async fn start(config: ServerConfig) -> anyhow::Result<(Endpoint<Server>, Self)> {
        let (ready, endpoint) = oneshot::channel();
        let (stop, stopped) = oneshot::channel();
        let thread = thread::Builder::new()
            .name("relay-quic-io".into())
            .spawn(move || {
                let runtime = match tokio::runtime::Builder::new_current_thread()
                    .enable_io()
                    .build()
                {
                    Ok(runtime) => runtime,
                    Err(error) => {
                        let _ = ready.send(Err(error));
                        return;
                    }
                };
                runtime.block_on(async move {
                    // Quinn registers the socket and spawns its endpoint task on the
                    // current runtime. Incoming sessions are driven by the caller.
                    match Endpoint::server(config) {
                        Ok(endpoint) => {
                            if ready.send(Ok(endpoint)).is_ok() {
                                let _ = stopped.await;
                            }
                        }
                        Err(error) => {
                            let _ = ready.send(Err(error));
                        }
                    }
                });
            })
            .context("failed to spawn Relay QUIC listener thread")?;
        let thread = Self {
            stop: Some((stop, thread)),
        };
        let endpoint = endpoint
            .await
            .context("Relay QUIC listener thread exited during startup")?
            .context("failed to open Relay QUIC listener")?;
        Ok((endpoint, thread))
    }
}

impl Drop for QuicListenerThread {
    fn drop(&mut self) {
        if let Some((stop, thread)) = self.stop.take() {
            let _ = stop.send(());
            if thread.join().is_err() {
                tracing::error!("Relay QUIC listener thread panicked");
            }
        }
    }
}
