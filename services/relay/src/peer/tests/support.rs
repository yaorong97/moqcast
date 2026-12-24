use crate::{
    peer::{Direction, PeerManager, PeerSpec},
    stats::forwarding_router,
};
use moqcast_core::{Namespace, RoomId, UserId};
use moqcast_relay::MoqtRelayState;
use serde_json::Value;
use std::{future::Future, net::SocketAddr, sync::Arc, time::Duration};
use tokio::{
    net::TcpListener,
    task::{JoinHandle, JoinSet},
};
use wtransport::{Endpoint, Identity, ServerConfig};

pub(super) struct Task(JoinHandle<()>);
impl Drop for Task {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub(super) struct Relay {
    pub(super) address: SocketAddr,
    pub(super) state: Arc<MoqtRelayState>,
    _task: Task,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
}
impl Relay {
    pub(super) fn new() -> Self {
        Self::bind("127.0.0.1:0".parse().unwrap())
    }

    pub(super) fn bind(address: SocketAddr) -> Self {
        let endpoint = Endpoint::server(
            ServerConfig::builder()
                .with_bind_address(address)
                .with_identity(Identity::self_signed(["localhost", "127.0.0.1"]).unwrap())
                .build(),
        )
        .unwrap();
        let address = endpoint.local_addr().unwrap();
        let state = Arc::new(MoqtRelayState::default());
        let shared = state.clone();
        let (stop, mut stopped) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            let mut sessions = JoinSet::new();
            loop {
                tokio::select! {
                    _ = &mut stopped => {
                        endpoint.close(0u32.into(), b"test relay stopped");
                        sessions.shutdown().await;
                        endpoint.wait_idle().await;
                        break;
                    }
                    incoming = endpoint.accept() => {
                        let state = shared.clone();
                        sessions.spawn(async move {
                            let (connection, session) =
                                crate::accept_media_session(incoming, None, Duration::from_secs(5))
                                    .await
                                    .unwrap();
                            let _ = moqcast_relay::handle_moqt_connection(
                                connection,
                                state,
                                session.token.namespace,
                                session.token.role,
                            )
                            .await;
                        });
                    }
                    _ = sessions.join_next(), if !sessions.is_empty() => {}
                }
            }
        });
        Self {
            address,
            state,
            _task: Task(task),
            stop: Some(stop),
        }
    }

    pub(super) async fn stop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        let _ = (&mut self._task.0).await;
    }

    pub(super) fn url(&self) -> String {
        format!("https://{}/moq", self.address)
    }
}

pub(super) fn namespace() -> Namespace {
    Namespace {
        tenant_id: "demo".into(),
        room_id: RoomId("room".into()),
        publisher_id: UserId("camera".into()),
    }
}

pub(super) fn spec(direction: Direction, endpoint: String) -> PeerSpec {
    PeerSpec {
        direction,
        endpoint,
        namespace: namespace(),
        track: "video".into(),
    }
}

pub(super) async fn api(manager: Arc<PeerManager>) -> (String, Task) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1/forwarding", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        axum::serve(listener, forwarding_router(manager))
            .await
            .unwrap();
    });
    (url, Task(task))
}

pub(super) async fn until(mut predicate: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !predicate() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("state transition within deadline");
}

pub(super) async fn bounded(future: impl Future<Output = ()>) {
    tokio::time::timeout(Duration::from_secs(15), future)
        .await
        .expect("test completed");
}

pub(super) async fn wait_for_state(client: &reqwest::Client, url: &str, state: &str) -> Value {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let response = client
                .get(url)
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap();
            let status: Value = response.json().await.unwrap();
            if status["state"] == state {
                return status;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("forwarding state transition within deadline")
}
