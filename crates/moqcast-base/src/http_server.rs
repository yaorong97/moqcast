//! HTTP/1 server with connection admission, header deadlines and I/O idle deadlines.
//! The permit lives in the I/O object, including after a WebSocket upgrade.
use axum::Router;
use hyper::server::conn::http1;
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    service::TowerToHyperService,
};
use std::{
    future::Future,
    io,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpStream},
    sync::{watch, OwnedSemaphorePermit, Semaphore},
    task::JoinSet,
    time::Instant,
};

struct AdmittedStream {
    stream: TcpStream,
    _permit: OwnedSemaphorePermit,
    activity: watch::Sender<Instant>,
}
impl AsyncRead for AdmittedStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let result = Pin::new(&mut self.stream).poll_read(cx, buf);
        if matches!(&result, Poll::Ready(Ok(()))) && buf.filled().len() > before {
            let _ = self.activity.send(Instant::now());
        }
        result
    }
}
impl AsyncWrite for AdmittedStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.stream).poll_write(cx, buf);
        if matches!(&result, Poll::Ready(Ok(n)) if *n > 0) {
            let _ = self.activity.send(Instant::now());
        }
        result
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

async fn idle_deadline(mut activity: watch::Receiver<Instant>, timeout: Duration) {
    loop {
        let deadline = *activity.borrow_and_update() + timeout;
        match tokio::time::timeout_at(deadline, activity.changed()).await {
            Ok(Ok(())) => {}
            Ok(Err(_)) => return,
            // Recheck the timestamp in case I/O and the timer became ready together.
            Err(_) if activity.borrow().elapsed() >= timeout => return,
            Err(_) => {}
        }
    }
}

/// Close HTTP connections after `idle_timeout` without a successful read or write,
/// including while waiting for a request body or response. This deadline stops at
/// WebSocket upgrade; upgraded protocols must enforce their own liveness policy.
pub async fn serve(
    listener: TcpListener,
    app: Router,
    max_connections: usize,
    header_timeout: Duration,
    idle_timeout: Duration,
    shutdown: impl Future<Output = ()> + Send,
) -> io::Result<()> {
    let permits = Arc::new(Semaphore::new(max_connections));
    let (stop, _) = watch::channel(false);
    let mut tasks = JoinSet::new();
    tokio::pin!(shutdown);
    let result = loop {
        tokio::select! {
            _ = &mut shutdown => break Ok(()),
            Some(_) = tasks.join_next(), if !tasks.is_empty() => {},
            incoming = listener.accept() => {
                let (stream, _) = match incoming {
                    Ok(incoming) => incoming,
                    Err(error) => break Err(error),
                };
                let Ok(permit) = permits.clone().try_acquire_owned() else {
                    drop(stream);
                    continue;
                };
                let app = app.clone();
                let mut stopped = stop.subscribe();
                tasks.spawn(async move {
                    let mut builder = http1::Builder::new();
                    builder.timer(TokioTimer::new()).header_read_timeout(header_timeout);
                    let (activity, observed_activity) = watch::channel(Instant::now());
                    let io = TokioIo::new(AdmittedStream { stream, _permit: permit, activity });
                    let connection = builder.serve_connection(io, TowerToHyperService::new(app)).with_upgrades();
                    tokio::pin!(connection);
                    tokio::select! {
                        _ = &mut connection => {},
                        // Keep this timer outside the I/O wrapper so it cannot close
                        // an upgraded WebSocket that still owns the connection permit.
                        _ = idle_deadline(observed_activity, idle_timeout) => {},
                        _ = stopped.changed() => {
                            connection.as_mut().graceful_shutdown();
                            let _ = tokio::time::timeout(Duration::from_secs(5), connection).await;
                        }
                    }
                });
            }
        }
    };
    stop.send_replace(true);
    while tasks.join_next().await.is_some() {}
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{extract::ws::WebSocketUpgrade, routing::get};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn read_response(stream: &mut TcpStream) -> Vec<u8> {
        let mut response = Vec::new();
        // EOF or reset both mean the excess connection was rejected.
        let _ = tokio::time::timeout(Duration::from_secs(2), stream.read_to_end(&mut response))
            .await
            .unwrap();
        response
    }

    async fn request_ok(stream: &mut TcpStream) {
        stream
            .write_all(b"GET / HTTP/1.1\r\nHost: test\r\n\r\n")
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            let mut header = Vec::new();
            while !header.ends_with(b"\r\n\r\n") {
                header.push(stream.read_u8().await.unwrap());
            }
            assert!(String::from_utf8_lossy(&header).contains("200 OK"));
            let mut body = [0; 2];
            stream.read_exact(&mut body).await.unwrap();
            assert_eq!(&body, b"ok");
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn idle_keep_alive_expires_and_releases_the_connection_slot() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(serve(
            listener,
            Router::new().route("/", get(|| async { "ok" })),
            1,
            Duration::from_secs(1),
            Duration::from_millis(300),
            async {
                let _ = stopped.await;
            },
        ));
        let mut first = TcpStream::connect(addr).await.unwrap();
        request_ok(&mut first).await;
        let mut rejected = TcpStream::connect(addr).await.unwrap();
        let _ = rejected
            .write_all(b"GET / HTTP/1.1\r\nHost: test\r\n\r\n")
            .await;
        assert!(read_response(&mut rejected).await.is_empty());
        // No Connection: close was sent: the server must close this idle connection itself.
        assert!(read_response(&mut first).await.is_empty());
        let mut next = TcpStream::connect(addr).await.unwrap();
        request_ok(&mut next).await;
        drop(next);
        stop.send(()).unwrap();
        task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn keep_alive_activity_renews_the_idle_deadline() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(serve(
            listener,
            Router::new().route("/", get(|| async { "ok" })),
            1,
            Duration::from_secs(1),
            Duration::from_millis(300),
            async {
                let _ = stopped.await;
            },
        ));
        let mut stream = TcpStream::connect(addr).await.unwrap();
        request_ok(&mut stream).await;
        // Reuse the same socket beyond its original idle deadline.
        for _ in 0..3 {
            tokio::time::sleep(Duration::from_millis(120)).await;
            request_ok(&mut stream).await;
        }
        drop(stream);
        stop.send(()).unwrap();
        task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn partial_headers_expire_and_release_the_connection_slot() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(serve(
            listener,
            Router::new().route("/", get(|| async { "ok" })),
            1,
            Duration::from_millis(100),
            Duration::from_secs(1),
            async {
                let _ = stopped.await;
            },
        ));
        let mut first = TcpStream::connect(addr).await.unwrap();
        first.write_all(b"GET / HTTP/1.1\r\nHost:").await.unwrap();
        // The first accepted socket occupies the only slot even before a request exists.
        let mut second = TcpStream::connect(addr).await.unwrap();
        let _ = second
            .write_all(b"GET / HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n")
            .await;
        assert!(read_response(&mut second).await.is_empty());
        assert!(read_response(&mut first).await.is_empty());
        let mut third = TcpStream::connect(addr).await.unwrap();
        third
            .write_all(b"GET / HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        assert!(String::from_utf8_lossy(&read_response(&mut third).await).contains("200 OK"));
        stop.send(()).unwrap();
        task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn websocket_upgrade_keeps_its_connection_permit_until_socket_drops() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = Router::new().route(
            "/",
            get(|ws: WebSocketUpgrade| async {
                ws.on_upgrade(|mut socket| async move { while socket.recv().await.is_some() {} })
            }),
        );
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(serve(
            listener,
            app,
            1,
            Duration::from_secs(1),
            Duration::from_millis(100),
            async {
                let _ = stopped.await;
            },
        ));
        let mut socket = TcpStream::connect(addr).await.unwrap();
        socket.write_all(b"GET / HTTP/1.1\r\nHost: test\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n").await.unwrap();
        let mut header = Vec::new();
        while !header.ends_with(b"\r\n\r\n") {
            header.push(socket.read_u8().await.unwrap());
        }
        assert!(String::from_utf8_lossy(&header).contains("101 Switching Protocols"));
        tokio::time::sleep(Duration::from_millis(150)).await;
        // An empty masked ping must still receive a pong after the HTTP deadline.
        socket.write_all(&[0x89, 0x80, 0, 0, 0, 0]).await.unwrap();
        let mut pong = [0; 2];
        tokio::time::timeout(Duration::from_secs(2), socket.read_exact(&mut pong))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(pong, [0x8a, 0]);
        let mut rejected = TcpStream::connect(addr).await.unwrap();
        let _ = rejected
            .write_all(b"GET / HTTP/1.1\r\nHost: test\r\n\r\n")
            .await;
        assert!(read_response(&mut rejected).await.is_empty());
        drop(socket);
        // Wait for upgraded I/O teardown, then verify a new HTTP request is admitted.
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let mut next = TcpStream::connect(addr).await.unwrap();
                let _ = next
                    .write_all(b"GET / HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n")
                    .await;
                if !read_response(&mut next).await.is_empty() {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        stop.send(()).unwrap();
        task.await.unwrap().unwrap();
    }
}
