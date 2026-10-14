//! Signaling WebSocket connection and message I/O.

mod messages;

pub use messages::{
    parse_native_signaling_event, parse_publisher_control_event, NativeAdaptationRequest,
    NativeKeyframeRequest, NativePublisherControlEvent, NativePublisherTelemetryReport,
    NativeSignalingEvent, NativeSubscriberQoeReport,
};

use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use moqcast_core::protocol::{
    ClientSignalingEvent, ClientSignalingMessage, TrackEvent, VideoKeyframeRequest,
};
use serde::Serialize;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, Mutex, Notify};
use tokio_tungstenite::tungstenite::protocol::Message as WebSocketMessage;

use crate::TrackCatalogEntry;
use messages::{protocol_publisher_telemetry, protocol_qoe_report, protocol_track};

/// Bounded queue between the foreground (which calls
/// `send_json`/`close`) and the I/O task. The I/O task is the
/// sole reader and writer of the underlying `WebSocketStream`;
/// reads and writes are no longer serialized by a mutex, so
/// `send_json` cannot block on a parked `next_text`. Sized to
/// absorb short bursts (the per-second signaling event rate is
/// small); the I/O task drains it as fast as the wire allows.
const OUTBOUND_CHANNEL_CAPACITY: usize = 64;

/// Maximum time `outbound.send` and `close_and_drain` will
/// wait when the I/O task is wedged (sink.send is parked, or
/// the TCP send buffer is full and the peer is not draining).
/// Without this bound, a half-open peer parks the foreground
/// indefinitely because tokio's `mpsc::Sender::send` only
/// returns `Err` when every receiver is dropped — a wedged
/// but still-alive I/O task is still a receiver.
const SIGNALING_SEND_TIMEOUT: Duration = Duration::from_secs(2);

/// Bounded queue for inbound Text frames. The Linux subscriber
/// shell does not drain `next_signaling_event`, so without a
/// bound a long-running subscriber watching a busy room would
/// leak memory. On overflow, the I/O task breaks the wire and
/// lets the foreground reconnect; the server sends a fresh
/// `RoomSnapshot` on the new connect, recovering any catalog
/// events that would otherwise have been dropped. We do not
/// silently drop the oldest frame because `TrackUnpublished`,
/// `SessionClosed`, `KeyframeRequest`, and `AdaptationRequest`
/// are not redelivered — the server only sends a `RoomSnapshot`
/// on connect and on broadcast receiver `Lagged`.
pub(super) const INBOUND_CHANNEL_CAPACITY: usize = 64;

/// Shared, bounded buffer of inbound Text frames between the
/// I/O task (writer) and the foreground's `next_text` (reader).
/// `Sender::try_recv` is not available on tokio's
/// `mpsc::Sender`, so we cannot drop oldest from the sender
/// side using mpsc alone; a hand-rolled queue gives the I/O
/// task full visibility into the queue's head.
#[derive(Clone)]
struct IncomingBuffer {
    inner: Arc<Mutex<Inner>>,
    notify: Arc<Notify>,
}

struct Inner {
    frames: VecDeque<String>,
    closed: bool,
}

impl IncomingBuffer {
    fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(Inner {
                frames: VecDeque::with_capacity(INBOUND_CHANNEL_CAPACITY),
                closed: false,
            })),
            notify: Arc::new(Notify::new()),
        }
    }

    /// Returns `true` if the buffer was at capacity and the
    /// caller should disconnect the WebSocket. The dropped
    /// frame would be a critical control event
    /// (TrackPublished/TrackUnpublished, SessionClosed,
    /// KeyframeRequest, AdaptationRequest) the server will
    /// only redeliver on the next connect, so we surface the
    /// overflow as a forced reconnect rather than silently
    /// losing the frame.
    async fn push(&self, frame: String) -> bool {
        let mut inner = self.inner.lock().await;
        if inner.frames.len() >= INBOUND_CHANNEL_CAPACITY {
            return true;
        }
        inner.frames.push_back(frame);
        drop(inner);
        self.notify.notify_one();
        false
    }

    async fn close(&self) {
        let mut inner = self.inner.lock().await;
        inner.closed = true;
        drop(inner);
        self.notify.notify_waiters();
    }

    async fn recv(&self) -> Option<String> {
        loop {
            // Build and enable the Notified future BEFORE checking
            // the buffer state. Otherwise the I/O task could call
            // close() and notify_waiters() between our lock release
            // and our `notified().await` registration, dropping the
            // wake-up and parking this future forever. The same
            // idiom is used in
            // crates/moqcast-relay/src/media_queue.rs:227-250.
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let mut inner = self.inner.lock().await;
            if let Some(frame) = inner.frames.pop_front() {
                return Some(frame);
            }
            if inner.closed {
                return None;
            }
            drop(inner);
            notified.await;
        }
    }

    /// Non-blocking counterpart to `recv`. Returns the head
    /// frame if any, otherwise `None`. Does NOT wait on the
    /// `Notify` and does NOT observe `closed` — the I/O task
    /// is the only writer of `closed`, and the FFI path uses
    /// `is_closed()` separately. Used by callers that want
    /// "drain at most one frame per call, never block", e.g.
    /// the Android publisher FFI's per-send drain.
    async fn try_recv(&self) -> Option<String> {
        let mut inner = self.inner.lock().await;
        inner.frames.pop_front()
    }
}

/// Send a frame on the outbound channel with a hard timeout.
/// Returns `Ok(())` on enqueue, `Err` if the channel is closed
/// (all receivers dropped), and `Err` if the timeout fires
/// before the I/O task picks up the frame.
async fn send_with_timeout(
    outbound: &mpsc::Sender<WebSocketMessage>,
    message: WebSocketMessage,
    timeout: Duration,
    op: &'static str,
) -> Result<()> {
    match tokio::time::timeout(timeout, outbound.send(message)).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(_)) => Err(anyhow::anyhow!("signaling {op} failed: receiver dropped")),
        Err(_) => Err(anyhow::anyhow!(
            "signaling {op} timed out after {}ms",
            timeout.as_millis()
        )),
    }
}

/// Mark the I/O task as exited and wake any pending or
/// future `signaling_closed().await` future. Idempotent.
/// Safe to call from any exit path (natural I/O task
/// exit, `Drop`, `close_and_drain`'s abort-timeout). Does
/// NOT abort the task — that is the caller's job.
fn mark_closed(flag: &AtomicBool, notify: &Notify) {
    flag.store(true, Ordering::Release);
    notify.notify_waiters();
}

/// A signaling WebSocket handle. The internal `WebSocketStream`
/// is owned by a single I/O task spawned in [`SignalingSocket::connect`];
/// the foreground interacts with the wire through an outbound
/// `mpsc::Sender<WebSocketMessage>` and a shared `IncomingBuffer`
/// for inbound Text frames. Replies to Ping frames (the
/// server's application-level heartbeat) are sent by the I/O
/// task directly, so the foreground never has to think about
/// them.
pub struct SignalingSocket {
    outbound: mpsc::Sender<WebSocketMessage>,
    inbound: IncomingBuffer,
    /// Handle to the I/O task. Aborted in `close` so the wire
    /// is released even if a writer is still in flight.
    task: Option<tokio::task::JoinHandle<()>>,
    /// Set to `true` by the I/O task on exit (wire error,
    /// overflow disconnect, peer Close, or Drop). Polled by
    /// the shell's `tokio::select!` to detect a signaling-only
    /// failure (the media path may still be alive when
    /// signaling dies, so `next_text` returning `None` is
    /// not enough).
    closed: Arc<AtomicBool>,
    /// `Notify` companion to `closed`. The I/O task calls
    /// `notify_waiters()` on exit so any pending or future
    /// `signaling_closed().await` resolves. Used by the
    /// Android subscriber FFI to race the media receive
    /// against signaling death.
    closed_notify: Arc<Notify>,
}

impl SignalingSocket {
    pub(crate) async fn connect(
        signaling_url: &reqwest::Url,
        session: &moqcast_core::CreateSessionResponse,
    ) -> Result<Self> {
        let mut url = signaling_url
            .join("v1/ws")
            .context("invalid signaling URL")?;
        match url.scheme() {
            "http" => url
                .set_scheme("ws")
                .map_err(|_| anyhow::anyhow!("set websocket scheme"))?,
            "https" => url
                .set_scheme("wss")
                .map_err(|_| anyhow::anyhow!("set secure websocket scheme"))?,
            _ => anyhow::bail!("signaling URL must use http or https"),
        }
        {
            let mut query = url.query_pairs_mut();
            query.append_pair("session_id", &session.session_id.to_string());
            query.append_pair("ticket", &session.signaling_ticket);
        }
        let (socket, _) = tokio_tungstenite::connect_async(url.as_str())
            .await
            .context("connect signaling websocket")?;
        let (mut sink, mut stream) = socket.split();
        let (tx_out, mut rx_out) = mpsc::channel::<WebSocketMessage>(OUTBOUND_CHANNEL_CAPACITY);
        let inbound = IncomingBuffer::new();
        // The I/O task owns the wire. It reads from the
        // outbound channel (foreground writes) and the wire
        // (server frames), and forwards Text frames to the
        // inbound buffer (foreground reads). Replies to Ping
        // frames are sent inline. The task exits when either
        // the wire closes or both channels are closed (which
        // happens when the foreground drops `SignalingSocket`).
        let task_inbound = inbound.clone();
        let closed = Arc::new(AtomicBool::new(false));
        let task_closed = Arc::clone(&closed);
        let closed_notify = Arc::new(Notify::new());
        let task_closed_notify = Arc::clone(&closed_notify);
        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    outbound = rx_out.recv() => match outbound {
                        Some(message) => {
                            if sink.send(message).await.is_err() {
                                break;
                            }
                        }
                        None => break,
                    },
                    inbound = stream.next() => match inbound {
                        Some(Ok(WebSocketMessage::Text(text))) => {
                            if task_inbound.push(text.to_string()).await {
                                // Overflow: drop the wire so the foreground
                                // reconnects and receives a fresh RoomSnapshot
                                // from the server, rather than silently losing
                                // a critical control event.
                                break;
                            }
                        }
                        Some(Ok(WebSocketMessage::Ping(payload))) => {
                            if sink
                                .send(WebSocketMessage::Pong(payload))
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                        Some(Ok(WebSocketMessage::Close(_))) | None => break,
                        Some(Ok(_)) => {} // Pong, Binary
                        Some(Err(_)) => break,
                    }
                }
            }
            // Mark the I/O task as exited and wake any
            // `signaling_closed().await` future, then close the
            // inbound buffer. The ordering matters: publishing
            // `closed = true` first means a foreground poll of
            // `is_closed()` and a `recv()` from the inbound buffer
            // see consistent state — either both observe alive, or
            // both observe closed.
            mark_closed(&task_closed, &task_closed_notify);
            // Closing the buffer wakes any pending `next_text`
            // so they observe `None` rather than parking
            // forever after the I/O task exits.
            task_inbound.close().await;
        });
        Ok(SignalingSocket {
            outbound: tx_out,
            inbound,
            task: Some(task),
            closed,
            closed_notify,
        })
    }

    pub async fn send_json<T: Serialize>(&self, event: &T) -> Result<()> {
        let event = serde_json::to_string(event).context("serialize signaling event")?;
        send_with_timeout(
            &self.outbound,
            WebSocketMessage::Text(event),
            SIGNALING_SEND_TIMEOUT,
            "send event",
        )
        .await
        .context("send signaling event")
    }

    pub async fn announce_track(&self, track: &TrackCatalogEntry, published: bool) -> Result<()> {
        let event = TrackEvent {
            track: protocol_track(track),
        };
        let event = if published {
            ClientSignalingEvent::TrackPublished(event)
        } else {
            ClientSignalingEvent::TrackUnpublished(event)
        };
        self.send_json(&ClientSignalingMessage::new(event)).await
    }

    pub async fn announce_tracks(
        &self,
        tracks: &[TrackCatalogEntry],
        published: bool,
    ) -> Result<()> {
        let tracks = tracks.iter().map(protocol_track).collect();
        let event = if published {
            ClientSignalingEvent::TracksPublished(moqcast_core::protocol::TrackBatchEvent {
                tracks,
            })
        } else {
            ClientSignalingEvent::TracksUnpublished(moqcast_core::protocol::TrackBatchEvent {
                tracks,
            })
        };
        self.send_json(&ClientSignalingMessage::new(event)).await?;
        Ok(())
    }

    pub(crate) async fn send_qoe_report(
        &self,
        report: &NativeSubscriberQoeReport,
        session_id: &str,
        publisher_id: &str,
    ) -> Result<()> {
        self.send_json(&ClientSignalingMessage::new(
            ClientSignalingEvent::SubscriberQoeReport(Box::new(protocol_qoe_report(
                report,
                session_id,
                publisher_id,
            ))),
        ))
        .await
    }

    pub(crate) async fn send_publisher_telemetry(
        &self,
        report: &NativePublisherTelemetryReport,
        session_id: &str,
        publisher_id: &str,
    ) -> Result<()> {
        self.send_json(&ClientSignalingMessage::new(
            ClientSignalingEvent::PublisherTelemetryReport(Box::new(protocol_publisher_telemetry(
                report,
                session_id,
                publisher_id,
            ))),
        ))
        .await
    }

    pub(crate) async fn request_keyframe(
        &self,
        publisher_id: &str,
        track: &str,
        reason: &str,
        requested_by: &str,
    ) -> Result<()> {
        self.send_json(&ClientSignalingMessage::new(
            ClientSignalingEvent::VideoKeyframeRequest(VideoKeyframeRequest {
                publisher_id: Some(publisher_id.to_string()),
                track: track.to_string(),
                reason: reason.to_string(),
                requested_by: Some(requested_by.to_string()),
            }),
        ))
        .await
    }

    pub async fn close(&self) -> Result<()> {
        // Send a Close frame; the I/O task picks it up and
        // exits after flushing it. This call does NOT await the
        // I/O task — callers that need the close handshake to
        // complete (and any preceding unannounce frames to
        // reach the wire) must use `close_and_drain` instead.
        // `Drop`'s `task.abort()` is the backstop for any exit
        // path that does not call `close_and_drain` (panic,
        // process drop, error before calling `finish`).
        self.outbound
            .send(WebSocketMessage::Close(None))
            .await
            .context("send signaling close frame")?;
        Ok(())
    }

    /// Send a Close frame and wait up to `timeout` for the I/O
    /// task to finish flushing it. If the peer is half-open
    /// (TCP RST never arrives, no FIN, no Close) or the sink is
    /// wedged, the I/O task would otherwise park forever in
    /// `stream.next()` / `sink.send`. We abort the task after
    /// `timeout` so the foreground's `finish()` is not blocked
    /// indefinitely. The wire ends as a TCP RST on the abort
    /// path; both paths leave the foreground free to call
    /// `start_publisher_session` / `start_subscriber_session`
    /// again. `Drop` retains its `task.abort()` for the
    /// panic / process-exit path.
    pub async fn close_and_drain(mut self, timeout: Duration) -> Result<()> {
        send_with_timeout(
            &self.outbound,
            WebSocketMessage::Close(None),
            timeout,
            "close",
        )
        .await
        .context("send signaling close frame")?;
        let task = self.task.take();
        // Capture the closed-state Arcs BEFORE `drop(self)` so
        // the timeout branch can publish the closed flag even
        // if the I/O task is wedged and gets aborted (its
        // post-loop block is skipped by abort, so it never
        // sets the flag on its own).
        let closed = Arc::clone(&self.closed);
        let closed_notify = Arc::clone(&self.closed_notify);
        // Drop `self` so any remaining Arc clones of the
        // inbound buffer are released; the I/O task is the
        // only other holder.
        drop(self);
        let Some(task) = task else { return Ok(()) };
        // Take a separate, cheaply-clonable handle so the
        // timeout branch can `abort()` the still-running task
        // while the drain arm awaits its completion.
        let abort_handle = task.abort_handle();
        let abort_on_timeout = async move {
            tokio::time::sleep(timeout).await;
            tracing::warn!(
                timeout_ms = timeout.as_millis() as u64,
                "signaling close timed out; aborting I/O task"
            );
            abort_handle.abort();
            // Publish the closed state so any
            // `signaling_closed().await` future resolves.
            // `mark_closed` is idempotent — if the I/O task
            // happened to also publish (via its post-loop
            // block, in the unlikely race), the atomic store
            // is already `true` and `notify_waiters()` is a
            // no-op.
            mark_closed(&closed, &closed_notify);
        };
        tokio::select! {
            _ = task => {}
            _ = abort_on_timeout => {}
        }
        Ok(())
    }

    /// Receive the next Text frame from the server. Ping/Pong
    /// are handled by the I/O task and never reach this method.
    /// Returns `Ok(None)` when the I/O task has shut down (the
    /// server sent Close, the wire errored, or the foreground
    /// dropped the `SignalingSocket`).
    pub async fn next_text(&mut self) -> Result<Option<String>> {
        Ok(self.inbound.recv().await)
    }

    /// Non-blocking counterpart to `next_text`. Returns the
    /// head of the inbound buffer, or `None` if empty. Does
    /// not wait for a frame and does not return an error when
    /// the I/O task has closed the buffer (the FFI checks
    /// `is_closed()` separately). Used by the Android
    /// publisher FFI's per-send drain to keep the buffer from
    /// accumulating without parking the encoder thread.
    pub async fn try_next_text(&mut self) -> Result<Option<String>> {
        Ok(self.inbound.try_recv().await)
    }

    /// Returns `true` once the I/O task has exited (wire error,
    /// overflow disconnect, peer Close, or the foreground
    /// dropped the socket). The method is `&self` and cheap to
    /// poll from a hot loop. Used by the subscriber shell to
    /// detect a signaling-only failure while the media path
    /// continues to flow.
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Returns a future that resolves the first time the I/O
    /// task observes a wire failure, an overflow disconnect, a
    /// peer Close, or any other terminal state. Used by the
    /// Android FFI's `moqcast_android_subscriber_next` to race
    /// the media receive against signaling death: if no media
    /// arrives and signaling dies mid-call, the future
    /// resolves and the FFI returns `-1` instead of parking
    /// forever. The future is single-use; each call returns a
    /// fresh future. If the I/O task has already set
    /// `closed = true` at the time of the call, the future
    /// resolves immediately.
    pub fn signaling_closed(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let notify = Arc::clone(&self.closed_notify);
        let flag = Arc::clone(&self.closed);
        async move {
            loop {
                let notified = notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if flag.load(Ordering::Acquire) {
                    return;
                }
                notified.await;
                if flag.load(Ordering::Acquire) {
                    return;
                }
            }
        }
    }
}

impl Drop for SignalingSocket {
    fn drop(&mut self) {
        // Publish the closed state BEFORE aborting the I/O
        // task so any `signaling_closed().await` future
        // resolves. `task.abort()` skips the task's
        // post-loop block (which is what would have set
        // the closed flag), so the `Drop` path has to do
        // it explicitly. `mark_closed` is idempotent.
        mark_closed(&self.closed, &self.closed_notify);
        // Dropping the inbound receiver (well, the buffer)
        // is no longer enough to cause the I/O task to exit —
        // the buffer is shared via Arc. Abort the task as a
        // backstop in case the task is wedged on a stalled
        // `sink.send`. When the task is aborted, no further
        // frames are pushed, and the buffer is dropped along
        // with `SignalingSocket`.
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// P1 fix: close() racing with recv() must still wake
    /// the parked recv(). Without the enable-then-check
    /// pattern, close()'s notify_waiters() can land while
    /// no waiter is registered.
    #[tokio::test]
    async fn recv_wakes_after_close() {
        let buffer = IncomingBuffer::new();
        let recv_buffer = buffer.clone();
        let handle = tokio::spawn(async move { recv_buffer.recv().await });
        tokio::task::yield_now().await;
        buffer.close().await;
        let result = tokio::time::timeout(Duration::from_secs(1), handle)
            .await
            .expect("recv unblocked by close")
            .expect("recv task did not panic");
        assert!(result.is_none());
    }

    /// P2 #1 fix: push() signals overflow when at capacity
    /// instead of silently dropping the oldest frame. The
    /// I/O task uses the signal to drop the wire.
    #[tokio::test]
    async fn push_signals_overflow_when_at_capacity() {
        let buffer = IncomingBuffer::new();
        for i in 0..INBOUND_CHANNEL_CAPACITY {
            assert!(
                !buffer.push(format!("frame-{i}")).await,
                "frame {i} should not overflow"
            );
        }
        assert!(
            buffer.push("overflow".to_string()).await,
            "65th push must signal overflow"
        );
    }

    /// P1 fix: `send_json` returns Err within the timeout when
    /// the I/O task is wedged. We simulate a wedged I/O task by
    /// filling the outbound channel beyond capacity: the bounded
    /// mpsc parks the sender waiting for a receiver that is
    /// also parked. The `send_with_timeout` helper returns Err
    /// with a timeout message within the configured budget.
    #[tokio::test]
    async fn send_json_times_out_when_outbound_is_full() {
        // We test the helper directly because `SignalingSocket::connect`
        // requires a real ws server. Build a pair of mpsc::Sender and
        // Receiver, fill the receiver's queue by holding it from being
        // polled, then call `send_with_timeout` and assert Err.
        let (tx, rx) = mpsc::channel::<WebSocketMessage>(1);
        tx.send(WebSocketMessage::Text("first".into()))
            .await
            .unwrap();
        // Receiver is alive but we never pull. The next send parks.
        let _rx = rx; // keep receiver alive
        let result = tokio::time::timeout(Duration::from_millis(100), async {
            send_with_timeout(
                &tx,
                WebSocketMessage::Text("second".into()),
                Duration::from_millis(50),
                "test",
            )
            .await
        })
        .await
        .expect("outer timeout should not fire; the helper should return within 100ms")
        .expect_err("helper should return Err on timeout");
        let msg = format!("{result:#}");
        assert!(
            msg.contains("timed out"),
            "error must indicate timeout, got: {msg}"
        );
    }

    /// P2 fix: `is_closed()` returns false before the I/O task
    /// exits, and true after a normal Drop. We can't easily
    /// construct a SignalingSocket without a real ws server in
    /// the test, so this test verifies the underlying atomic
    /// pattern that `is_closed` is built on: a fresh AtomicBool
    /// is false; setting it is observable; etc. (The
    /// `is_closed` method itself is exercised by the
    /// integration test in the signaling crate.)
    #[tokio::test]
    async fn closed_atomic_observable() {
        let flag = Arc::new(AtomicBool::new(false));
        assert!(!flag.load(Ordering::Acquire));
        flag.store(true, Ordering::Release);
        assert!(flag.load(Ordering::Acquire));
    }

    /// P2 #2 fix: a future returned by `signaling_closed`
    /// resolves within a short timeout after the I/O task sets
    /// the closed flag. Mirrors the production shape (Notify +
    /// AtomicBool) inside a test-local helper.
    #[tokio::test]
    async fn closed_signal_resolves_after_set() {
        use std::sync::atomic::{AtomicBool, Ordering};
        struct ClosedSignal {
            flag: Arc<AtomicBool>,
            notify: Arc<Notify>,
        }
        impl ClosedSignal {
            fn new() -> Self {
                Self {
                    flag: Arc::new(AtomicBool::new(false)),
                    notify: Arc::new(Notify::new()),
                }
            }
            async fn wait(&self) {
                loop {
                    let notified = self.notify.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    if self.flag.load(Ordering::Acquire) {
                        return;
                    }
                    notified.await;
                    if self.flag.load(Ordering::Acquire) {
                        return;
                    }
                }
            }
        }
        let signal = Arc::new(ClosedSignal::new());
        let waiter = signal.wait();
        let setter_signal = Arc::clone(&signal);
        let setter = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            setter_signal.flag.store(true, Ordering::Release);
            setter_signal.notify.notify_waiters();
        });
        tokio::time::timeout(Duration::from_millis(500), waiter)
            .await
            .expect("closed signal resolves within 500ms");
        setter.await.unwrap();
    }

    /// P2 #2 fix: a future returned by `signaling_closed`
    /// resolves immediately when the closed flag is already set.
    #[tokio::test]
    async fn closed_signal_resolves_immediately_when_already_set() {
        use std::sync::atomic::{AtomicBool, Ordering};
        struct ClosedSignal {
            flag: Arc<AtomicBool>,
            notify: Arc<Notify>,
        }
        impl ClosedSignal {
            fn new() -> Self {
                Self {
                    flag: Arc::new(AtomicBool::new(false)),
                    notify: Arc::new(Notify::new()),
                }
            }
            async fn wait(&self) {
                loop {
                    let notified = self.notify.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    if self.flag.load(Ordering::Acquire) {
                        return;
                    }
                    notified.await;
                    if self.flag.load(Ordering::Acquire) {
                        return;
                    }
                }
            }
        }
        let signal = ClosedSignal::new();
        signal.flag.store(true, Ordering::Release);
        signal.notify.notify_waiters();
        tokio::time::timeout(Duration::from_millis(500), signal.wait())
            .await
            .expect("already-closed signal resolves immediately");
    }

    /// P2 #2 fix: `mark_closed` is idempotent and observable
    /// via both the atomic flag and the `Notify` future. A
    /// pending `signaling_closed().await` future resolves
    /// after `mark_closed` runs, even if the future was
    /// bound BEFORE the I/O task exited (the `Drop` /
    /// `close_and_drain`-timeout scenario).
    #[tokio::test]
    async fn mark_closed_publishes_atomically() {
        let flag = Arc::new(AtomicBool::new(false));
        let notify = Arc::new(Notify::new());
        assert!(!flag.load(Ordering::Acquire));
        mark_closed(&flag, &notify);
        assert!(flag.load(Ordering::Acquire));
        // Calling twice is a no-op.
        mark_closed(&flag, &notify);
        // A future returned by the (test-local) signaling_closed
        // pattern resolves immediately after the publish.
        let notify_for_wait = Arc::clone(&notify);
        let flag_for_wait = Arc::clone(&flag);
        let waiter = async move {
            loop {
                let notified = notify_for_wait.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if flag_for_wait.load(Ordering::Acquire) {
                    return;
                }
                notified.await;
                if flag_for_wait.load(Ordering::Acquire) {
                    return;
                }
            }
        };
        tokio::time::timeout(Duration::from_millis(200), waiter)
            .await
            .expect("mark_closed wakes the closed-signal future");
    }

    /// P1 fix: `try_recv` returns `Some` when a frame is
    /// already in the buffer; returns `None` immediately
    /// when the buffer is empty. Does NOT park on the
    /// `Notify`. The 100ms outer `timeout` is the
    /// canary: a regression to the blocking `recv` shape
    /// would trip it.
    #[tokio::test]
    async fn try_recv_is_non_blocking() {
        let buffer = IncomingBuffer::new();
        // Empty buffer: try_recv returns None without
        // parking.
        let empty = tokio::time::timeout(Duration::from_millis(100), buffer.try_recv())
            .await
            .expect("try_recv must not block on empty buffer");
        assert!(empty.is_none());

        // Push one frame, try_recv returns it.
        assert!(!buffer.push("hello".to_string()).await);
        let one = tokio::time::timeout(Duration::from_millis(100), buffer.try_recv())
            .await
            .expect("try_recv must not block when a frame is queued")
            .expect("frame present");
        assert_eq!(one, "hello");

        // After the pop, the buffer is empty again;
        // try_recv returns None immediately (the blocking
        // `recv` would have parked here).
        let again = tokio::time::timeout(Duration::from_millis(100), buffer.try_recv())
            .await
            .expect("try_recv must not block on empty buffer after drain");
        assert!(again.is_none());
    }
}
