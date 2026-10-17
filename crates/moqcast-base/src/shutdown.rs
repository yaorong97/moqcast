//! Process shutdown signals, independent of client sessions and media cleanup.

use std::{future::Future, io, sync::Arc};
use tokio::{sync::watch, task::JoinHandle};

#[derive(Clone)]
enum SignalState {
    Waiting,
    Interrupted,
    Failed(Arc<io::Error>),
}

/// An explicitly started Ctrl+C listener with a persistent result.
///
/// Concurrent and subsequent waiters observe the same signal or listener error.
/// Dropping this value aborts its task; it does not restore the OS signal handler
/// installed by Tokio. Applications own their cleanup and exit policy.
pub struct CtrlCSignal {
    state: watch::Receiver<SignalState>,
    task: JoinHandle<()>,
}

impl CtrlCSignal {
    /// Start listening inside a Tokio runtime. Registration errors reach [`Self::wait`].
    pub fn listen() -> Self {
        Self::from_future(tokio::signal::ctrl_c())
    }

    fn from_future(signal: impl Future<Output = io::Result<()>> + Send + 'static) -> Self {
        let (sender, state) = watch::channel(SignalState::Waiting);
        let task = tokio::spawn(async move {
            let result = match signal.await {
                Ok(()) => SignalState::Interrupted,
                Err(error) => SignalState::Failed(Arc::new(error)),
            };
            sender.send_replace(result);
        });
        Self { state, task }
    }

    /// Wait for Ctrl+C without consuming the signal. Safe to cancel and retry.
    pub async fn wait(&self) -> io::Result<()> {
        let mut state = self.state.clone();
        let result = state
            .wait_for(|value| !matches!(value, SignalState::Waiting))
            .await
            .map_err(|_| io::Error::other("Ctrl+C listener stopped before reporting a signal"))?;
        match &*result {
            SignalState::Interrupted => Ok(()),
            SignalState::Failed(error) => Err(io::Error::new(error.kind(), Arc::clone(error))),
            SignalState::Waiting => unreachable!("wait_for excludes the waiting state"),
        }
    }
}

impl Drop for CtrlCSignal {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{future, time::Duration};
    use tokio::{sync::oneshot, time::timeout};

    const TIMEOUT: Duration = Duration::from_secs(2);

    #[tokio::test]
    async fn late_and_repeated_waiters_observe_signal() {
        let signal = CtrlCSignal::from_future(future::ready(Ok(())));
        timeout(TIMEOUT, async {
            // Ensure the listener has reported and closed its sender before waiting.
            while !signal.task.is_finished() {
                tokio::task::yield_now().await;
            }
            signal.wait().await.unwrap();
            signal.wait().await.unwrap();
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn concurrent_waiters_all_observe_signal() {
        let (trigger, received) = oneshot::channel();
        let signal = CtrlCSignal::from_future(async move {
            received.await.unwrap();
            Ok(())
        });
        timeout(TIMEOUT, async {
            let (first, second, ()) = tokio::join!(signal.wait(), signal.wait(), async {
                tokio::task::yield_now().await;
                trigger.send(()).unwrap();
            });
            first.unwrap();
            second.unwrap();
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn cancelled_wait_does_not_consume_signal() {
        let (trigger, received) = oneshot::channel();
        let signal = CtrlCSignal::from_future(async move {
            received.await.unwrap();
            Ok(())
        });
        {
            let wait = signal.wait();
            tokio::pin!(wait);
            assert!(matches!(
                std::future::poll_fn(|cx| { std::task::Poll::Ready(wait.as_mut().poll(cx)) }).await,
                std::task::Poll::Pending
            ));
        }
        trigger.send(()).unwrap();
        timeout(TIMEOUT, signal.wait()).await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn listener_errors_are_preserved_for_repeated_waits() {
        let signal = CtrlCSignal::from_future(future::ready(Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "signal registration denied",
        ))));
        for _ in 0..2 {
            let error = timeout(TIMEOUT, signal.wait()).await.unwrap().unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
            assert_eq!(error.to_string(), "signal registration denied");
        }
    }

    #[tokio::test]
    async fn dropping_listener_aborts_pending_task() {
        struct OnDrop(Option<oneshot::Sender<()>>);
        impl Drop for OnDrop {
            fn drop(&mut self) {
                let _ = self.0.take().unwrap().send(());
            }
        }
        let (started, running) = oneshot::channel();
        let (dropped, aborted) = oneshot::channel();
        let signal = CtrlCSignal::from_future(async move {
            let _guard = OnDrop(Some(dropped));
            started.send(()).unwrap();
            future::pending().await
        });
        timeout(TIMEOUT, running).await.unwrap().unwrap();
        drop(signal);
        timeout(TIMEOUT, aborted).await.unwrap().unwrap();
    }
}
