//! Bounded, independently cancellable media writes. Opaque MOQT writes keep
//! their reliable API; only the live-media API applies freshness deadlines.
use super::*;
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc,
};
use tokio::task::{JoinError, JoinHandle};

pub(super) struct MediaTask {
    track: TrackName,
    group: u64,
    subgroup: u64,
    bytes: usize,
    started: Instant,
    video: bool,
    opened: Arc<AtomicBool>,
    written: Arc<AtomicBool>,
    write_ms: Arc<AtomicU64>,
    handle: JoinHandle<Result<bool>>,
    outcome: Option<Result<Result<bool>, JoinError>>,
    cancel: Option<tokio::sync::oneshot::Sender<()>>,
}
impl Drop for MediaTask {
    fn drop(&mut self) {
        // Cancellation runs the stream guard, including after FIN was queued.
        self.cancel.take();
    }
}
struct StreamGuard(wtransport::stream::SendStream);
impl Drop for StreamGuard {
    fn drop(&mut self) {
        let _ = self.0.reset(wtransport::VarInt::from_u32(
            moqcast_transport::moqt::stream_error::MOQCAST_ABANDONED_STREAM,
        ));
    }
}
impl Publisher {
    pub(super) fn reap_media(&mut self) {
        let mut i = 0;
        let mut failed = Vec::new();
        let mut write_samples = Vec::new();
        while i < self.media_tasks.len() {
            let task = &mut self.media_tasks[i];
            let outcome = task
                .outcome
                .take()
                .or_else(|| poll_finished_task(&mut task.handle));
            let Some(outcome) = outcome else {
                i += 1;
                continue;
            };
            let task = self.media_tasks.swap_remove(i);
            if task.opened.load(Ordering::Relaxed) {
                *self
                    .subgroup_stream_counts
                    .entry(task.track.clone())
                    .or_default() += 1;
            }
            let elapsed = task.write_ms.load(Ordering::Relaxed);
            if elapsed != u64::MAX {
                write_samples.push(elapsed);
            } else if task.opened.load(Ordering::Relaxed) {
                write_samples.push(task.started.elapsed().as_millis() as u64);
            }
            match outcome
                .context("live media task failed")
                .and_then(|result| result)
            {
                Ok(true) => self.media_acked_bytes += task.bytes as u64,
                Ok(false) => {
                    if task.video {
                        failed.push((task.track.clone(), task.group));
                    }
                }
                Err(error) => {
                    if task.video {
                        failed.push((task.track.clone(), task.group));
                    }
                    tracing::debug!(%error, "live media stream retired");
                }
            }
        }
        for elapsed in write_samples {
            self.record_write_sample(Duration::from_millis(elapsed));
        }
        for (track, group) in failed {
            // An old GOP expiring must not invalidate a newer keyframe.
            if self.media_groups.get(&track) == Some(&group) {
                self.shed_pending_video_after_drop(&track);
            }
        }
        let elapsed_ms = self.media_ack_sample_at.elapsed().as_millis() as u64;
        if elapsed_ms >= 1_000 {
            self.media_goodput_kbps =
                Some((self.media_acked_bytes.saturating_mul(8) / elapsed_ms) as u32);
            self.media_acked_bytes = 0;
            self.media_ack_sample_at = Instant::now();
        }
    }

    pub(super) fn media_pending(&self) -> NativePendingMedia {
        NativePendingMedia {
            objects: self.pending_media.objects
                + self
                    .media_tasks
                    .iter()
                    .filter(|t| !t.written.load(Ordering::Relaxed))
                    .count(),
            bytes: self.pending_media.bytes
                + self.media_tasks.iter().map(|t| t.bytes).sum::<usize>(),
            oldest_age_ms: self.pending_media.oldest_age_ms.max(
                self.media_tasks
                    .iter()
                    .filter(|t| !t.written.load(Ordering::Relaxed))
                    .map(|t| t.started.elapsed().as_millis() as u64)
                    .max()
                    .unwrap_or(0),
            ),
        }
    }

    pub(super) fn cancel_media(&mut self, track: &TrackName, keep_group: Option<u64>) {
        for task in &mut self.media_tasks {
            if &task.track == track && Some(task.group) != keep_group {
                if let Some(cancel) = task.cancel.take() {
                    let _ = cancel.send(());
                }
            }
        }
    }

    pub(super) fn reset_media_subgroup(&mut self, track: &TrackName, group: u64, subgroup: u64) {
        for task in &mut self.media_tasks {
            if &task.track == track && task.group == group && task.subgroup == subgroup {
                if let Some(cancel) = task.cancel.take() {
                    let _ = cancel.send(());
                }
            }
        }
    }

    pub(super) fn queue_media(&mut self, object: &MediaObject, bytes: Vec<u8>) -> Result<()> {
        anyhow::ensure!(
            self.media_tasks.len() < 128,
            "too many pending media streams"
        );
        let closed = self
            .closed_subgroups
            .entry(object.header.track.clone())
            .or_insert_with(|| ClosedSubgroups::new(CLOSED_SUBGROUPS_CAP));
        let key = (object.header.group_id, object.header.object_id);
        anyhow::ensure!(
            !closed.contains(&key),
            "media subgroup has already been retired"
        );
        closed.insert(key);
        let video = matches!(
            object.header.priority,
            ObjectPriority::VideoKeyframe | ObjectPriority::VideoDelta
        );
        if object.header.priority == ObjectPriority::VideoKeyframe {
            self.cancel_media(&object.header.track, Some(object.header.group_id));
            self.media_groups
                .insert(object.header.track.clone(), object.header.group_id);
        }
        let connection = self.connection.clone();
        let priority = 255
            - i32::from(moqcast_transport::media::priority_to_moq(
                object.header.priority,
            ));
        let rtt = self.latest_transport_metrics.smoothed_rtt_ms.unwrap_or(0);
        let budget_ms = if object.header.priority == ObjectPriority::VideoKeyframe {
            1_000
        } else {
            350
        };
        let budget = Duration::from_millis((budget_ms + rtt.saturating_mul(3)).min(2_000));
        let remaining = budget.saturating_sub(Duration::from_millis(object_age_ms(
            object.header.timing.capture_timestamp_us,
        )));
        let (cancel, cancelled) = tokio::sync::oneshot::channel();
        let opened = Arc::new(AtomicBool::new(false));
        let opened_task = opened.clone();
        let write_ms = Arc::new(AtomicU64::new(u64::MAX));
        let write_ms_task = write_ms.clone();
        let written = Arc::new(AtomicBool::new(false));
        let written_task = written.clone();
        let size = bytes.len();
        let handle = tokio::spawn(async move {
            let started = Instant::now();
            let transfer = async {
                let mut stream = StreamGuard(connection.open_uni().await?.await?);
                opened_task.store(true, Ordering::Relaxed);
                stream.0.set_priority(priority);
                stream.0.write_all(&bytes).await?;
                write_ms_task.store(started.elapsed().as_millis() as u64, Ordering::Relaxed);
                written_task.store(true, Ordering::Relaxed);
                stream.0.finish().await?;
                Ok::<bool, anyhow::Error>(true)
            };
            tokio::select! {
                result = tokio::time::timeout(remaining, transfer) => result.unwrap_or(Ok(false)),
                _ = cancelled => Ok(false),
            }
        });
        self.media_tasks.push(MediaTask {
            track: object.header.track.clone(),
            group: object.header.group_id,
            subgroup: object.header.object_id,
            bytes: size,
            started: Instant::now(),
            video,
            opened,
            written,
            write_ms,
            handle,
            outcome: None,
            cancel: Some(cancel),
        });
        Ok(())
    }

    pub(super) async fn finish_media(&mut self) {
        for task in &mut self.media_tasks {
            // Keep completed results in place so cancelling shutdown cannot
            // lose accounting or leave a consumed handle to be polled again.
            if task.outcome.is_none() {
                task.outcome = Some((&mut task.handle).await);
            }
        }
        self.reap_media();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transport::test_support::{connected_pair, namespace};

    #[tokio::test]
    async fn cancelled_finish_keeps_completed_media_accounting() -> Result<()> {
        tokio::time::timeout(Duration::from_secs(5), async {
            let (connection, _peer) = connected_pair().await?;
            let mut publisher = connection
                .into_publisher(namespace(), NativeSenderController::new(Default::default()))
                .await?;
            let track = TrackName("video".into());
            let (complete, pending) = tokio::sync::oneshot::channel();
            let first = tokio::spawn(async { Ok(true) });
            let second = tokio::spawn(async move {
                pending.await?;
                Ok(true)
            });
            while !first.is_finished() {
                tokio::task::yield_now().await;
            }
            for (subgroup, handle) in [first, second].into_iter().enumerate() {
                publisher.media_tasks.push(MediaTask {
                    track: track.clone(),
                    group: 0,
                    subgroup: subgroup as u64,
                    bytes: 10,
                    started: Instant::now(),
                    video: true,
                    opened: Arc::new(AtomicBool::new(true)),
                    written: Arc::new(AtomicBool::new(true)),
                    write_ms: Arc::new(AtomicU64::new(0)),
                    handle,
                    outcome: None,
                    cancel: None,
                });
            }

            {
                let finish = publisher.finish_media();
                tokio::pin!(finish);
                assert!(futures_util::poll!(finish.as_mut()).is_pending());
            }
            assert_eq!(publisher.media_tasks.len(), 2);
            assert!(publisher.media_tasks[0].outcome.is_some());
            complete
                .send(())
                .map_err(|_| anyhow::anyhow!("pending media task was lost"))?;
            publisher.finish_media().await;
            assert!(publisher.media_tasks.is_empty());
            assert_eq!(publisher.subgroup_stream_counts.get(&track), Some(&2));
            Ok::<_, anyhow::Error>(())
        })
        .await?
    }
}
