//! Synthetic load on the current Relay registry, cache and subscriber queues.
use anyhow::{ensure, Context, Result};
use clap::Parser;
use moqcast_relay::bench::{QueueBench, Subscriber};
use moqcast_relay_bench::observability::Histogram;
use moqcast_transport::moqt::{Object, ObjectStatus};
use serde_json::json;
use std::time::{Duration, Instant};
use tokio::{sync::watch, task::JoinSet};

#[derive(Debug, Parser)]
#[command(name = "relay-queue-bench")]
struct Args {
    #[arg(long, default_value_t = 30)]
    duration_seconds: u64,
    #[arg(long, default_value_t = 30)]
    fps: u64,
    #[arg(long, default_value_t = 120_000)]
    payload_bytes: usize,
    #[arg(long, default_value_t = 100)]
    subscribers: usize,
    #[arg(long, default_value_t = 0)]
    slow_subscribers: usize,
    #[arg(long, default_value_t = 0)]
    subscriber_delay_ms: u64,
    #[arg(long, default_value_t = 30)]
    keyframe_interval: u64,
    #[arg(long)]
    output: Option<std::path::PathBuf>,
}

struct Consumer {
    subscriber: Subscriber,
    slow: bool,
    delivered: u64,
}

async fn consume(
    mut subscriber: Subscriber,
    mut stop: watch::Receiver<bool>,
    slow: bool,
    delay: Duration,
) -> Consumer {
    let mut delivered = 0;
    loop {
        tokio::select! {
            biased;
            _ = stop.changed() => break,
            object = subscriber.recv() => {
                if object.is_none() {
                    break;
                }
                delivered += 1;
            }
        }
        if !delay.is_zero() {
            tokio::select! {
                biased;
                _ = stop.changed() => break,
                _ = tokio::time::sleep(delay) => {}
            }
        }
    }
    Consumer {
        subscriber,
        slow,
        delivered,
    }
}

fn main() -> Result<()> {
    let runtime = tokio::runtime::Runtime::new().context("failed to initialize Tokio runtime")?;
    runtime.block_on(run())
}

async fn run() -> Result<()> {
    let args = Args::parse();
    ensure!(args.subscribers > 0, "subscribers must be positive");
    ensure!(
        args.slow_subscribers <= args.subscribers,
        "slow subscribers exceed subscribers"
    );
    ensure!(args.duration_seconds > 0, "duration must be positive");
    ensure!(
        args.fps > 0 && args.fps <= 1_000_000_000,
        "fps must be in 1..=1000000000"
    );
    ensure!(
        args.keyframe_interval > 0,
        "keyframe interval must be positive"
    );
    let queue = QueueBench::new(args.subscribers);
    let (stop, stopped) = watch::channel(false);
    let mut workers = JoinSet::new();
    for index in 0..args.subscribers {
        let slow = index < args.slow_subscribers;
        let delay = if slow {
            Duration::from_millis(args.subscriber_delay_ms)
        } else {
            Duration::ZERO
        };
        workers.spawn(consume(queue.subscribe()?, stopped.clone(), slow, delay));
    }
    let started = Instant::now();
    let deadline = started
        .checked_add(Duration::from_secs(args.duration_seconds))
        .context("duration is too large")?;
    let frame_interval = Duration::from_secs_f64(1.0 / args.fps as f64);
    let mut next_frame_at = started;
    let mut sent = 0_u64;
    let mut not_offered = 0_u64;
    let mut push_latency = Histogram::default();
    let mut schedule_lateness = Histogram::default();
    while Instant::now() < deadline {
        schedule_lateness.record(Instant::now().saturating_duration_since(next_frame_at));
        let object = queue.prepare(Object {
            group_id: sent / args.keyframe_interval,
            object_id: sent % args.keyframe_interval,
            subgroup_id: Some(sent % args.keyframe_interval),
            priority: if sent.is_multiple_of(args.keyframe_interval) {
                32
            } else {
                128
            },
            status: ObjectStatus::Normal,
            properties: Vec::new(),
            payload: vec![0x5a; args.payload_bytes].into(),
        });
        let push_started = Instant::now();
        let offered = queue.push(object)?;
        push_latency.record(push_started.elapsed());
        not_offered += (args.subscribers - offered) as u64;
        sent += 1;
        next_frame_at += frame_interval;
        // Never wait past the measurement deadline, even at very low FPS.
        tokio::time::sleep_until(next_frame_at.min(deadline).into()).await;
    }
    let publish_elapsed = started.elapsed().as_secs_f64();
    stop.send_replace(true);
    let mut consumers = Vec::with_capacity(args.subscribers);
    while let Some(result) = workers.join_next().await {
        consumers.push(result?);
    }
    // No publisher or consumer can change counters after this point. Retain
    // receivers until backlog is counted, including ones removed by overflow.
    let snapshot = queue.snapshot();
    let mut fast_delivered = 0;
    let mut slow_delivered = 0;
    let mut queued_objects = 0;
    let mut queued_payload_bytes = 0;
    for consumer in &mut consumers {
        if consumer.slow {
            slow_delivered += consumer.delivered;
        } else {
            fast_delivered += consumer.delivered;
        }
        let pending = consumer.subscriber.drain_pending();
        queued_objects += pending.objects;
        queued_payload_bytes += pending.payload_bytes;
    }
    let delivered = fast_delivered + slow_delivered;
    let dropped = snapshot.dropped_delta + snapshot.dropped_non_delta;
    let expected = sent
        .checked_mul(args.subscribers as u64)
        .context("delivery count overflow")?;
    let accounted =
        delivered as u128 + dropped as u128 + queued_objects as u128 + not_offered as u128;
    let unaccounted = expected as i128 - accounted as i128;
    let enqueue_difference =
        snapshot.enqueued_objects as i128 - delivered as i128 - queued_objects as i128;
    let per_subscriber_fps = |count: u64, subscribers: usize| {
        (subscribers > 0).then(|| count as f64 / publish_elapsed / subscribers as f64)
    };
    let report = json!({
        "implementation": "moqcast-relay/moqt/storage",
        "scope": "single-track registry ingest, bounded cache and subscriber event queues",
        "duration_seconds": publish_elapsed,
        "target_fps": args.fps,
        "publisher_fps": sent as f64 / publish_elapsed,
        "payload_bytes": args.payload_bytes,
        "payload_mbps": sent as f64 * args.payload_bytes as f64 * 8.0 / publish_elapsed / 1_000_000.0,
        "subscribers": args.subscribers,
        "slow_subscribers": args.slow_subscribers,
        "objects_sent": sent,
        "objects_delivered": delivered,
        "fast_objects_delivered": fast_delivered,
        "slow_objects_delivered": slow_delivered,
        "fast_delivered_fps_per_subscriber": per_subscriber_fps(fast_delivered, args.subscribers - args.slow_subscribers),
        "slow_delivered_fps_per_subscriber": per_subscriber_fps(slow_delivered, args.slow_subscribers),
        "objects_dropped": dropped,
        "dropped_delta": snapshot.dropped_delta,
        "dropped_non_delta": snapshot.dropped_non_delta,
        "closed_subscribers": snapshot.disconnected_subscribers,
        "active_listeners_at_stop": snapshot.active_listeners,
        "not_offered_after_close_objects": not_offered,
        "queued_objects_at_stop": queued_objects,
        "queued_payload_bytes_at_stop": queued_payload_bytes,
        "enqueued_objects": snapshot.enqueued_objects,
        "unaccounted_objects": unaccounted,
        "enqueue_counter_difference": enqueue_difference,
        "cached_objects": snapshot.cached_objects,
        "cache_budget_bytes": snapshot.cache_budget_bytes,
        "queue_limit_objects": snapshot.queue_limit_objects,
        "queue_limit_budget_bytes": snapshot.queue_limit_budget_bytes,
        "registry_ingest": push_latency.report(),
        "publisher_schedule_lateness": schedule_lateness.report(),
    });
    let output = serde_json::to_string_pretty(&report)?;
    if let Some(path) = &args.output {
        std::fs::write(path, &output)?;
    }
    println!("{output}");
    ensure!(
        unaccounted == 0 && enqueue_difference == 0,
        "queue accounting mismatch"
    );
    Ok(())
}
