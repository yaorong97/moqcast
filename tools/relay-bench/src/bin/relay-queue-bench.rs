//! Synthetic Relay media-queue benchmark.

#[path = "../../../../crates/moqcast-relay/src/media_queue.rs"]
mod media_queue;

use clap::Parser;
use media_queue::MediaQueue;
use moqcast_core::{MediaObjectHeader, MediaObjectTiming, ObjectPriority, PayloadKind, TrackName};
use moqcast_transport::media::MediaObject;
use std::{
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use tokio::time::sleep;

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
}

#[tokio::main]
async fn main() {
    let args = Args::parse();
    assert!(
        args.slow_subscribers <= args.subscribers,
        "slow subscribers must not exceed subscribers"
    );
    assert!(
        args.fps > 0 && args.duration_seconds > 0 && args.subscribers > 0,
        "fps, duration and subscribers must be positive"
    );
    let queue = Arc::new(MediaQueue::new());
    let consumed = Arc::new(AtomicU64::new(0));
    let fast_consumed = Arc::new(AtomicU64::new(0));
    let slow_consumed = Arc::new(AtomicU64::new(0));
    let mut workers = Vec::with_capacity(args.subscribers);
    let mut cursors = Vec::with_capacity(args.subscribers);
    for index in 0..args.subscribers {
        let queue = Arc::clone(&queue);
        let consumed = Arc::clone(&consumed);
        let class_consumed = if index < args.slow_subscribers {
            Arc::clone(&slow_consumed)
        } else {
            Arc::clone(&fast_consumed)
        };
        let cursor = queue.subscribe().await;
        cursors.push(cursor.clone());
        let delay = if index < args.slow_subscribers {
            Duration::from_millis(args.subscriber_delay_ms)
        } else {
            Duration::ZERO
        };
        workers.push(tokio::spawn(async move {
            while let Some(_object) = queue.pop(&cursor).await {
                consumed.fetch_add(1, Ordering::Relaxed);
                class_consumed.fetch_add(1, Ordering::Relaxed);
                if !delay.is_zero() {
                    sleep(delay).await;
                }
            }
        }));
    }

    let started = Instant::now();
    let deadline = started + Duration::from_secs(args.duration_seconds);
    let frame_interval = Duration::from_secs_f64(1.0 / args.fps.max(1) as f64);
    let mut next_frame_at = started;
    let mut sent = 0_u64;
    let mut dropped = 0_u64;
    let mut closed_count = 0_u64;
    let mut not_offered = 0_u64;
    let mut abandoned = 0_u64;
    let mut push_latency = Histogram::default();
    let mut schedule_lateness = Histogram::default();
    while Instant::now() < deadline {
        schedule_lateness.record(Instant::now().saturating_duration_since(next_frame_at));
        let priority = if sent.is_multiple_of(args.keyframe_interval.max(1)) {
            ObjectPriority::VideoKeyframe
        } else {
            ObjectPriority::VideoDelta
        };
        let object = Arc::new(MediaObject {
            header: MediaObjectHeader {
                track: TrackName("bench/video".into()),
                group_id: sent / args.keyframe_interval.max(1),
                object_id: sent,
                sequence: sent,
                timing: MediaObjectTiming::legacy(sent),
                duration_us: Some(1_000_000 / args.fps.max(1)),
                priority,
                payload_kind: PayloadKind::EncodedVideoChunk,
            },
            payload: vec![0x5a; args.payload_bytes],
        });
        let push_started = Instant::now();
        let result = queue.push(object).await;
        push_latency.record(push_started.elapsed());
        closed_count += result.disconnects.len() as u64;
        // A cursor closed during this push does not receive the new object.
        not_offered += closed_count;
        abandoned += result.abandoned_on_close;
        dropped += result.dropped_delta + result.dropped_non_delta;
        sent += 1;
        next_frame_at += frame_interval;
        tokio::time::sleep_until(next_frame_at.into()).await;
    }
    // Stop and join consumers before reading counters and queue snapshots.
    // A successful pop and its counter updates contain no intervening await.
    for worker in &workers {
        worker.abort();
    }
    for worker in workers {
        let _ = worker.await;
    }
    let elapsed = started.elapsed().as_secs_f64();
    let mut closed_subscribers = 0usize;
    let mut queued_objects = 0usize;
    let mut queued_bytes = 0usize;
    let mut cursor_dropped_delta = 0u64;
    let mut cursor_dropped_non_delta = 0u64;
    let mut slow_events = 0u64;
    let mut slow_strikes = 0u32;
    for cursor in &cursors {
        let snapshot = queue.snapshot(cursor).await;
        closed_subscribers += usize::from(snapshot.closed);
        if !snapshot.closed {
            queued_objects += snapshot.queued_objects;
            queued_bytes += snapshot.queued_bytes;
        }
        cursor_dropped_delta += snapshot.dropped_delta;
        cursor_dropped_non_delta += snapshot.dropped_non_delta;
        slow_events += snapshot.slow_events;
        slow_strikes = slow_strikes.max(snapshot.slow_strikes);
    }
    for cursor in &cursors {
        queue.unsubscribe(cursor).await;
    }
    let delivered = consumed.load(Ordering::Relaxed);
    let expected = sent as u128 * args.subscribers as u128;
    let accounted = delivered as u128
        + cursor_dropped_delta as u128
        + cursor_dropped_non_delta as u128
        + queued_objects as u128
        + abandoned as u128
        + not_offered as u128;
    println!("closed_subscribers={closed_subscribers}");
    println!("abandoned_on_close_objects={abandoned}");
    println!("not_offered_after_close_objects={not_offered}");
    println!(
        "unaccounted_objects={}",
        expected as i128 - accounted as i128
    );
    println!(
        "drop_counter_difference={}",
        dropped as i128 - cursor_dropped_delta as i128 - cursor_dropped_non_delta as i128
    );
    push_latency.print("queue_push");
    schedule_lateness.print("publisher_schedule_lateness");
    println!("duration_seconds={elapsed:.2}");
    println!("objects_sent={sent}");
    println!("objects_delivered={delivered}");
    println!("objects_dropped={dropped}");
    println!(
        "fast_objects_delivered={}",
        fast_consumed.load(Ordering::Relaxed)
    );
    println!(
        "slow_objects_delivered={}",
        slow_consumed.load(Ordering::Relaxed)
    );
    println!(
        "fast_delivered_fps={:.2}",
        fast_consumed.load(Ordering::Relaxed) as f64
            / elapsed.max(0.001)
            / (args
                .subscribers
                .saturating_sub(args.slow_subscribers)
                .max(1) as f64)
    );
    println!(
        "slow_delivered_fps={:.2}",
        slow_consumed.load(Ordering::Relaxed) as f64
            / elapsed.max(0.001)
            / args.slow_subscribers.max(1) as f64
    );
    println!("cursor_dropped_delta={cursor_dropped_delta}");
    println!("cursor_dropped_non_delta={cursor_dropped_non_delta}");
    println!("cursor_slow_events={slow_events}");
    println!("cursor_max_slow_strikes={slow_strikes}");
    println!("queued_objects={queued_objects}");
    println!("queued_bytes={queued_bytes}");
    println!("publisher_fps={:.2}", sent as f64 / elapsed.max(0.001));
    println!("delivered_fps={:.2}", delivered as f64 / elapsed.max(0.001));
    println!(
        "delivered_fps_per_subscriber={:.2}",
        delivered as f64 / elapsed.max(0.001) / args.subscribers.max(1) as f64
    );
    println!(
        "payload_mbps={:.2}",
        sent as f64 * args.payload_bytes as f64 * 8.0 / elapsed.max(0.001) / 1_000_000.0
    );
}

// Fixed-memory logarithmic histogram: reported percentiles are bucket upper
// bounds in microseconds. Push includes lock wait and queue work, not allocation.
struct Histogram {
    buckets: [u64; 65],
    count: u64,
    total_us: u128,
    max_us: u64,
}

impl Default for Histogram {
    fn default() -> Self {
        Self {
            buckets: [0; 65],
            count: 0,
            total_us: 0,
            max_us: 0,
        }
    }
}

impl Histogram {
    fn record(&mut self, elapsed: Duration) {
        let us = elapsed.as_micros().min(u64::MAX as u128) as u64;
        let bucket = if us == 0 {
            0
        } else {
            (64 - us.leading_zeros()) as usize
        };
        self.buckets[bucket] += 1;
        self.count += 1;
        self.total_us += us as u128;
        self.max_us = self.max_us.max(us);
    }

    fn percentile(&self, percent: u64) -> u64 {
        if self.count == 0 {
            return 0;
        }
        let rank = (self.count as u128 * percent as u128).div_ceil(100);
        let mut cumulative = 0u128;
        for (index, count) in self.buckets.iter().enumerate() {
            cumulative += *count as u128;
            if cumulative >= rank {
                return if index == 64 {
                    u64::MAX
                } else {
                    (1u64 << index) - 1
                };
            }
        }
        self.max_us
    }

    fn print(&self, name: &str) {
        for percent in [50, 95, 99] {
            println!("{name}_p{percent}_upper_us={}", self.percentile(percent));
        }
        println!("{name}_max_us={}", self.max_us);
        println!(
            "{name}_mean_us={:.2}",
            self.total_us as f64 / self.count.max(1) as f64
        );
    }
}
