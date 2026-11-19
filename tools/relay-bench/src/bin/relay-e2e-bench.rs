//! Real Relay data-plane load generator; no signaling or codec required.
use anyhow::{ensure, Context, Result};
use clap::Parser;
use moqcast_core::{
    dev_media_token, sign_media_token, MediaObjectHeader, MediaObjectTiming, MediaTokenClaims,
    Namespace, ObjectPriority, PayloadKind, RoomId, SessionRole, TrackName, UserId,
};
use moqcast_relay_bench::{
    observability::{Histogram, Monitor},
    profiling,
    quic::QuicMonitor,
};
use moqcast_transport::{media::MediaObject, moqt};
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{
    task::JoinSet,
    time::{sleep, sleep_until, timeout},
};
use wtransport::{
    endpoint::endpoint_side::Client,
    stream::{RecvStream, SendStream},
    ClientConfig, Connection, Endpoint,
};

#[derive(Parser)]
struct Args {
    #[arg(long, default_value = "https://127.0.0.1:4443/moq")]
    relay: String,
    #[arg(long)]
    insecure: bool,
    #[arg(long, env = "MOQCAST_BENCH_TOKEN_SECRET", hide_env_values = true)]
    token_secret: Option<String>,
    #[arg(long, default_value_t = 10)]
    subscribers: usize,
    /// Subscriber endpoint pool size; 0 preserves one endpoint per subscriber.
    #[arg(long, default_value_t = 0)]
    subscriber_endpoints: usize,
    #[arg(long, default_value_t = 0)]
    slow_subscribers: usize,
    #[arg(long, default_value_t = 0)]
    subscriber_delay_ms: u64,
    #[arg(long, default_value_t = 30)]
    duration_seconds: u64,
    #[arg(long, default_value_t = 30)]
    fps: u64,
    #[arg(long, default_value_t = 120000)]
    payload_bytes: usize,
    #[arg(long, default_value_t = 30)]
    keyframe_interval: u64,
    #[arg(long, default_value_t = 3)]
    drain_seconds: u64,
    #[arg(long)]
    output: Option<std::path::PathBuf>,
    /// Local Relay PID for Linux /proc resource sampling.
    #[arg(long)]
    relay_pid: Option<u32>,
    /// Optional output directory for Linux perf CPU stack recordings.
    #[arg(long)]
    perf_dir: Option<std::path::PathBuf>,
    /// Local interface (e.g. lo or eth0); includes all traffic on it.
    #[arg(long)]
    network_interface: Option<String>,
}

struct Session {
    endpoint: Arc<Endpoint<Client>>,
    connection: Connection,
    _control_send: SendStream,
    _control_recv: RecvStream,
    _request: SendStream,
    _response: RecvStream,
    alias: u64,
}

async fn control(stream: &mut RecvStream) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    loop {
        let mut byte = [0];
        stream.read_exact(&mut byte).await?;
        bytes.push(byte[0]);
        match moqt::decode_varint(&bytes) {
            Ok(_) => break,
            Err(moqt::Error::Incomplete) => continue,
            Err(error) => return Err(error.into()),
        }
    }
    let mut length = [0; 2];
    stream.read_exact(&mut length).await?;
    let mut body = vec![0; u16::from_be_bytes(length) as usize];
    stream.read_exact(&mut body).await?;
    bytes.extend_from_slice(&length);
    bytes.extend_from_slice(&body);
    Ok(bytes)
}

fn client_endpoint(args: &Args) -> Result<Arc<Endpoint<Client>>> {
    let config = if args.insecure {
        ClientConfig::builder()
            .with_bind_default()
            .with_no_cert_validation()
            .build()
    } else {
        ClientConfig::builder()
            .with_bind_default()
            .with_native_certs()
            .build()
    };
    Ok(Arc::new(Endpoint::client(config)?))
}

async fn connect(
    args: &Args,
    namespace: &Namespace,
    role: SessionRole,
    endpoint: Arc<Endpoint<Client>>,
) -> Result<Session> {
    let id = uuid::Uuid::new_v4();
    let token = if let Some(secret) = &args.token_secret {
        sign_media_token(
            &MediaTokenClaims {
                session_id: id,
                role,
                tenant_id: namespace.tenant_id.clone(),
                room_id: namespace.room_id.0.clone(),
                publisher_id: namespace.publisher_id.0.clone(),
                exp: SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs()
                    + args.duration_seconds
                    + args.drain_seconds
                    + 3600,
            },
            secret,
        )?
    } else {
        dev_media_token(id, role, namespace)
    };
    let mut url = reqwest::Url::parse(&args.relay)?;
    url.query_pairs_mut().append_pair("token", &token);
    let subscriber = matches!(role, SessionRole::Subscriber);
    if subscriber {
        url.query_pairs_mut().append_pair("role", "subscriber");
    }
    // Avoid including the URL with credentials in error output.
    let mut options = wtransport::endpoint::ConnectOptions::builder(url.as_str());
    options = options.add_header("wt-available-protocols", "\"moqt-18\"");
    let connection = endpoint
        .connect(options.build())
        .await
        .map_err(|_| anyhow::anyhow!("WebTransport connection failed"))?;
    let mut control_send = connection.open_uni().await?.await?;
    control_send
        .write_all(&moqt::encode_setup("moqcast-relay-bench")?)
        .await?;
    let mut control_recv = connection.accept_uni().await?;
    moqt::decode_setup(&control(&mut control_recv).await?)?;
    let (mut request, mut response) = connection.open_bi().await?.await?;
    let descriptor = moqt::Request {
        request_id: 0,
        namespace: moqt::business_namespace(namespace),
        track: b"bench/video".to_vec(),
        track_alias: if subscriber { None } else { Some(0) },
        parameters: Vec::new(),
        track_properties: Vec::new(),
    };
    let bytes = if subscriber {
        moqt::encode_subscribe(&descriptor)?
    } else {
        moqt::encode_publish(&descriptor)?
    };
    // Keep the request stream open for the session. The relay treats a
    // SUBSCRIBE request stream FIN as the end of the live subscription.
    request.write_all(&bytes).await?;
    let reply = control(&mut response).await?;
    let alias = if subscriber {
        moqt::decode_subscribe_ok(&reply)?.0
    } else {
        moqt::decode_request_ok(&reply)?;
        0
    };
    Ok(Session {
        endpoint,
        connection,
        _control_send: control_send,
        _control_recv: control_recv,
        _request: request,
        _response: response,
        alias,
    })
}

#[derive(Default, serde::Serialize)]
struct Metrics {
    received: u64,
    payload_bytes: u64,
    duplicates_or_reordered: u64,
    invalid_objects: u64,
    stream_errors: u64,
    streams_opened: u64,
    first_frame_ms: Option<f64>,
    first_sequence: Option<u64>,
    last_sequence: Option<u64>,
    sequence_gap_objects: u64,
    // Fixed-size millisecond histogram, final bucket includes >= 60 seconds.
    #[serde(skip)]
    latency: Vec<u64>,
}
impl Metrics {
    fn percentile_ms(&self, percent: u64) -> Option<usize> {
        let count: u64 = self.latency.iter().sum();
        if count == 0 {
            return None;
        }
        let rank = (count * percent).div_ceil(100);
        let mut sum = 0;
        self.latency.iter().position(|n| {
            sum += n;
            sum >= rank
        })
    }
}

fn lock_metrics(metrics: &Mutex<Metrics>) -> Result<std::sync::MutexGuard<'_, Metrics>> {
    metrics
        .lock()
        .map_err(|_| anyhow::anyhow!("subscriber metrics lock poisoned"))
}

async fn receive(
    session: Arc<Session>,
    metrics: Arc<Mutex<Metrics>>,
    clock: Instant,
    delay: Duration,
    keyframe_interval: u64,
) -> Result<()> {
    loop {
        let Ok(mut stream) = session.connection.accept_uni().await else {
            break;
        };
        lock_metrics(&metrics)?.streams_opened += 1;
        let mut decoder = moqt::SubgroupReader::new(moqt::Limits::default());
        let mut buffer = [0; 16384];
        loop {
            let read = match stream.read(&mut buffer).await {
                Ok(Some(n)) => n,
                Ok(None) => {
                    if decoder.finish().is_err() {
                        lock_metrics(&metrics)?.invalid_objects += 1;
                    }
                    break;
                }
                Err(_) => {
                    lock_metrics(&metrics)?.stream_errors += 1;
                    break;
                }
            };
            let objects = match decoder.push(&buffer[..read]) {
                Ok(objects) => objects,
                Err(_) => {
                    lock_metrics(&metrics)?.invalid_objects += 1;
                    break;
                }
            };
            if decoder.header().map(|h| h.track_alias) != Some(session.alias) {
                continue;
            }
            for object in objects {
                let object = MediaObject::from_object(TrackName("bench/video".into()), object);
                record_received(&metrics, &object, clock, keyframe_interval)?;
                if !delay.is_zero() {
                    sleep(delay).await;
                }
            }
        }
    }
    Ok(())
}

fn record_received(
    metrics: &Mutex<Metrics>,
    object: &MediaObject,
    clock: Instant,
    keyframe_interval: u64,
) -> Result<()> {
    let now_us = clock.elapsed().as_micros() as u64;
    // The sender derives each Location from its send counter; invert that
    // mapping, since MOQT carries no track-wide sequence number.
    let sequence = object
        .header
        .group_id
        .saturating_mul(keyframe_interval)
        .saturating_add(object.header.object_id);
    let mut m = lock_metrics(metrics)?;
    if m.last_sequence.is_some_and(|last| sequence <= last) {
        m.duplicates_or_reordered += 1;
        return Ok(());
    }
    let expected = m.last_sequence.map_or(0, |last| last.saturating_add(1));
    m.sequence_gap_objects += sequence.saturating_sub(expected);
    m.first_sequence.get_or_insert(sequence);
    m.last_sequence = Some(sequence);
    m.received += 1;
    m.payload_bytes += object.payload.len() as u64;
    m.first_frame_ms.get_or_insert(now_us as f64 / 1000.0);
    if object.header.timing.capture_timestamp_us > 0 {
        let latency_ms = now_us.saturating_sub(object.header.timing.capture_timestamp_us) / 1000;
        m.latency[latency_ms.min(60000) as usize] += 1;
    }
    Ok(())
}

fn main() -> Result<()> {
    let runtime = tokio::runtime::Runtime::new().context("failed to initialize Tokio runtime")?;
    runtime.block_on(run())
}

async fn run() -> Result<()> {
    let args = Args::parse();
    ensure!(
        args.subscribers > 0 && args.slow_subscribers <= args.subscribers,
        "invalid subscriber counts"
    );
    ensure!(
        args.fps > 0
            && args.fps <= 1000000
            && args.duration_seconds > 0
            && args.keyframe_interval > 0,
        "invalid duration/fps/keyframe interval"
    );
    ensure!(
        (1..=1024 * 1024).contains(&args.payload_bytes),
        "payload must be 1..1048576 bytes"
    );
    let namespace = Namespace {
        tenant_id: "bench".into(),
        room_id: RoomId(uuid::Uuid::new_v4().to_string()),
        publisher_id: UserId("publisher".into()),
    };
    ensure!(
        args.subscriber_endpoints <= args.subscribers,
        "subscriber endpoint count cannot exceed subscribers"
    );
    let endpoint_count = if args.subscriber_endpoints == 0 {
        args.subscribers
    } else {
        args.subscriber_endpoints
    };
    let endpoints = (0..endpoint_count)
        .map(|_| client_endpoint(&args))
        .collect::<Result<Vec<_>>>()?;
    let publisher = timeout(
        Duration::from_secs(15),
        connect(
            &args,
            &namespace,
            SessionRole::Publisher,
            client_endpoint(&args)?,
        ),
    )
    .await
    .context("publisher setup timeout")??;
    let mut sessions = Vec::new();
    for index in 0..args.subscribers {
        sessions.push(
            timeout(
                Duration::from_secs(15),
                connect(
                    &args,
                    &namespace,
                    SessionRole::Subscriber,
                    Arc::clone(&endpoints[index % endpoint_count]),
                ),
            )
            .await
            .with_context(|| format!("subscriber {index} setup timeout"))??,
        );
    }
    eprintln!("Publisher and {} subscribers ready", sessions.len());
    let recordings: Vec<_> = args
        .perf_dir
        .as_ref()
        .map(|dir| {
            let mut recordings = vec![profiling::Recording::start(
                dir,
                "load-generator",
                std::process::id(),
            )];
            if let Some(pid) = args.relay_pid {
                recordings.push(profiling::Recording::start(dir, "relay", pid));
            }
            recordings
        })
        .unwrap_or_default();
    let quic = QuicMonitor::start(
        std::iter::once(("publisher".into(), publisher.connection.clone()))
            .chain(
                sessions
                    .iter()
                    .enumerate()
                    .map(|(i, s)| (format!("subscriber/{i}"), s.connection.clone())),
            )
            .collect(),
    );
    let resources = Monitor::start(args.relay_pid, args.network_interface.clone());
    let clock = Instant::now();
    let mut tasks = JoinSet::new();
    let mut reports = Vec::new();
    // Retain the endpoints until explicit shutdown, even after receive tasks
    // are aborted at the measurement deadline.
    let sessions: Vec<_> = sessions.into_iter().map(Arc::new).collect();
    for (index, session) in sessions.iter().cloned().enumerate() {
        let metrics = Arc::new(Mutex::new(Metrics {
            latency: vec![0; 60001],
            ..Metrics::default()
        }));
        reports.push(Arc::clone(&metrics));
        let delay = if index < args.slow_subscribers {
            args.subscriber_delay_ms
        } else {
            0
        };
        tasks.spawn(receive(
            session,
            metrics,
            clock,
            Duration::from_millis(delay),
            args.keyframe_interval,
        ));
    }
    let mut sent = 0u64;
    let mut wire_bytes = 0u64;
    let mut send_error = None;
    let mut write_latency = Histogram::default();
    let mut schedule_lateness = Histogram::default();
    let mut encode_latency = Histogram::default();
    let duration = Duration::from_secs(args.duration_seconds);
    while clock.elapsed() < duration {
        let scheduled = clock + Duration::from_secs_f64(sent as f64 / args.fps as f64);
        schedule_lateness.record(Instant::now().saturating_duration_since(scheduled));
        let object = MediaObject {
            header: MediaObjectHeader {
                track: TrackName("bench/video".into()),
                group_id: sent / args.keyframe_interval,
                object_id: sent % args.keyframe_interval,
                timing: MediaObjectTiming::legacy(clock.elapsed().as_micros() as u64),
                duration_us: Some(1000000 / args.fps),
                priority: if sent.is_multiple_of(args.keyframe_interval) {
                    ObjectPriority::VideoKeyframe
                } else {
                    ObjectPriority::VideoDelta
                },
                payload_kind: PayloadKind::EncodedVideoChunk,
            },
            payload: vec![0x5a; args.payload_bytes],
        };
        let encode_started = Instant::now();
        let bytes = object.encode_subgroup(0)?;
        encode_latency.record(encode_started.elapsed());
        let write_started = Instant::now();
        let write_result = timeout(Duration::from_secs(5), async {
            let mut stream = publisher.connection.open_uni().await?.await?;
            stream.write_all(&bytes).await?;
            stream.finish().await?;
            Ok::<_, anyhow::Error>(())
        })
        .await;
        write_latency.record(write_started.elapsed());
        match write_result {
            Ok(Ok(())) => {
                sent += 1;
                wire_bytes += bytes.len() as u64;
            }
            _ => {
                send_error = Some("publisher write failed or timed out");
                break;
            }
        }
        let next = Duration::from_secs_f64(sent as f64 / args.fps as f64).min(duration);
        sleep_until((clock + next).into()).await;
    }
    let publish_seconds = clock.elapsed().as_secs_f64();
    let resource_report = resources.finish();
    let quic_report = quic.finish();
    // Keep publisher ownership alive while subscribers drain.
    sleep(Duration::from_secs(args.drain_seconds)).await;
    tasks.abort_all();
    let mut receive_error = None;
    while let Some(result) = tasks.join_next().await {
        let error = match result {
            Ok(Ok(())) => continue,
            Ok(Err(error)) => error,
            Err(error) if error.is_cancelled() => continue,
            Err(error) => error.into(),
        };
        receive_error.get_or_insert(error);
    }
    let profiling_report: Vec<_> = recordings.into_iter().map(|r| r.finish()).collect();
    let close_code = wtransport::VarInt::from_u32(0);
    let close_reason = b"benchmark complete";
    for session in &sessions {
        session.connection.close(close_code, close_reason);
    }
    publisher.connection.close(close_code, close_reason);
    publisher.endpoint.close(close_code, close_reason);
    // Give CONNECTION_CLOSE packets and local QUIC drain timers time to finish.
    // Wait concurrently so shutdown duration does not grow per subscriber.
    let mut shutdown_tasks = JoinSet::new();
    for endpoint in &endpoints {
        endpoint.close(close_code, close_reason);
        let endpoint = Arc::clone(endpoint);
        shutdown_tasks.spawn(async move {
            endpoint.wait_idle().await;
        });
    }
    let shutdown_started = Instant::now();
    let shutdown_complete = timeout(Duration::from_secs(5), async {
        while shutdown_tasks.join_next().await.is_some() {}
        publisher.endpoint.wait_idle().await;
    })
    .await
    .is_ok();
    shutdown_tasks.abort_all();
    while shutdown_tasks.join_next().await.is_some() {}
    if let Some(error) = receive_error {
        return Err(error.context("subscriber receive task failed"));
    }
    let shutdown_report = serde_json::json!({
        "connections_closed": sessions.len() + 1,
        "endpoints_closed": endpoints.len() + 1,
        "local_endpoints_idle": shutdown_complete,
        "elapsed_seconds": shutdown_started.elapsed().as_secs_f64(),
        "note": "local QUIC shutdown only; Relay registry cleanup must be checked via Relay stats",
    });
    let mut received = 0u64;
    let mut aggregate = Metrics {
        latency: vec![0; 60001],
        ..Metrics::default()
    };
    let mut subscribers = Vec::new();
    for (index, metrics) in reports.iter().enumerate() {
        let m = lock_metrics(metrics)?;
        received += m.received;
        for (a, b) in aggregate.latency.iter_mut().zip(&m.latency) {
            *a += *b;
        }
        subscribers.push(serde_json::json!({
            "index": index, "slow": index < args.slow_subscribers, "metrics": &*m,
            "missing_at_deadline": sent.saturating_sub(m.received),
            "latency_p50_ms": m.percentile_ms(50), "latency_p95_ms": m.percentile_ms(95),
            "latency_p99_ms": m.percentile_ms(99),
        }));
    }
    let report = serde_json::json!({
        "target_fps": args.fps,
        "target_duration_seconds": args.duration_seconds,
        "target_objects": args.fps as u128 * args.duration_seconds as u128,
        "target_fps_achievement_percent": sent as f64 / publish_seconds / args.fps as f64 * 100.0,
        "payload_bytes_per_object": args.payload_bytes,
        "keyframe_interval": args.keyframe_interval,
        "slow_subscribers": args.slow_subscribers,
        "subscriber_delay_ms": args.subscriber_delay_ms,
        "publisher_write_latency": write_latency.report(),
        "publisher_encode_latency": encode_latency.report(),
        "publisher_schedule_lateness": schedule_lateness.report(),
        "resources": resource_report,
        "quic": quic_report,
        "subscriber_endpoints": endpoint_count,
        "subscriber_endpoint_mode": if args.subscriber_endpoints == 0 { "per_subscriber" } else { "shared_pool" },
        "cpu_profiles": profiling_report,
        "shutdown": shutdown_report,
        "mode": "video_stream", "stream_framing": "one_object_per_stream", "namespace": namespace.as_moq_path(),
        "publisher_connected": true, "subscribers_connected": reports.len(),
        "publish_seconds": publish_seconds, "drain_seconds": args.drain_seconds,
        "objects_sent": sent, "objects_received": received,
        "expected_deliveries": sent as u128 * args.subscribers as u128,
        "publisher_fps": sent as f64 / publish_seconds,
        "publisher_wire_mbps": wire_bytes as f64 * 8.0 / publish_seconds / 1000000.0,
        "latency_p50_ms": aggregate.percentile_ms(50),
        "latency_p95_ms": aggregate.percentile_ms(95),
        "latency_p99_ms": aggregate.percentile_ms(99),
        "send_error": send_error, "subscribers": subscribers,
    });
    let json = serde_json::to_string_pretty(&report)?;
    if let Some(path) = &args.output {
        std::fs::write(path, &json)?;
    }
    println!("{json}");
    ensure!(
        send_error.is_none(),
        "publisher did not finish successfully"
    );
    ensure!(received > 0, "no media received");
    Ok(())
}
