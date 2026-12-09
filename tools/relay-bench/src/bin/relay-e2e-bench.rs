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
use moqcast_transport::{
    media::{MediaObject, LOC_TIMESTAMP_PROPERTY},
    moqt,
};
use std::{
    collections::{BTreeMap, HashSet},
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{
    task::JoinSet,
    time::{sleep, sleep_until, timeout},
};
use wtransport::{
    endpoint::endpoint_side::Client,
    error::StreamReadError,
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
    /// Override the media delivery timeout in ms; zero omits it for transport-only tests.
    #[arg(long)]
    delivery_timeout_ms: Option<u64>,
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
    let mut length = Vec::new();
    let size = loop {
        let mut byte = [0];
        stream.read_exact(&mut byte).await?;
        length.push(byte[0]);
        match moqt::decode_varint(&length) {
            Ok((size, _)) => break size,
            Err(moqt::Error::Incomplete) => continue,
            Err(error) => return Err(error.into()),
        }
    };
    anyhow::ensure!(
        size <= moqt::wire_limits::DEFAULT_CONTROL_MESSAGE_SIZE_LIMIT as u64,
        "control message too large"
    );
    let mut body = vec![0; size as usize];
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
    options = options.add_header("wt-available-protocols", "\"moqt-23\"");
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
    duplicate_objects: u64,
    reordered_objects: u64,
    invalid_objects: u64,
    stream_errors: u64,
    stream_resets_by_code: BTreeMap<u64, u64>,
    stream_connection_errors: u64,
    stream_protocol_errors: u64,
    streams_opened: u64,
    first_frame_ms: Option<f64>,
    first_sequence: Option<u64>,
    last_sequence: Option<u64>,
    sequence_gap_objects: u64,
    #[serde(skip)]
    seen_sequences: HashSet<u64>,
    // Fixed-size millisecond histogram, final bucket includes >= 60 seconds.
    #[serde(skip)]
    latency: Vec<u64>,
}
impl Metrics {
    fn record(&mut self, sequence: u64, object: ReceivedObject, received_at_us: u64) {
        if !self.seen_sequences.insert(sequence) {
            self.duplicate_objects += 1;
            self.duplicates_or_reordered += 1;
            return;
        }
        if self.last_sequence.is_some_and(|last| sequence < last) {
            self.reordered_objects += 1;
            self.duplicates_or_reordered += 1;
        }
        self.first_sequence.get_or_insert(sequence);
        let largest = self
            .last_sequence
            .map_or(sequence, |last| last.max(sequence));
        self.last_sequence = Some(largest);
        self.received += 1;
        self.sequence_gap_objects = largest + 1 - self.received;
        self.payload_bytes += object.payload_bytes;
        self.first_frame_ms
            .get_or_insert(received_at_us as f64 / 1000.0);
        if let Some(sent_at_us) = object.sent_at_us {
            let latency_ms = received_at_us.saturating_sub(sent_at_us) / 1000;
            self.latency[latency_ms.min(60000) as usize] += 1;
        }
    }

    fn record_stream_error(&mut self, error: StreamReadError) {
        self.stream_errors += 1;
        match error {
            StreamReadError::Reset(code) => {
                *self
                    .stream_resets_by_code
                    .entry(code.into_inner())
                    .or_default() += 1;
            }
            StreamReadError::NotConnected => self.stream_connection_errors += 1,
            StreamReadError::QuicProto => self.stream_protocol_errors += 1,
        }
    }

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

#[derive(Clone, Copy)]
struct ReceiveConfig {
    clock: Instant,
    keyframe_interval: u64,
    target_objects: u64,
}

struct ReceivedObject {
    group: u64,
    object: u64,
    payload_bytes: u64,
    sent_at_us: Option<u64>,
}

enum ObjectReadError {
    Invalid,
    Stream(StreamReadError),
}

async fn read_object(
    mut stream: RecvStream,
    alias: u64,
) -> std::result::Result<ReceivedObject, ObjectReadError> {
    let mut decoder = moqt::SubgroupReader::new_shared(moqt::Limits::default());
    let mut buffer = [0; 16384];
    let mut result = None;
    while let Some(n) = stream
        .read(&mut buffer)
        .await
        .map_err(ObjectReadError::Stream)?
    {
        for object in decoder
            .push(&buffer[..n])
            .map_err(|_| ObjectReadError::Invalid)?
        {
            if result.is_some()
                || decoder.header().map(|h| h.track_alias) != Some(alias)
                || object.status != moqt::ObjectStatus::Normal
            {
                return Err(ObjectReadError::Invalid);
            }
            result = Some(ReceivedObject {
                group: object.group_id,
                object: object.object_id,
                payload_bytes: object.payload.len() as u64,
                sent_at_us: object.properties.iter().find_map(|property| {
                    match (property.kind, &property.value) {
                        (LOC_TIMESTAMP_PROPERTY, moqt::PropertyValue::VarInt(value)) => {
                            Some(*value)
                        }
                        _ => None,
                    }
                }),
            });
        }
    }
    decoder.finish().map_err(|_| ObjectReadError::Invalid)?;
    result.ok_or(ObjectReadError::Invalid)
}

async fn receive_object(
    stream: RecvStream,
    alias: u64,
    metrics: &Mutex<Metrics>,
    config: ReceiveConfig,
) -> Result<()> {
    let result = read_object(stream, alias).await;
    let mut metrics = lock_metrics(metrics)?;
    match result {
        Ok(object) => {
            let sequence = object
                .group
                .checked_mul(config.keyframe_interval)
                .and_then(|base| base.checked_add(object.object));
            if let Some(sequence) = sequence.filter(|&seq| {
                object.object < config.keyframe_interval && seq < config.target_objects
            }) {
                metrics.record(sequence, object, config.clock.elapsed().as_micros() as u64);
            } else {
                metrics.invalid_objects += 1;
            }
        }
        Err(ObjectReadError::Invalid) => metrics.invalid_objects += 1,
        Err(ObjectReadError::Stream(error)) => metrics.record_stream_error(error),
    }
    Ok(())
}

async fn receive(
    session: Arc<Session>,
    metrics: Arc<Mutex<Metrics>>,
    config: ReceiveConfig,
    delay: Duration,
) -> Result<()> {
    while let Ok(stream) = session.connection.accept_uni().await {
        lock_metrics(&metrics)?.streams_opened += 1;
        receive_object(stream, session.alias, &metrics, config).await?;
        if !delay.is_zero() {
            sleep(delay).await;
        }
    }
    Ok(())
}

fn encode_object(object: &MediaObject, delivery_timeout_ms: Option<u64>) -> Result<Vec<u8>> {
    let Some(timeout_ms) = delivery_timeout_ms else {
        return Ok(object.encode_subgroup(0)?);
    };
    let mut object = object.to_object();
    if timeout_ms == 0 {
        object
            .properties
            .retain(|property| property.kind != moqt::property::MAX_CACHE_DURATION);
    } else if let Some(property) = object
        .properties
        .iter_mut()
        .find(|p| p.kind == moqt::property::MAX_CACHE_DURATION)
    {
        property.value = moqt::PropertyValue::VarInt(timeout_ms);
    }
    let mut writer = moqt::SubgroupWriter::new(
        moqt::SubgroupHeader {
            track_alias: 0,
            group_id: object.group_id,
            subgroup_id: moqt::SubgroupIdMode::Explicit(object.object_id),
            priority: Some(object.priority),
            properties: !object.properties.is_empty(),
            end_of_group: false,
            first_object: false,
        },
        moqt::Limits::default(),
    )?;
    let mut bytes = writer.header_bytes().to_vec();
    writer.write_object(&object, &mut bytes)?;
    Ok(bytes)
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
    let target_objects = args
        .fps
        .checked_mul(args.duration_seconds)
        .context("target object count is too large")?;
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
            ReceiveConfig {
                clock,
                keyframe_interval: args.keyframe_interval,
                target_objects,
            },
            Duration::from_millis(delay),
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
        let bytes = encode_object(&object, args.delivery_timeout_ms)?;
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
        aggregate.duplicate_objects += m.duplicate_objects;
        aggregate.reordered_objects += m.reordered_objects;
        aggregate.invalid_objects += m.invalid_objects;
        aggregate.stream_errors += m.stream_errors;
        aggregate.stream_connection_errors += m.stream_connection_errors;
        aggregate.stream_protocol_errors += m.stream_protocol_errors;
        for (&code, &count) in &m.stream_resets_by_code {
            *aggregate.stream_resets_by_code.entry(code).or_default() += count;
        }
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
    let expected_deliveries = sent as u128 * args.subscribers as u128;
    let delivery = serde_json::json!({
        "missing_at_deadline": expected_deliveries.saturating_sub(received.into()),
        "duplicate_objects": aggregate.duplicate_objects,
        "reordered_objects": aggregate.reordered_objects,
        "invalid_objects": aggregate.invalid_objects,
        "stream_errors": aggregate.stream_errors,
        "stream_resets_by_code": aggregate.stream_resets_by_code,
        "stream_connection_errors": aggregate.stream_connection_errors,
        "stream_protocol_errors": aggregate.stream_protocol_errors,
    });
    let report = serde_json::json!({
        "target_fps": args.fps,
        "target_duration_seconds": args.duration_seconds,
        "target_objects": target_objects,
        "target_fps_achievement_percent": sent as f64 / publish_seconds / args.fps as f64 * 100.0,
        "payload_bytes_per_object": args.payload_bytes,
        "keyframe_interval": args.keyframe_interval,
        "delivery_timeout_ms_override": args.delivery_timeout_ms,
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
        "expected_deliveries": expected_deliveries,
        "delivery": delivery,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn late_objects_fill_gaps_and_duplicates_do_not_count_twice() {
        let mut metrics = Metrics {
            latency: vec![0; 60001],
            ..Metrics::default()
        };
        let object = || ReceivedObject {
            group: 0,
            object: 0,
            payload_bytes: 120,
            sent_at_us: Some(1000),
        };
        for sequence in [0, 3, 1, 1] {
            metrics.record(sequence, object(), 3000);
        }
        assert_eq!(metrics.received, 3);
        assert_eq!(metrics.payload_bytes, 360);
        assert_eq!(metrics.sequence_gap_objects, 1);
        assert_eq!(metrics.last_sequence, Some(3));
        assert_eq!(metrics.reordered_objects, 1);
        assert_eq!(metrics.duplicate_objects, 1);
        assert_eq!(metrics.latency[2], 3);
    }

    #[test]
    fn delivery_timeout_override_keeps_the_other_wire_fields() -> Result<()> {
        let object = MediaObject {
            header: MediaObjectHeader {
                track: TrackName("bench/video".into()),
                group_id: 7,
                object_id: 1,
                timing: MediaObjectTiming::legacy(42),
                duration_us: Some(1000),
                priority: ObjectPriority::VideoDelta,
                payload_kind: PayloadKind::EncodedVideoChunk,
            },
            payload: vec![42; 8],
        };
        for (override_ms, expected) in [(None, Some(350)), (Some(0), None), (Some(500), Some(500))]
        {
            let mut reader = moqt::SubgroupReader::new(moqt::Limits::default());
            let objects = reader.push(&encode_object(&object, override_ms)?)?;
            reader.finish()?;
            let [decoded] = objects.as_slice() else {
                anyhow::bail!("expected one object");
            };
            let ttl = decoded.properties.iter().find_map(|property| {
                match (property.kind, &property.value) {
                    (4, moqt::PropertyValue::VarInt(value)) => Some(*value),
                    _ => None,
                }
            });
            assert_eq!(ttl, expected);
            assert_eq!(
                MediaObject::from_object(object.header.track.clone(), decoded.clone()),
                object
            );
        }
        Ok(())
    }
}
