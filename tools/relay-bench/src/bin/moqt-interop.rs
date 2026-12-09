//! Local, moqcast-only draft-23 transport probes. Not independent interop proof.
use anyhow::{ensure, Context, Result};
use clap::Parser;
use moqcast_client::{NativeClient, NativeClientConfig};
use moqcast_core::{
    dev_media_token, CreateSessionResponse, MediaCongestionPolicy, MediaProtocolVersion, Namespace,
    RoomId, SelectedCapabilities, SessionRole, TrackName, UserId, PROTOCOL_SCHEMA_VERSION,
};
use moqcast_transport::moqt::{self as wire, protocol as p};
use serde::Serialize;
use std::{sync::Arc, time::Duration};
use tokio::time::timeout;
use wtransport::{
    endpoint::endpoint_side::Client,
    stream::{RecvStream, SendStream},
    ClientConfig, Connection, Endpoint, VarInt,
};

const DEADLINE: Duration = Duration::from_secs(5);
const MAX_RECEIVED: usize = 1024 * 1024;

#[derive(Parser)]
#[command(
    about = "Local moqcast-only opaque draft-23 probes (not independent interoperability proof)"
)]
struct Args {
    /// Only loopback HTTPS endpoints are accepted; no public endpoints.
    #[arg(long, default_value = "https://127.0.0.1:4443/moq")]
    relay: String,
    /// Permit a self-signed certificate on the loopback endpoint only.
    #[arg(long)]
    insecure: bool,
    #[arg(long, default_value = "interop-local")]
    tenant: String,
    #[arg(long, default_value = "transport-probe")]
    room: String,
    #[arg(long, default_value = "opaque-probe")]
    publisher: String,
    /// Existing authorized business-session credential; omitted uses local dev token.
    #[arg(long, env = "MOQCAST_INTEROP_PUBLISHER_TOKEN", hide_env_values = true)]
    publisher_token: Option<String>,
    #[arg(long, env = "MOQCAST_INTEROP_SUBSCRIBER_TOKEN", hide_env_values = true)]
    subscriber_token: Option<String>,
}

#[derive(Serialize)]
struct Summary {
    suite: &'static str,
    independent_interoperability: bool,
    external_end_to_end: &'static str,
    passed: Vec<&'static str>,
    failed: Option<String>,
}
impl Summary {
    fn pass(&mut self, name: &'static str) {
        self.passed.push(name);
    }
}
struct Session {
    connection: Connection,
    _endpoint: Arc<Endpoint<Client>>,
    _control_send: SendStream,
    _control_recv: RecvStream,
}
impl Drop for Session {
    fn drop(&mut self) {
        self.connection.close(
            VarInt::from_u32(wire::session_error::NO_ERROR),
            b"local probe complete",
        );
    }
}
struct Request {
    send: SendStream,
    recv: Option<RecvStream>,
}
impl Request {
    fn recv(&mut self) -> Result<&mut RecvStream> {
        self.recv.as_mut().context("request was cancelled")
    }

    fn cancel(&mut self) {
        let _ = self
            .send
            .reset(VarInt::from_u32(wire::stream_error::CANCELLED));
        if let Some(recv) = self.recv.take() {
            recv.stop(VarInt::from_u32(wire::stream_error::CANCELLED));
        }
    }
}
impl Drop for Request {
    fn drop(&mut self) {
        self.cancel();
    }
}

fn local_url(args: &Args, subscriber: bool) -> Result<reqwest::Url> {
    let mut url =
        reqwest::Url::parse(&args.relay).map_err(|_| anyhow::anyhow!("invalid relay URL"))?;
    ensure!(url.scheme() == "https", "relay must use HTTPS");
    ensure!(
        url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none(),
        "relay URL must not contain credentials, query or fragment"
    );
    let local = url
        .host_str()
        .and_then(|host| {
            host.trim_matches(['[', ']'])
                .parse::<std::net::IpAddr>()
                .ok()
        })
        .is_some_and(|ip| ip.is_loopback());
    ensure!(local, "relay URL must use a literal loopback IP address");
    let ns = namespace(args);
    let role = if subscriber {
        SessionRole::Subscriber
    } else {
        SessionRole::Publisher
    };
    let token = if subscriber {
        &args.subscriber_token
    } else {
        &args.publisher_token
    };
    let token = token
        .clone()
        .unwrap_or_else(|| dev_media_token(uuid::Uuid::new_v4(), role, &ns));
    url.query_pairs_mut().append_pair("token", &token);
    if subscriber {
        url.query_pairs_mut().append_pair("role", "subscriber");
    }
    Ok(url)
}

fn namespace(args: &Args) -> Namespace {
    Namespace {
        tenant_id: args.tenant.clone(),
        room_id: RoomId(args.room.clone()),
        publisher_id: UserId(args.publisher.clone()),
    }
}

fn native_session(args: &Args, token: String) -> CreateSessionResponse {
    CreateSessionResponse {
        schema_version: PROTOCOL_SCHEMA_VERSION,
        session_id: uuid::Uuid::new_v4(),
        endpoint: args.relay.clone(),
        namespace: namespace(args),
        token,
        signaling_ticket: String::new(),
        media_certificate_hash: None,
        congestion_policy: MediaCongestionPolicy::default(),
        selected: SelectedCapabilities {
            transport: "webtransport".into(),
            moq_draft: "draft-23".into(),
            object_format: "opaque-test".into(),
            media_protocol: MediaProtocolVersion::Moqt,
            video_codec: None,
            audio_codec: None,
            allowed_video_profiles: Vec::new(),
        },
    }
}

async fn native_client_roundtrip(args: &Args, summary: &mut Summary) -> Result<()> {
    let ns = namespace(args);
    let publisher_token = args
        .publisher_token
        .clone()
        .unwrap_or_else(|| dev_media_token(uuid::Uuid::new_v4(), SessionRole::Publisher, &ns));
    let subscriber_token = args
        .subscriber_token
        .clone()
        .unwrap_or_else(|| dev_media_token(uuid::Uuid::new_v4(), SessionRole::Subscriber, &ns));
    let client = NativeClient::new(NativeClientConfig {
        signaling_url: reqwest::Url::parse(&args.relay)?,
        allow_insecure_certificate: args.insecure,
    });
    let publisher_session = native_session(args, publisher_token);
    let subscriber_session = native_session(args, subscriber_token);
    let mut publisher = client.connect_publisher(&publisher_session).await?;
    let track = TrackName("native-client-probe".into());
    let subgroup_id = 7;
    let first = wire::Object {
        group_id: 1,
        object_id: 0,
        subgroup_id: Some(subgroup_id),
        priority: 32,
        status: wire::ObjectStatus::Normal,
        properties: Vec::new(),
        payload: vec![0xa1; 2048].into(),
    };
    publisher.send(&track, &first).await?;
    let mut subscriber = client
        .connect_subscriber(&subscriber_session, &track.0)
        .await?;
    // Keep the PUBLISH request stream and subgroup alive across the successful
    // ACK: this second object must reach the same native subscriber.
    let second = wire::Object {
        object_id: 1,
        payload: vec![0xb2; 2048].into(),
        ..first.clone()
    };
    publisher.send(&track, &second).await?;
    publisher
        .finish_subgroup(&track, first.group_id, subgroup_id)
        .await?;
    let mut received = Vec::new();
    while received.len() < 2 {
        let object = timeout(DEADLINE, subscriber.next())
            .await?
            .context("NativeClient subscriber did not receive object")?;
        received.push(object);
    }
    ensure!(
        received == vec![first.clone(), second.clone()],
        "NativeClient object roundtrip mismatch: received {received:?}"
    );
    summary.pass("actual_relay_native_client_publish_subscribe_after_ack");
    Ok(())
}

fn endpoint(args: &Args) -> Result<Arc<Endpoint<Client>>> {
    let builder = ClientConfig::builder().with_bind_default();
    let config = if args.insecure {
        builder.with_no_cert_validation().build()
    } else {
        builder.with_native_certs().build()
    };
    Ok(Arc::new(Endpoint::client(config)?))
}

async fn read_control(recv: &mut RecvStream) -> Result<Vec<u8>> {
    timeout(DEADLINE, async {
        let mut first = [0];
        recv.read_exact(&mut first).await?;
        let n = first[0].leading_ones() as usize + 1;
        let mut out = vec![0; n];
        out[0] = first[0];
        recv.read_exact(&mut out[1..]).await?;
        wire::decode_varint(&out)?;
        let mut length = Vec::new();
        let size = loop {
            let mut byte = [0];
            recv.read_exact(&mut byte).await?;
            length.push(byte[0]);
            match wire::decode_varint(&length) {
                Ok((size, _)) => break size,
                Err(wire::Error::Incomplete) => continue,
                Err(error) => return Err(error.into()),
            }
        };
        anyhow::ensure!(
            size <= wire::wire_limits::DEFAULT_CONTROL_MESSAGE_SIZE_LIMIT as u64,
            "control message too large"
        );
        let mut body = vec![0; size as usize];
        recv.read_exact(&mut body).await?;
        out.extend(length);
        out.extend(body);
        Ok::<_, anyhow::Error>(out)
    })
    .await
    .context("control read deadline")?
}

async fn connect(args: &Args, subscriber: bool) -> Result<Session> {
    let endpoint = endpoint(args)?;
    let url = local_url(args, subscriber)?;
    let options = wtransport::endpoint::ConnectOptions::builder(url.as_str())
        .add_header("wt-available-protocols", "\"moqt-23\"")
        .build();
    let connection = timeout(DEADLINE, endpoint.connect(options))
        .await
        .context("CONNECT deadline")?
        .map_err(|_| anyhow::anyhow!("loopback WebTransport CONNECT failed"))?;
    // Upstream wtransport does not expose CONNECT response headers; this
    // probe validates the offer's admission and standard SETUP, not wt-protocol.
    let mut control_send = timeout(DEADLINE, async {
        Ok::<_, anyhow::Error>(connection.open_uni().await?.await?)
    })
    .await??;
    control_send
        .write_all(&p::encode_setup("moqcast-local-interop-probe")?)
        .await?;
    let mut control_recv = timeout(DEADLINE, connection.accept_uni()).await??;
    p::decode_setup(&read_control(&mut control_recv).await?)?;
    Ok(Session {
        connection,
        _endpoint: endpoint,
        _control_send: control_send,
        _control_recv: control_recv,
    })
}

async fn request(session: &Session, bytes: &[u8]) -> Result<Request> {
    let (mut send, recv) = timeout(DEADLINE, async {
        Ok::<_, anyhow::Error>(session.connection.open_bi().await?.await?)
    })
    .await??;
    timeout(DEADLINE, send.write_all(bytes)).await??;
    Ok(Request {
        send,
        recv: Some(recv),
    })
}

fn descriptor(args: &Args, id: u64, track: &[u8], alias: Option<u64>) -> p::Request {
    p::Request {
        request_id: id,
        namespace: p::business_namespace(&namespace(args)),
        track: track.to_vec(),
        track_alias: alias,
        parameters: Vec::new(),
        track_properties: Vec::new(),
    }
}

fn properties() -> Vec<wire::Property> {
    vec![
        wire::Property {
            kind: 100,
            value: wire::PropertyValue::VarInt(65537),
        },
        wire::Property {
            kind: 101,
            value: wire::PropertyValue::Bytes(vec![0, 255, 128, 42]),
        },
    ]
}

fn fixtures() -> Vec<wire::Object> {
    vec![
        wire::Object {
            group_id: 7,
            object_id: 2,
            subgroup_id: Some(5),
            priority: 37,
            status: wire::ObjectStatus::Normal,
            properties: properties(),
            payload: vec![0, 255, 128, 1, 0, 254].into(),
        },
        wire::Object {
            group_id: 7,
            object_id: 9,
            subgroup_id: Some(5),
            priority: 37,
            status: wire::ObjectStatus::Normal,
            properties: Vec::new(),
            payload: Default::default(),
        },
        wire::Object {
            group_id: 7,
            object_id: 10,
            subgroup_id: Some(5),
            priority: 37,
            status: wire::ObjectStatus::EndOfGroup,
            properties: Vec::new(),
            payload: Default::default(),
        },
    ]
}

async fn publish_objects(session: &Session, objects: &[wire::Object]) -> Result<()> {
    let header = wire::SubgroupHeader {
        track_alias: 19,
        group_id: 7,
        subgroup_id: wire::SubgroupIdMode::Explicit(5),
        priority: Some(37),
        properties: true,
        end_of_group: false,
        first_object: true,
    };
    let mut writer = wire::SubgroupWriter::new(header, wire::Limits::default())?;
    let mut bytes = writer.header_bytes().to_vec();
    for object in objects {
        writer.write_object(object, &mut bytes)?;
    }
    let mut send = timeout(DEADLINE, async {
        Ok::<_, anyhow::Error>(session.connection.open_uni().await?.await?)
    })
    .await??;
    // Deliberately fragment wire headers and opaque payloads.
    for part in bytes.chunks(3) {
        send.write_all(part).await?;
    }
    timeout(DEADLINE, send.finish()).await??;
    Ok(())
}

async fn receive_live(session: &Session, alias: u64) -> Result<Vec<wire::Object>> {
    timeout(DEADLINE, async {
        let mut recv = session.connection.accept_uni().await?;
        let mut reader = wire::SubgroupReader::new(wire::Limits::default());
        let mut objects = Vec::new();
        let mut buffer = [0; 31];
        let mut total = 0;
        while let Some(n) = recv.read(&mut buffer).await? {
            total += n;
            ensure!(total <= MAX_RECEIVED, "live receive bound");
            objects.extend(reader.push(&buffer[..n])?);
        }
        reader.finish()?;
        let header = reader.header().context("missing live header")?;
        ensure!(
            header.track_alias == alias
                && header.group_id == 7
                && header.subgroup_id == wire::SubgroupIdMode::Explicit(5),
            "live alias/group/subgroup metadata mismatch"
        );
        Ok::<_, anyhow::Error>(objects)
    })
    .await
    .context("live object deadline")?
}

async fn receive_fetch(session: &Session, id: u64) -> Result<Vec<wire::FetchRecord>> {
    timeout(DEADLINE, async {
        let mut recv = session.connection.accept_uni().await?;
        let mut reader =
            wire::FetchReader::new(wire::GroupOrder::Ascending, wire::Limits::default());
        let mut records = Vec::new();
        let mut buffer = [0; 29];
        let mut total = 0;
        while let Some(n) = recv.read(&mut buffer).await? {
            total += n;
            ensure!(total <= MAX_RECEIVED, "FETCH receive bound");
            records.extend(reader.push(&buffer[..n])?);
        }
        reader.finish()?;
        ensure!(reader.request_id() == Some(id), "FETCH request ID mismatch");
        Ok::<_, anyhow::Error>(records)
    })
    .await
    .context("FETCH object deadline")?
}

async fn fetch(
    session: &Session,
    value: &p::Fetch,
    expected: &[wire::Object],
    props: &[wire::Property],
) -> Result<()> {
    let mut req = request(session, &p::encode_fetch(value)?).await?;
    let ok = p::decode_fetch_ok(&read_control(req.recv()?).await?)?;
    ensure!(
        ok.track_properties == props,
        "FETCH REQUEST_OK properties mismatch"
    );
    let records = receive_fetch(session, value.request_id()).await?;
    let mut want = Vec::new();
    let mut next = value
        .parameters
        .iter()
        .find_map(|p| match &p.value {
            p::ParameterValue::LocationFilter(f) if p.kind == wire::parameter::LOCATION_FILTER => {
                f.resolve(None, true).ok().map(|(s, _)| s.object_id)
            }
            _ => None,
        })
        .unwrap_or(0);
    let end_location = expected.last().context("empty fixture")?.location();
    let mut group = expected.first().context("empty fixture")?.group_id;
    for object in expected {
        if object.group_id != group {
            group = object.group_id;
            next = 0;
        }
        if object.object_id > next {
            want.push(wire::FetchRecord::EndOfRange {
                kind: wire::RangeKind::Unknown,
                location: wire::Location {
                    group_id: group,
                    object_id: object.object_id - 1,
                },
            });
        }
        if object.status == wire::ObjectStatus::Normal {
            want.push(wire::FetchRecord::Object(object.clone()));
        } else {
            let end = if object.group_id == end_location.group_id {
                end_location.object_id
            } else {
                u64::MAX
            };
            if matches!(want.last(), Some(wire::FetchRecord::Object(last)) if last.group_id == object.group_id && last.object_id.checked_add(1) == Some(object.object_id))
            {
                want.push(if object.status == wire::ObjectStatus::EndOfTrack {
                    wire::FetchRecord::EndOfTrack
                } else {
                    wire::FetchRecord::EndOfGroup
                });
            } else {
                want.push(wire::FetchRecord::EndOfRange {
                    kind: wire::RangeKind::NonExistent,
                    location: wire::Location {
                        group_id: object.group_id,
                        object_id: end,
                    },
                });
            }
        }
        next = object.object_id + 1;
    }
    ensure!(records == want, "FETCH opaque bytes/properties/status/location/priority/unknown-gap mismatch: received {records:?}; expected {want:?}");
    // FETCH response must terminate; leaving request send open is intentional.
    let mut byte = [0];
    ensure!(
        timeout(DEADLINE, req.recv()?.read(&mut byte))
            .await??
            .is_none(),
        "FETCH response did not FIN"
    );
    Ok(())
}

async fn rejected(session: &Session, bytes: &[u8], code: u64) -> Result<()> {
    let mut req = request(session, bytes).await?;
    ensure!(
        p::decode_request_error(&read_control(req.recv()?).await?)?.code == code,
        "unexpected REQUEST_ERROR code"
    );
    Ok(())
}

async fn suite(args: &Args, summary: &mut Summary) -> Result<()> {
    // Validate before creating even an endpoint.
    local_url(args, false)?;
    let publisher = connect(args, false).await?;
    let subscriber = connect(args, true).await?;
    summary.pass("CONNECT_protocol_offer_and_standard_SETUP");
    native_client_roundtrip(args, summary).await?;
    let ep = endpoint(args)?;
    let url = local_url(args, true)?;
    for (offer, label) in [
        (Some("\"moqt-18\""), "draft18_offer_rejected"),
        (
            Some("\"moqt-999\""),
            "unsupported_offer_rejected_without_legacy_downgrade",
        ),
        (
            Some("moqt-23"),
            "malformed_offer_rejected_without_legacy_downgrade",
        ),
        (None, "missing_offer_rejected"),
    ] {
        let mut options = wtransport::endpoint::ConnectOptions::builder(url.as_str());
        if let Some(offer) = offer {
            options = options.add_header("wt-available-protocols", offer);
        }
        match timeout(DEADLINE, ep.connect(options.build())).await? {
            Err(wtransport::error::ConnectingError::SessionRejected) => {}
            Ok(c) => {
                c.close(
                    VarInt::from_u32(wire::session_error::NO_ERROR),
                    b"unexpected selection",
                );
                anyhow::bail!("{label}: offer was accepted");
            }
            Err(_) => anyhow::bail!("{label}: failed without explicit CONNECT rejection"),
        }
        summary.pass(label);
    }
    let mut track = vec![0, 255, b'/', 128, 1];
    // A fresh opaque name avoids conflating an earlier run's retained cache
    // with this publication's immutable object IDs.
    track.extend_from_slice(uuid::Uuid::new_v4().as_bytes());
    let props = properties();
    let mut desc = descriptor(args, 0, &track, Some(19));
    desc.track_properties = props.clone();
    let mut publication = request(&publisher, &p::encode_publish(&desc)?).await?;
    p::decode_request_ok(&read_control(publication.recv()?).await?)?;
    let mut live_desc = descriptor(args, 0, &track, None);
    live_desc.parameters.push(p::Parameter {
        kind: wire::parameter::LOCATION_FILTER,
        value: p::ParameterValue::LocationFilter(p::LocationFilter::AbsoluteStart(
            wire::Location {
                group_id: 7,
                object_id: 2,
            },
        )),
    });
    let mut subscription = request(&subscriber, &p::encode_subscribe(&live_desc)?).await?;
    let (alias, _, received_props) =
        p::decode_subscribe_ok(&read_control(subscription.recv()?).await?)?;
    ensure!(received_props == props, "opaque track properties mismatch");
    let objects = fixtures();
    publish_objects(&publisher, &objects).await?;
    ensure!(
        receive_live(&subscriber, alias).await? == objects,
        "live opaque bytes/properties/status/location/priority mismatch"
    );
    summary.pass("opaque_non_UTF8_track_multiobject_subgroup_properties_empty_payload_status");
    let datagram = wire::Datagram {
        track_alias: 19,
        object: wire::Object {
            group_id: 8,
            object_id: 0,
            subgroup_id: None,
            priority: 61,
            status: wire::ObjectStatus::Normal,
            properties: properties(),
            payload: vec![255, 0, 128, 254].into(),
        },
        priority: Some(61),
        zero_object_id: true,
        end_of_group: false,
        status_present: false,
    };
    publisher
        .connection
        .send_datagram(datagram.encode(wire::Limits::default())?)?;
    let received = timeout(DEADLINE, subscriber.connection.receive_datagram()).await??;
    let mut expected = datagram.clone();
    expected.track_alias = alias;
    ensure!(
        wire::Datagram::decode(received.as_ref(), wire::Limits::default())? == expected,
        "opaque datagram bytes/metadata mismatch"
    );
    summary.pass("opaque_datagram_bytes_properties_priority_alias");
    let standalone = |id| p::Fetch {
        request_id: id,
        namespace: p::business_namespace(&namespace(args)),
        track: track.to_vec(),
        parameters: vec![p::Parameter {
            kind: wire::parameter::LOCATION_FILTER,
            value: p::ParameterValue::LocationFilter(p::LocationFilter::AbsoluteRange {
                start: wire::Location {
                    group_id: 7,
                    object_id: 2,
                },
                end_group_delta: 0,
                end_object: 10,
            }),
        }],
    };
    fetch(&subscriber, &standalone(2), &objects, &props).await?;
    summary.pass("FETCH_inclusive_range_exact_bytes_metadata_and_FIN");
    let fill_subscriber = connect(args, true).await?;
    let mut fill_desc = descriptor(args, 4, &track, None);
    fill_desc.parameters = vec![
        p::Parameter {
            kind: wire::parameter::LOCATION_FILTER,
            value: p::ParameterValue::LocationFilter(p::LocationFilter::NextObject),
        },
        p::Parameter {
            kind: wire::parameter::FILL_PARAMETERS,
            value: p::ParameterValue::Parameters(standalone(0).parameters),
        },
    ];
    let mut filled_subscription =
        request(&fill_subscriber, &p::encode_subscribe(&fill_desc)?).await?;
    let (_, _, fill_props) =
        p::decode_subscribe_ok(&read_control(filled_subscription.recv()?).await?)?;
    ensure!(fill_props == props, "fill track properties mismatch");
    let fill_records = receive_fetch(&fill_subscriber, 4).await?;
    let fill_objects = fill_records
        .into_iter()
        .filter_map(|record| match record {
            wire::FetchRecord::Object(o) => Some(o),
            _ => None,
        })
        .collect::<Vec<_>>();
    ensure!(
        fill_objects
            == objects
                .iter()
                .filter(|o| o.status == wire::ObjectStatus::Normal)
                .cloned()
                .collect::<Vec<_>>(),
        "initial fill bytes/metadata mismatch"
    );
    filled_subscription.cancel();
    summary.pass("SUBSCRIBE_fill_uses_subscription_request_id_and_preserves_bytes");
    let mut unauthorized = descriptor(args, 12, &track, None);
    unauthorized.namespace.push(b"outside-grant".to_vec());
    rejected(&subscriber, &p::encode_subscribe(&unauthorized)?, 1).await?;
    rejected(
        &subscriber,
        &p::encode_publish(&descriptor(args, 14, b"forbidden-publish", Some(40)))?,
        1,
    )
    .await?;
    let mut cancel_fetch = request(&subscriber, &p::encode_fetch(&standalone(36))?).await?;
    p::decode_fetch_ok(&read_control(cancel_fetch.recv()?).await?)?;
    cancel_fetch.cancel();
    let recv = timeout(DEADLINE, subscriber.connection.accept_uni()).await??;
    recv.stop(VarInt::from_u32(wire::stream_error::CANCELLED));
    fetch(&subscriber, &standalone(38), &objects, &props).await?;
    summary.pass("subscription_and_FETCH_cancellation_session_remains_usable");
    // Request concurrency admission is 128, independent of codec limits. Hold
    // rendezvous requests pending so the 129th must be reset, then cancel all.
    let bounded = connect(args, true).await?;
    let mut pending = Vec::new();
    for id in 0..129 {
        let mut desc = descriptor(args, id * 2, b"absent-rendezvous-track", None);
        desc.parameters.push(p::Parameter {
            kind: wire::parameter::RENDEZVOUS_TIMEOUT,
            value: p::ParameterValue::VarInt(15000),
        });
        pending.push(request(&bounded, &p::encode_subscribe(&desc)?).await?);
    }
    let last = pending.last_mut().context("missing 129th request")?;
    let mut byte = [0];
    ensure!(
        matches!(timeout(DEADLINE, last.recv()?.read(&mut byte)).await?, Err(wtransport::error::StreamReadError::Reset(code)) if code.into_inner() == 9),
        "129th concurrent request was not reset with bounded-admission code"
    );
    for req in &mut pending {
        req.cancel();
    }
    summary.pass("actual_relay_128_concurrent_request_admission_bound");
    // Parser's allocation guard is also exercised explicitly (not claimed as a relay memory measurement).
    let limits = wire::Limits {
        max_payload: 2,
        ..wire::Limits::default()
    };
    ensure!(
        datagram.encode(limits).is_err(),
        "datagram payload limit missing"
    );
    let limits = wire::Limits {
        max_buffer: 2,
        ..wire::Limits::default()
    };
    ensure!(
        wire::SubgroupReader::new(limits).push(&[0; 3]).is_err(),
        "incremental buffer limit missing"
    );
    summary.pass("local_codec_payload_and_incremental_buffer_bounds");
    for (label, first_id, second_id) in [
        ("odd_request_ID_closes_session", 1, None),
        ("duplicate_request_ID_closes_session", 0, Some(0)),
    ] {
        let invalid = connect(args, true).await?;
        let mut req = request(
            &invalid,
            &p::encode_subscribe(&descriptor(args, first_id, b"missing", None))?,
        )
        .await?;
        let _duplicate = if let Some(id) = second_id {
            p::decode_request_error(&read_control(req.recv()?).await?)?;
            Some(
                request(
                    &invalid,
                    &p::encode_subscribe(&descriptor(args, id, b"missing", None))?,
                )
                .await?,
            )
        } else {
            None
        };
        let reason = timeout(DEADLINE, invalid.connection.closed()).await?;
        ensure!(
            matches!(reason, wtransport::error::ConnectionError::ApplicationClosed(close) if close.code().into_inner() == 4),
            "invalid request ID did not close with application code 4"
        );
        summary.pass(label);
    }
    subscription.cancel();
    publication.cancel();
    Ok(())
}

fn main() -> Result<std::process::ExitCode> {
    let runtime = tokio::runtime::Runtime::new().context("failed to initialize Tokio runtime")?;
    Ok(runtime.block_on(run()))
}

async fn run() -> std::process::ExitCode {
    let args = Args::parse();
    let mut summary = Summary {
        suite: "moqcast-local-moqt-draft-23",
        independent_interoperability: false,
        external_end_to_end: "deferred_not_executed",
        passed: Vec::new(),
        failed: None,
    };
    match timeout(Duration::from_secs(90), suite(&args, &mut summary)).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => summary.failed = Some(format!("{error:#}")),
        Err(_) => summary.failed = Some("overall probe deadline exceeded".into()),
    }
    match serde_json::to_string(&summary) {
        Ok(json) => println!("{json}"),
        Err(err) => {
            eprintln!("failed to serialize probe summary: {err}");
            return std::process::ExitCode::FAILURE;
        }
    }
    if summary.failed.is_some() {
        std::process::ExitCode::FAILURE
    } else {
        std::process::ExitCode::SUCCESS
    }
}
