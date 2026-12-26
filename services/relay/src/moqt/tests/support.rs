use crate::moqt::{
    control::read_control,
    handle_moqt_connection,
    storage::{Key, Stored},
    MoqtRelayState, Session,
};
use moqcast_core::{Namespace, SessionRole};
use moqcast_transport::moqt::{
    self as wire, protocol as p, Object, ObjectStatus, Property, PropertyValue,
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use wtransport::{
    stream::{RecvStream, SendStream},
    Connection,
};

pub(in crate::moqt) fn namespace() -> Namespace {
    Namespace {
        tenant_id: "tenant".into(),
        room_id: moqcast_core::RoomId("room".into()),
        publisher_id: moqcast_core::UserId("publisher".into()),
    }
}

pub(in crate::moqt) fn key() -> Key {
    Key {
        namespace: p::business_namespace(&namespace()),
        track: vec![0xff, 0, 0x80],
    }
}

pub(in crate::moqt) fn object(group: u64, id: u64) -> Object {
    Object {
        group_id: group,
        object_id: id,
        subgroup_id: Some(7),
        priority: 37,
        status: ObjectStatus::Normal,
        properties: vec![Property {
            kind: 0x39,
            value: PropertyValue::Bytes(vec![0xff, 0, 0x80]),
        }],
        payload: vec![0xde, 0xad, 0, 0xff, id as u8].into(),
    }
}

pub(in crate::moqt) fn stored(group: u64, id: u64) -> Arc<Stored> {
    Arc::new(Stored {
        object: object(group, id)
            .map_payload(|payload| wire::StreamPayload::copy_from_slice(&payload)),
        header: Some(wire::SubgroupHeader {
            track_alias: 2,
            group_id: group,
            subgroup_id: wire::SubgroupIdMode::Explicit(7),
            priority: Some(37),
            properties: true,
            end_of_group: false,
            first_object: true,
        }),
        datagram: None,
        first: true,
        received: std::time::Instant::now(),
        expires_at: None,
    })
}

pub(in crate::moqt) type ServerEndpoint =
    wtransport::Endpoint<wtransport::endpoint::endpoint_side::Server>;
pub(in crate::moqt) type ClientEndpoint =
    wtransport::Endpoint<wtransport::endpoint::endpoint_side::Client>;

pub(in crate::moqt) fn loopback_endpoints() -> (ServerEndpoint, wtransport::ClientConfig) {
    let identity = wtransport::Identity::self_signed(["127.0.0.1"]).unwrap();
    let digest = identity.certificate_chain().as_slice()[0].hash();
    let server = wtransport::Endpoint::server(
        wtransport::ServerConfig::builder()
            .with_bind_address("127.0.0.1:0".parse().unwrap())
            .with_identity(identity)
            .build(),
    )
    .unwrap();
    let client = wtransport::ClientConfig::builder()
        .with_bind_address("127.0.0.1:0".parse().unwrap())
        .with_server_certificate_hashes([digest])
        .build();
    (server, client)
}

pub(in crate::moqt) async fn connect_loopback(
    server: &ServerEndpoint,
    client: &ClientEndpoint,
) -> (Connection, Connection) {
    // Match the IPv4 listener without depending on localhost DNS ordering.
    let url = format!("https://{}/moq", server.local_addr().unwrap());
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(
            async { server.accept().await.await.unwrap().accept().await.unwrap() },
            async { client.connect(url).await.unwrap() },
        )
    })
    .await
    .expect("loopback connection did not complete within 5s")
}

pub(in crate::moqt) async fn loopback() -> (Connection, Connection, ServerEndpoint, ClientEndpoint)
{
    let (server, config) = loopback_endpoints();
    let client = wtransport::Endpoint::client(config).unwrap();
    let (server_conn, client_conn) = connect_loopback(&server, &client).await;
    (server_conn, client_conn, server, client)
}

pub(super) fn start_relay(
    connection: Connection,
    role: SessionRole,
) -> (
    Arc<MoqtRelayState>,
    tokio::task::JoinHandle<anyhow::Result<()>>,
) {
    let state = Arc::new(MoqtRelayState::default());
    let handler = tokio::spawn(handle_moqt_connection(
        connection,
        state.clone(),
        namespace(),
        role,
    ));
    (state, handler)
}

pub(super) async fn setup(client: &Connection) -> (SendStream, RecvStream) {
    let mut send = client.open_uni().await.unwrap().await.unwrap();
    send.write_all(&p::encode_setup("opaque-test").unwrap())
        .await
        .unwrap();
    let mut receive = client.accept_uni().await.unwrap();
    p::decode_setup(&read_control(&mut receive).await.unwrap()).unwrap();
    (send, receive)
}

pub(in crate::moqt) fn test_session(
    connection: Connection,
    state: Arc<MoqtRelayState>,
) -> Arc<Session> {
    Arc::new(Session::new(
        connection,
        state,
        &namespace(),
        SessionRole::Publisher,
    ))
}

pub(in crate::moqt) fn poison<T>(mutex: &Mutex<T>) {
    let result = std::panic::catch_unwind(|| {
        let _guard = mutex.lock().unwrap();
        panic!("inject poisoned relay lock");
    });
    assert!(result.is_err());
    assert!(mutex.is_poisoned());
}
