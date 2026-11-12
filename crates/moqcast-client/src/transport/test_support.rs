//! Shared loopback endpoints and MOQT setup for native transport tests.
use super::*;
use moqcast_core::{MediaCongestionPolicy, Namespace, RoomId, SelectedCapabilities, UserId};
use wtransport::{endpoint::endpoint_side::Server, Identity, ServerConfig};

pub(super) fn namespace() -> Namespace {
    Namespace {
        tenant_id: "test".into(),
        room_id: RoomId("opaque".into()),
        publisher_id: UserId("publisher".into()),
    }
}

pub(super) fn server() -> Result<Endpoint<Server>> {
    Ok(Endpoint::server(
        ServerConfig::builder()
            .with_bind_address("127.0.0.1:0".parse()?)
            .with_identity(Identity::self_signed(["localhost", "127.0.0.1"])?)
            .build(),
    )?)
}

pub(super) fn session(endpoint: String) -> CreateSessionResponse {
    CreateSessionResponse {
        schema_version: moqcast_core::PROTOCOL_SCHEMA_VERSION,
        session_id: "00000000-0000-0000-0000-000000000000".parse().unwrap(),
        endpoint,
        namespace: namespace(),
        token: "test-token".into(),
        signaling_ticket: "ticket".into(),
        media_certificate_hash: None,
        congestion_policy: MediaCongestionPolicy::default(),
        selected: SelectedCapabilities {
            transport: "webtransport".into(),
            moq_draft: "draft-18".into(),
            object_format: "opaque-test".into(),
            media_protocol: moqcast_core::MediaProtocolVersion::Moqt,
            video_codec: None,
            audio_codec: None,
            allowed_video_profiles: Vec::new(),
        },
    }
}

// Retain the server endpoint and control streams for the connection's lifetime.
pub(super) struct Peer {
    pub(super) connection: Connection,
    pub(super) control: MoqtControlStreams,
    _endpoint: Endpoint<Server>,
}

pub(super) async fn connected_pair() -> Result<(NativeConnection, Peer)> {
    let endpoint = server()?;
    let session = session(format!("https://{}/moq", endpoint.local_addr()?));
    let (client, (connection, control)) =
        tokio::try_join!(NativeConnection::connect(&session, false, true), async {
            let request = endpoint.accept().await.await?;
            let connection = request
                .accept_with_headers([("wt-protocol", "\"moqt-18\"")])
                .await?;
            let control = establish_moqt_session(&connection).await?;
            Ok::<_, anyhow::Error>((connection, control))
        },)?;
    Ok((
        client,
        Peer {
            connection,
            control,
            _endpoint: endpoint,
        },
    ))
}
