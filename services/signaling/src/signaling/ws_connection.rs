use super::{
    event_dispatch::handle_client_event,
    ws_protocol::{parse_client_event, server_event_json},
};
use crate::{
    adaptation::AdaptationService,
    catalog::CatalogService,
    events::RoomEventHub,
    room::RoomKey,
    session::{AuthenticatedConnection, SessionManager},
};
use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        Query, State,
    },
    http::StatusCode,
    response::IntoResponse,
};
use moqcast_base::rate_limit::TokenBucket;
use moqcast_core::{
    protocol::{RoomSnapshot, ServerSignalingEvent},
    SessionRole,
};
use serde::Deserialize;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::{broadcast, watch};
use tracing::{debug, info, warn};
use uuid::Uuid;

const MAX_MESSAGE_BYTES: usize = 64 * 1024;
const SEND_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) struct WsState {
    pub(crate) sessions: Arc<SessionManager>,
    pub(crate) catalog: Arc<CatalogService>,
    pub(crate) adaptation: Arc<AdaptationService>,
    pub(crate) events: Arc<RoomEventHub>,
    pub(crate) shutdown: watch::Sender<bool>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct WsQuery {
    session_id: Option<String>,
    ticket: Option<String>,
}

pub(crate) async fn ws_handler(
    State(state): State<Arc<WsState>>,
    Query(query): Query<WsQuery>,
    ws: WebSocketUpgrade,
) -> Result<impl IntoResponse, StatusCode> {
    // Subscribe before claiming the session. Axum runs the upgrade in a
    // separate task, which may start after the HTTP server has stopped.
    let shutdown = state.shutdown.subscribe();
    if *shutdown.borrow() {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    let session_id = query
        .session_id
        .as_deref()
        .and_then(|session_id| Uuid::parse_str(session_id).ok())
        .ok_or(StatusCode::UNAUTHORIZED)?;
    let ticket = query.ticket.as_deref().ok_or(StatusCode::UNAUTHORIZED)?;
    let connection = state.sessions.claim_connection(session_id, ticket)?;
    info!(
        tenant_id = %connection.room.tenant_id,
        room_id = %connection.room.room_id,
        role = match connection.role {
            SessionRole::Publisher => "publisher",
            SessionRole::Subscriber => "subscriber",
        },
        publisher_id = %connection.publisher_id,
        session_id = %connection.session_id,
        "signaling websocket upgrade"
    );
    // A failed upgrade never enters handle_socket, so release its claim here.
    let sessions = Arc::clone(&state.sessions);
    let connection_id = connection.connection_id;
    Ok(ws
        .max_message_size(MAX_MESSAGE_BYTES)
        .max_frame_size(MAX_MESSAGE_BYTES)
        .max_write_buffer_size(1024 * 1024)
        .on_failed_upgrade(move |error| {
            warn!(%error, "signaling websocket upgrade failed");
            sessions.close_connection(session_id, connection_id);
        })
        .on_upgrade(move |socket| handle_socket(socket, state, connection, shutdown)))
}

async fn handle_socket(
    mut socket: WebSocket,
    state: Arc<WsState>,
    connection: AuthenticatedConnection,
    mut shutdown: watch::Receiver<bool>,
) {
    if *shutdown.borrow() {
        state
            .sessions
            .close_connection(connection.session_id, connection.connection_id);
        return;
    }
    // Includes malformed text, binary and control messages, before JSON parsing.
    let mut messages = TokenBucket::new(64, 32);
    let mut bytes = TokenBucket::new(256 * 1024, 128 * 1024);
    let events = Arc::clone(&state.events);
    let mut receiver = events.subscribe(&connection.room);
    let mut ownership_check = tokio::time::interval(Duration::from_secs(5));
    // Application-level heartbeat. The WS protocol already has
    // Ping/Pong (RFC 6455), but the half-open-connection case
    // (network drop without FIN/RST) is not caught by the
    // transport — the socket.recv() future never returns. The
    // janitor's `drain_idle` reaps records whose `last_seen_at`
    // is older than the idle threshold; the heartbeat keeps
    // `last_seen_at` fresh on a working connection.
    let mut heartbeat = tokio::time::interval(Duration::from_secs(15));
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    if !send_room_snapshot(&mut socket, &state.catalog, &connection.room).await {
        drop(receiver);
        events.remove_if_idle(&connection.room);
        state
            .sessions
            .close_connection(connection.session_id, connection.connection_id);
        return;
    }

    loop {
        tokio::select! {
            result = shutdown.changed() => {
                if result.is_err() || *shutdown.borrow() {
                    let _ = send_message(&mut socket, Message::Close(None)).await;
                    break;
                }
            }
            _ = ownership_check.tick() => {
                if !state.sessions.is_current(&connection) {
                    break;
                }
            }
            _ = heartbeat.tick() => {
                if !send_message(&mut socket, Message::Ping(Vec::new())).await {
                    break;
                }
            }
            message = socket.recv() => {
                if !state.sessions.is_current(&connection) {
                    break;
                }
                if let Some(Ok(message)) = &message {
                    let size = match message {
                        Message::Text(text) => text.len(),
                        Message::Binary(data) | Message::Ping(data) | Message::Pong(data) => data.len(),
                        Message::Close(_) => 0,
                    };
                    let now = Instant::now();
                    if !messages.take(1, now) || !bytes.take(size, now) {
                        close_rate_limited(&mut socket).await;
                        break;
                    }
                }
                match message {
                    Some(Ok(Message::Text(text))) => {
                        state.sessions.touch(&connection.session_id);
                        debug!(bytes = text.len(), "received signaling event");
                        let Some(event) = parse_client_event(&text) else {
                            continue;
                        };
                        handle_client_event(
                            &state.sessions, &state.catalog, &state.adaptation, &events,
                            &connection, &event,
                        );
                    }
                    Some(Ok(Message::Binary(_))) => {
                        state.sessions.touch(&connection.session_id);
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        state.sessions.touch(&connection.session_id);
                        if !send_message(&mut socket, Message::Pong(payload)).await {
                            break;
                        }
                    }
                    Some(Ok(Message::Pong(_))) => {
                        state.sessions.touch(&connection.session_id);
                    }
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Err(error)) => {
                        warn!(%error, "websocket error");
                        break;
                    }
                }
            }
            event = receiver.recv() => {
                if !state.sessions.is_current(&connection) {
                    break;
                }
                match event {
                    Ok(event) => {
                        if event.room != connection.room {
                            continue;
                        }
                        if !event.is_visible_to(connection.role, &connection.publisher_id) {
                            continue;
                        }
                        let Some(text) = server_event_json(event.event) else {
                            continue;
                        };
                        if !send_message(&mut socket, Message::Text(text)).await {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(skipped)) => {
                        warn!(skipped, "signaling websocket receiver lagged");
                        if !send_room_snapshot(&mut socket, &state.catalog, &connection.room).await {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    }

    drop(receiver);
    events.remove_if_idle(&connection.room);
    state
        .sessions
        .close_connection(connection.session_id, connection.connection_id);
}

async fn close_rate_limited(socket: &mut WebSocket) {
    let _ = send_message(
        socket,
        Message::Close(Some(axum::extract::ws::CloseFrame {
            code: axum::extract::ws::close_code::POLICY,
            reason: "signaling rate exceeded".into(),
        })),
    )
    .await;
    // A bounded close handshake lets the policy frame reach the peer even when
    // unread flood data remains in the TCP receive buffer. Never parse it.
    let _ = tokio::time::timeout(Duration::from_secs(1), async {
        while let Some(Ok(message)) = socket.recv().await {
            if matches!(message, Message::Close(_)) {
                break;
            }
        }
    })
    .await;
}

async fn send_message(socket: &mut WebSocket, message: Message) -> bool {
    matches!(
        tokio::time::timeout(SEND_TIMEOUT, socket.send(message)).await,
        Ok(Ok(()))
    )
}

async fn send_room_snapshot(
    socket: &mut WebSocket,
    catalog: &CatalogService,
    room: &RoomKey,
) -> bool {
    let (revision, tracks) = catalog.snapshot_with_revision(room).unwrap_or_default();
    let Some(text) = server_event_json(ServerSignalingEvent::RoomSnapshot(RoomSnapshot {
        revision,
        tracks,
    })) else {
        return false;
    };
    send_message(socket, Message::Text(text)).await
}
