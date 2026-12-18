use crate::{
    room::RoomKey,
    session::session_cleanup::SessionCleanup,
    signaling::event_dispatch::handle_client_event,
    signaling::ws_protocol::{parse_client_event, server_event_json},
    state::AppState,
};
use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        Extension, Query, State,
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
use tokio::sync::broadcast;
use tracing::{debug, info, warn};
use uuid::Uuid;

const MAX_MESSAGE_BYTES: usize = 64 * 1024;
const SEND_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Deserialize)]
pub(crate) struct WsQuery {
    session_id: Option<String>,
    ticket: Option<String>,
}

#[derive(Clone, Debug)]
pub(crate) struct AuthenticatedConnection {
    pub(crate) connection_id: Uuid,
    pub(crate) room: RoomKey,
    pub(crate) role: SessionRole,
    pub(crate) publisher_id: String,
    pub(crate) session_id: Uuid,
}

pub(crate) async fn ws_handler(
    State(state): State<AppState>,
    Extension(session_cleanup): Extension<Arc<SessionCleanup>>,
    Query(query): Query<WsQuery>,
    ws: WebSocketUpgrade,
) -> Result<impl IntoResponse, StatusCode> {
    let session_id = query
        .session_id
        .as_deref()
        .and_then(|session_id| Uuid::parse_str(session_id).ok())
        .ok_or(StatusCode::UNAUTHORIZED)?;
    let ticket = query.ticket.as_deref().ok_or(StatusCode::UNAUTHORIZED)?;
    let connection_id = Uuid::new_v4();
    let session_record = state
        .sessions
        .write()
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
        .claim_connection_with_ticket(&session_id, ticket, connection_id)
        .ok_or(StatusCode::UNAUTHORIZED)?;
    let connection = AuthenticatedConnection {
        connection_id,
        room: session_record.room.clone(),
        role: session_record.role,
        publisher_id: session_record.publisher_id.clone(),
        session_id: session_record.session_id,
    };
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
    // The `on_failed_upgrade` callback fires when the WebSocket handshake
    // itself fails (client disconnects, bad headers, inner future
    // dropped). Without it, `active_connection_id` stays set in the
    // registry because `handle_socket` never runs; with the live-skip
    // in `drain_expired`, the record would never be reaped. Run the same
    // `remove_if_connection` primitive the happy-path teardown uses.
    let failed_upgrade_cleanup = Arc::clone(&session_cleanup);
    let cleanup_session_id = connection.session_id;
    let cleanup_connection_id = connection.connection_id;
    let upgrade_state = state;
    Ok(ws
        .max_message_size(MAX_MESSAGE_BYTES)
        .max_frame_size(MAX_MESSAGE_BYTES)
        .max_write_buffer_size(1024 * 1024)
        .on_failed_upgrade(move |error| {
            warn!(%error, "signaling websocket upgrade failed");
            failed_upgrade_cleanup
                .cleanup_socket_session(cleanup_session_id, cleanup_connection_id);
        })
        .on_upgrade(move |socket| {
            handle_socket(socket, upgrade_state, connection, session_cleanup)
        }))
}

async fn handle_socket(
    mut socket: WebSocket,
    state: AppState,
    connection: AuthenticatedConnection,
    session_cleanup: Arc<SessionCleanup>,
) {
    // Includes malformed text, binary and control messages, before JSON parsing.
    let mut messages = TokenBucket::new(64, 32);
    let mut bytes = TokenBucket::new(256 * 1024, 128 * 1024);
    let events = Arc::clone(&state.events);
    let mut receiver = events.subscribe(&connection.room);
    let mut shutdown = state.shutdown.subscribe();
    if *shutdown.borrow() {
        session_cleanup.cleanup_socket_session(connection.session_id, connection.connection_id);
        return;
    }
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
    if !send_room_snapshot(&mut socket, &state, &connection.room).await {
        drop(receiver);
        events.remove_if_idle(&connection.room);
        session_cleanup.cleanup_socket_session(connection.session_id, connection.connection_id);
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
                if !connection_is_current(&state, &connection) {
                    break;
                }
            }
            _ = heartbeat.tick() => {
                if !send_message(&mut socket, Message::Ping(Vec::new())).await {
                    break;
                }
            }
            message = socket.recv() => {
                if !connection_is_current(&state, &connection) {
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
                        touch_session(&state, &connection.session_id);
                        debug!(bytes = text.len(), "received signaling event");
                        let Some(event) = parse_client_event(&text) else {
                            continue;
                        };
                        handle_client_event(&state, &connection, &event);
                    }
                    Some(Ok(Message::Binary(_))) => {
                        touch_session(&state, &connection.session_id);
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        touch_session(&state, &connection.session_id);
                        if !send_message(&mut socket, Message::Pong(payload)).await {
                            break;
                        }
                    }
                    Some(Ok(Message::Pong(_))) => {
                        touch_session(&state, &connection.session_id);
                    }
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Err(error)) => {
                        warn!(%error, "websocket error");
                        break;
                    }
                }
            }
            event = receiver.recv() => {
                if !connection_is_current(&state, &connection) {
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
                        if !send_room_snapshot(&mut socket, &state, &connection.room).await {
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
    session_cleanup.cleanup_socket_session(connection.session_id, connection.connection_id);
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

async fn send_room_snapshot(socket: &mut WebSocket, state: &AppState, room: &RoomKey) -> bool {
    let (revision, tracks) = state
        .catalog
        .snapshot_with_revision(room)
        .unwrap_or_default();
    let Some(text) = server_event_json(ServerSignalingEvent::RoomSnapshot(RoomSnapshot {
        revision,
        tracks,
    })) else {
        return false;
    };
    send_message(socket, Message::Text(text)).await
}

fn connection_is_current(state: &AppState, connection: &AuthenticatedConnection) -> bool {
    state.sessions.read().ok().is_some_and(|sessions| {
        sessions.is_current_connection(&connection.session_id, connection.connection_id)
    })
}

fn touch_session(state: &AppState, session_id: &Uuid) {
    if let Ok(sessions) = state.sessions.read() {
        sessions.touch(session_id);
    }
}
