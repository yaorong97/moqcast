use crate::{
    catalog::room_registry::RoomKey,
    session::session_cleanup::cleanup_socket_session,
    signaling::event_dispatch::handle_client_event,
    signaling::ws_protocol::{
        parse_client_event, server_event_json, AuthenticatedConnection, RoomSnapshot,
        ServerSignalingEvent, WsQuery,
    },
    state::AppState,
};
use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        Query, State,
    },
    http::StatusCode,
    response::IntoResponse,
};
use moqcast_core::SessionRole;
use std::{sync::Arc, time::Duration};
use tokio::sync::broadcast;
use tracing::{debug, info, warn};
use uuid::Uuid;

pub(crate) async fn ws_handler(
    State(state): State<AppState>,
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
        .lock()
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
    Ok(ws.on_upgrade(|socket| handle_socket(socket, state, connection)))
}

async fn handle_socket(
    mut socket: WebSocket,
    state: AppState,
    connection: AuthenticatedConnection,
) {
    let events = Arc::clone(&state.events);
    let mut receiver = events.subscribe(&connection.room);
    let mut shutdown = state.shutdown.subscribe();
    if *shutdown.borrow() {
        cleanup_socket_session(&state, &connection);
        return;
    }
    let mut ownership_check = tokio::time::interval(Duration::from_secs(5));
    let snapshot = room_snapshot_for(&state, &connection.room);
    if socket
        .send(Message::Text(snapshot.to_string()))
        .await
        .is_err()
    {
        drop(receiver);
        events.remove_if_idle(&connection.room);
        cleanup_socket_session(&state, &connection);
        return;
    }

    loop {
        tokio::select! {
            result = shutdown.changed() => {
                if result.is_err() || *shutdown.borrow() {
                    let _ = socket.send(Message::Close(None)).await;
                    break;
                }
            }
            _ = ownership_check.tick() => {
                if !connection_is_current(&state, &connection) {
                    break;
                }
            }
            message = socket.recv() => {
                if !connection_is_current(&state, &connection) {
                    break;
                }
                match message {
                    Some(Ok(Message::Text(text))) => {
                        debug!(bytes = text.len(), "received signaling event");
                        let Some(event) = parse_client_event(&text) else {
                            continue;
                        };
                        handle_client_event(&state, &connection, &event);
                    }
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Ok(Message::Ping(payload))) => {
                        if socket.send(Message::Pong(payload)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(_)) => {}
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
                        if !event.is_visible_to(&connection) {
                            continue;
                        }
                        if socket.send(Message::Text(event.text)).await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(skipped)) => {
                        warn!(skipped, "signaling websocket receiver lagged");
                        let snapshot = room_snapshot_for(&state, &connection.room);
                        if socket.send(Message::Text(snapshot)).await.is_err() {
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
    cleanup_socket_session(&state, &connection);
}

fn room_snapshot_for(state: &AppState, room: &RoomKey) -> String {
    let (revision, tracks) = state
        .catalog
        .snapshot_with_revision(room)
        .unwrap_or_default();
    server_event_json(ServerSignalingEvent::RoomSnapshot(RoomSnapshot {
        revision,
        tracks,
    }))
}

fn connection_is_current(state: &AppState, connection: &AuthenticatedConnection) -> bool {
    state
        .sessions
        .lock()
        .ok()
        .and_then(|sessions| sessions.get(&connection.session_id))
        .is_some_and(|record| record.active_connection_id == Some(connection.connection_id))
}
