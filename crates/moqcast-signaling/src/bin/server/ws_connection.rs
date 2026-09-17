use super::{
    auth::authorized_session,
    event_dispatch::{
        adaptation_json, adaptation_request_for, observe_room_event, publisher_telemetry_for_event,
        server_event_json, subscriber_qoe_for_event, target_publisher_for_event,
    },
    lifecycle::finalize_socket,
    room_registry::{persist_room_registry, RoomKey, RoomRegistry},
    state::AppState,
    telemetry::{log_publisher_telemetry, log_subscriber_qoe},
    ws_events::{ConnectionInfo, RoomSnapshot, ServerSignalingEvent, SignalingEnvelope, WsQuery},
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
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::broadcast;
use tracing::{info, warn};
use uuid::Uuid;

pub(super) async fn ws_handler(
    State(state): State<AppState>,
    Query(query): Query<WsQuery>,
    ws: WebSocketUpgrade,
) -> Result<impl IntoResponse, StatusCode> {
    let session_id = query
        .session_id
        .as_deref()
        .and_then(|session_id| Uuid::parse_str(session_id).ok())
        .ok_or(StatusCode::UNAUTHORIZED)?;
    let token = query.token.as_deref().ok_or(StatusCode::UNAUTHORIZED)?;
    let authorized_record =
        authorized_session(&state, session_id, token).ok_or(StatusCode::UNAUTHORIZED)?;
    let connection_id = Uuid::new_v4();
    let session_record = state
        .sessions
        .lock()
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
        .claim_connection(&authorized_record.session_id, connection_id)
        .ok_or(StatusCode::UNAUTHORIZED)?;
    let connection = ConnectionInfo {
        connection_id: Some(connection_id),
        room: session_record.room.clone(),
        role: Some(role_name(session_record.role).to_string()),
        publisher_id: Some(session_record.publisher_id.clone()),
        session_id: Some(session_record.session_id.to_string()),
    };
    info!(
        tenant_id = %connection.room.tenant_id,
        room_id = %connection.room.room_id,
        role = connection.role.as_deref().unwrap_or("unknown"),
        publisher_id = connection.publisher_id.as_deref().unwrap_or("unknown"),
        session_id = connection.session_id.as_deref().unwrap_or("unknown"),
        "signaling websocket upgrade"
    );
    Ok(ws.on_upgrade(|socket| handle_socket(socket, state, connection)))
}

async fn handle_socket(mut socket: WebSocket, state: AppState, connection: ConnectionInfo) {
    let events = Arc::clone(&state.events);
    let mut receiver = events.subscribe(&connection.room);
    let mut ownership_check = tokio::time::interval(Duration::from_secs(5));
    let snapshot = room_snapshot_for(&state.rooms, &connection.room);
    if socket
        .send(Message::Text(snapshot.to_string()))
        .await
        .is_err()
    {
        drop(receiver);
        events.remove_if_idle(&connection.room);
        finalize_socket(&state, &connection);
        return;
    }

    loop {
        tokio::select! {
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
                        info!(%text, "received signaling ws message");
                        let adaptation = adaptation_request_for(
                            &text,
                            &connection,
                            &state.rooms,
                            &state.qoe_controller,
                        );
                        if let Some(report) =
                            subscriber_qoe_for_event(&text, &connection, &state.rooms)
                        {
                            log_subscriber_qoe(&report);
                        }
                        if let Some(telemetry) =
                            publisher_telemetry_for_event(&text, &connection, &state.rooms)
                        {
                            log_publisher_telemetry(&telemetry);
                        }
                        if observe_room_event(&text, &connection, &state.rooms) {
                            persist_room_registry(&state);
                            let _ = events.send(SignalingEnvelope {
                                room: connection.room.clone(),
                                target_publisher_id: None,
                                text,
                            });
                        } else if let Some(target_publisher_id) =
                            target_publisher_for_event(&text, &connection, &state.rooms)
                        {
                            let _ = events.send(SignalingEnvelope {
                                room: connection.room.clone(),
                                target_publisher_id: Some(target_publisher_id),
                                text,
                            });
                        }
                        if let Some(adaptation) = adaptation {
                            let _ = events.send(SignalingEnvelope {
                                room: connection.room.clone(),
                                target_publisher_id: Some(adaptation.publisher_id.clone()),
                                text: adaptation_json(adaptation),
                            });
                        }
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
                        let snapshot = room_snapshot_for(&state.rooms, &connection.room);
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
    finalize_socket(&state, &connection);
}

fn role_name(role: SessionRole) -> &'static str {
    match role {
        SessionRole::Publisher => "publisher",
        SessionRole::Subscriber => "subscriber",
    }
}

fn room_snapshot_for(rooms: &Mutex<RoomRegistry>, room: &RoomKey) -> String {
    let tracks = rooms
        .lock()
        .ok()
        .and_then(|registry| registry.snapshot(room))
        .unwrap_or_default();
    server_event_json(ServerSignalingEvent::RoomSnapshot(RoomSnapshot { tracks }))
}

fn connection_is_current(state: &AppState, connection: &ConnectionInfo) -> bool {
    let Some(session_id) = connection
        .session_id
        .as_deref()
        .and_then(|session_id| Uuid::parse_str(session_id).ok())
    else {
        return false;
    };
    let Some(connection_id) = connection.connection_id else {
        return false;
    };
    state
        .sessions
        .lock()
        .ok()
        .and_then(|sessions| sessions.get(&session_id))
        .is_some_and(|record| record.active_connection_id == Some(connection_id))
}
