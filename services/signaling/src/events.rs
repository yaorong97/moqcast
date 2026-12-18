//! Typed room events shared by catalog, adaptation and signaling transport.

use crate::room::RoomKey;
use moqcast_core::{protocol::ServerSignalingEvent, SessionRole};
use std::{collections::HashMap, sync::Mutex};
use tokio::sync::broadcast;

#[derive(Clone, Debug)]
pub(crate) struct RoomEvent {
    pub(crate) room: RoomKey,
    pub(crate) target_publisher_id: Option<String>,
    pub(crate) event: ServerSignalingEvent,
}

impl RoomEvent {
    pub(super) fn is_visible_to(&self, role: SessionRole, publisher_id: &str) -> bool {
        match self.target_publisher_id.as_deref() {
            Some(target) => role == SessionRole::Publisher && publisher_id == target,
            None => true,
        }
    }
}

pub(crate) struct RoomEventHub {
    capacity: usize,
    rooms: Mutex<HashMap<RoomKey, broadcast::Sender<RoomEvent>>>,
}

impl RoomEventHub {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            rooms: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) fn subscribe(&self, room: &RoomKey) -> broadcast::Receiver<RoomEvent> {
        let mut rooms = self
            .rooms
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        rooms
            .entry(room.clone())
            .or_insert_with(|| broadcast::channel(self.capacity).0)
            .subscribe()
    }

    pub(crate) fn send(
        &self,
        event: RoomEvent,
    ) -> Result<usize, broadcast::error::SendError<RoomEvent>> {
        let sender = self
            .rooms
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&event.room)
            .cloned();
        match sender {
            Some(sender) => sender.send(event),
            None => Err(broadcast::error::SendError(event)),
        }
    }

    pub(crate) fn remove_if_idle(&self, room: &RoomKey) {
        let mut rooms = self
            .rooms
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if rooms
            .get(room)
            .is_some_and(|sender| sender.receiver_count() == 0)
        {
            rooms.remove(room);
        }
    }

    #[cfg(test)]
    pub(crate) fn room_count(&self) -> usize {
        self.rooms
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::room;

    #[test]
    fn targeted_room_event_is_visible_only_to_target_publisher() {
        let event = RoomEvent {
            room: room("live_123"),
            target_publisher_id: Some("publisher-1".to_string()),
            event: ServerSignalingEvent::SessionClosed(moqcast_core::protocol::SessionClosed {
                session_id: "session-1".to_string(),
                role: SessionRole::Publisher,
            }),
        };

        assert!(event.is_visible_to(SessionRole::Publisher, "publisher-1"));
        assert!(!event.is_visible_to(SessionRole::Publisher, "publisher-2"));
        assert!(!event.is_visible_to(SessionRole::Subscriber, "publisher-1"));
    }

    #[tokio::test]
    async fn room_event_hub_isolates_rooms_and_removes_idle_channels() {
        let hub = RoomEventHub::new(2);
        let first_room = room("room-a");
        let second_room = room("room-b");
        let mut first = hub.subscribe(&first_room);
        let mut second = hub.subscribe(&second_room);

        hub.send(RoomEvent {
            room: first_room.clone(),
            target_publisher_id: None,
            event: ServerSignalingEvent::SessionClosed(moqcast_core::protocol::SessionClosed {
                session_id: "session-1".to_string(),
                role: SessionRole::Publisher,
            }),
        })
        .expect("deliver event to first room");

        assert!(matches!(
            first.recv().await.expect("receive first room event").event,
            ServerSignalingEvent::SessionClosed(_)
        ));
        assert!(matches!(
            second.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));

        drop(first);
        hub.remove_if_idle(&first_room);
        assert_eq!(hub.room_count(), 1);
        drop(second);
        hub.remove_if_idle(&second_room);
        assert_eq!(hub.room_count(), 0);
    }
}
