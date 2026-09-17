use super::{room_registry::RoomKey, ws_events::SignalingEnvelope};
use std::{collections::HashMap, sync::Mutex};
use tokio::sync::broadcast;

pub(super) struct RoomEventHub {
    capacity: usize,
    rooms: Mutex<HashMap<RoomKey, broadcast::Sender<SignalingEnvelope>>>,
}

impl RoomEventHub {
    pub(super) fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            rooms: Mutex::new(HashMap::new()),
        }
    }

    pub(super) fn subscribe(&self, room: &RoomKey) -> broadcast::Receiver<SignalingEnvelope> {
        let mut rooms = self
            .rooms
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        rooms
            .entry(room.clone())
            .or_insert_with(|| broadcast::channel(self.capacity).0)
            .subscribe()
    }

    pub(super) fn send(
        &self,
        event: SignalingEnvelope,
    ) -> Result<usize, broadcast::error::SendError<SignalingEnvelope>> {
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

    pub(super) fn remove_if_idle(&self, room: &RoomKey) {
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
    pub(super) fn room_count(&self) -> usize {
        self.rooms
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }
}
