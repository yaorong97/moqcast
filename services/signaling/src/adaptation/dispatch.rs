use crate::{
    adaptation::qoe_controller::QoeSuggestion,
    signaling::{
        event_hub::{RoomEventHub, SignalingEnvelope},
        ws_protocol::server_event_json,
    },
};
use moqcast_core::protocol::{AdaptationRequest, ServerSignalingEvent};

pub(crate) fn publish_adaptation_request(events: &RoomEventHub, suggestion: QoeSuggestion) {
    let room = suggestion.room.clone();
    let target_publisher_id = suggestion.publisher_id.clone();
    let request = adaptation_request(suggestion);
    let Some(text) = server_event_json(ServerSignalingEvent::PublisherAdaptationRequest(request))
    else {
        return;
    };
    let _ = events.send(SignalingEnvelope {
        room,
        target_publisher_id: Some(target_publisher_id),
        text,
    });
}

fn adaptation_request(suggestion: QoeSuggestion) -> AdaptationRequest {
    AdaptationRequest {
        publisher_id: suggestion.publisher_id,
        track: suggestion.track,
        target_state: suggestion.target_state,
        source: suggestion.source.to_string(),
        reason: suggestion.reason.to_string(),
        sample_count: suggestion.sample_count as u64,
        bad_sample_count: suggestion.bad_sample_count as u64,
        severe_sample_count: suggestion.severe_sample_count as u64,
        max_score: suggestion.max_score,
        avg_score: suggestion.avg_score,
    }
}
