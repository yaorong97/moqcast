//! Forwarding rules shared by the task manager and relay bridges.
mod bridge;
mod manager;

pub(crate) use manager::{PeerManager, PutOutcome, RuleStatus};

use moqcast_core::{is_valid_namespace_component, Namespace};
use reqwest::Url;
use serde::{Deserialize, Serialize};

#[derive(Debug)]
pub(crate) enum RuleError {
    Invalid(&'static str),
    IdConflict,
    DestinationConflict,
    LimitReached,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Direction {
    Pull,
    Push,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PeerSpec {
    direction: Direction,
    endpoint: String,
    namespace: Namespace,
    track: String,
}

impl PeerSpec {
    fn validate_and_normalize(&mut self) -> Result<(), RuleError> {
        let url =
            Url::parse(&self.endpoint).map_err(|_| RuleError::Invalid("invalid endpoint URL"))?;
        if url.scheme() != "https"
            || url.host_str().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(RuleError::Invalid(
                "endpoint must be an HTTPS URL without credentials, query or fragment",
            ));
        }
        if !is_valid_namespace_component(&self.namespace.tenant_id)
            || !is_valid_namespace_component(&self.namespace.room_id.0)
            || !is_valid_namespace_component(&self.namespace.publisher_id.0)
            || self.track.is_empty()
            || self.track.len() > 256
        {
            return Err(RuleError::Invalid(
                "invalid namespace or track (1..256 bytes)",
            ));
        }
        self.endpoint = url.to_string();
        Ok(())
    }

    fn conflicts(&self, other: &Self) -> bool {
        // A pulled track has one local owner, irrespective of upstream.
        self.namespace == other.namespace
            && self.track == other.track
            && self.direction == other.direction
            && (self.direction == Direction::Pull || self.endpoint == other.endpoint)
    }
}

#[cfg(test)]
mod tests;
