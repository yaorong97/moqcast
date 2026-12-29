use super::stats::{RelayStatsSnapshot, RelaySubscriberStatsSnapshot, RelayTrackStatsSnapshot};
use std::collections::HashMap;

pub(crate) struct RelayStatsIndex<'a> {
    tracks: HashMap<(&'a str, &'a str), &'a RelayTrackStatsSnapshot>,
    subscribers: HashMap<(&'a str, &'a str), Vec<&'a RelaySubscriberStatsSnapshot>>,
}

impl<'a> RelayStatsIndex<'a> {
    pub(crate) fn new(relay: &'a RelayStatsSnapshot) -> Self {
        let mut tracks = HashMap::with_capacity(relay.track_stats.len());
        for track in &relay.track_stats {
            tracks
                .entry((track.namespace.as_str(), track.track.as_str()))
                .or_insert(track);
        }
        let mut subscribers = HashMap::new();
        for subscriber in relay.subscriber_stats.iter().filter(|s| !s.closed) {
            subscribers
                .entry((subscriber.namespace.as_str(), subscriber.track.as_str()))
                .or_insert_with(Vec::new)
                .push(subscriber);
        }
        Self {
            tracks,
            subscribers,
        }
    }

    pub(crate) fn track(
        &self,
        namespace: &str,
        track: &str,
    ) -> Option<&'a RelayTrackStatsSnapshot> {
        self.tracks.get(&(namespace, track)).copied()
    }

    pub(crate) fn subscribers<'b>(
        &'b self,
        namespace: &'b str,
        track: &'b str,
    ) -> impl Iterator<Item = &'a RelaySubscriberStatsSnapshot> + Clone + 'b {
        let exact = self.subscribers.get(&(namespace, track));
        let wildcard = if track == "*" {
            None
        } else {
            self.subscribers.get(&(namespace, "*"))
        };
        exact.into_iter().chain(wildcard).flatten().copied()
    }
}
