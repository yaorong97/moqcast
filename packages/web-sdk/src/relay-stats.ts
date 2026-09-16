import type { Namespace } from "./client";
import { namespacePath } from "./media-utils";

export type RelayStatsResponse = {
  schema_version: number;
  publisher_connections: number;
  subscriber_connections: number;
  active_publishers: number;
  active_subscribers: number;
  ingested_objects: number;
  ingested_bytes: number;
  fanout_objects: number;
  fanout_bytes: number;
  replay_objects: number;
  replay_bytes: number;
  dropped_subscribers: number;
  queued_fanout_objects?: number;
  subscriber_queue_dropped_delta?: number;
  subscriber_queue_dropped_non_delta?: number;
  slow_subscribers?: number;
  slow_subscriber_disconnects?: number;
  ingested_datagram_objects?: number;
  ingested_datagram_bytes?: number;
  fanout_datagram_objects?: number;
  fanout_datagram_send_failures?: number;
  fanout_stream_objects?: number;
  track_stats?: RelayTrackStats[];
  subscriber_stats?: RelaySubscriberStats[];
  replay_groups: RelayReplayGroupStats[];
};

export type RelayTrackStats = {
  namespace: string;
  track: string;
  ingested_objects: number;
  ingested_bytes: number;
  fanout_objects: number;
  fanout_bytes: number;
  queued_fanout_objects: number;
  subscriber_queue_dropped_delta: number;
  subscriber_queue_dropped_non_delta: number;
  slow_subscribers: number;
  ingested_datagram_objects?: number;
  ingested_datagram_bytes?: number;
  fanout_datagram_objects?: number;
  fanout_datagram_send_failures?: number;
  fanout_stream_objects?: number;
};

export type RelaySubscriberStats = {
  subscriber_id: number;
  namespace: string;
  track: string;
  connected_seconds: number;
  queued_objects: number;
  queued_bytes: number;
  slow_strikes: number;
  total_queued_objects: number;
  dropped_delta: number;
  dropped_non_delta: number;
  slow_events: number;
  closed: boolean;
};

export type RelayReplayGroupStats = {
  namespace: string;
  track: string;
  group_id: number;
  objects: number;
  payload_bytes: number;
};

export type RelayPressure = {
  trackDroppedDelta: number;
  trackSlowSubscribers: number;
  subscriberQueuedObjects: number;
  subscriberQueuedBytes: number;
  subscriberSlowStrikes: number;
};

export function relayPressureForTrack(
  stats: RelayStatsResponse | undefined,
  track: string,
  namespace: Namespace | undefined,
): RelayPressure {
  const namespaceText = namespacePath(namespace);
  const trackStats = stats?.track_stats?.find(
    (entry) => entry.track === track && entry.namespace === namespaceText,
  );
  const subscriberStats = stats?.subscriber_stats
    ?.filter((entry) => entry.track === track && entry.namespace === namespaceText)
    .sort((left, right) => {
      if (right.slow_strikes !== left.slow_strikes) {
        return right.slow_strikes - left.slow_strikes;
      }
      if (right.queued_bytes !== left.queued_bytes) {
        return right.queued_bytes - left.queued_bytes;
      }
      return right.queued_objects - left.queued_objects;
    })[0];

  return {
    trackDroppedDelta: trackStats?.subscriber_queue_dropped_delta ?? 0,
    trackSlowSubscribers: trackStats?.slow_subscribers ?? 0,
    subscriberQueuedObjects: subscriberStats?.queued_objects ?? 0,
    subscriberQueuedBytes: subscriberStats?.queued_bytes ?? 0,
    subscriberSlowStrikes: subscriberStats?.slow_strikes ?? 0,
  };
}
