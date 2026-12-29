import type { Namespace } from "./types";
import { namespacePath } from "./media-utils";

import type { RelayStatsResponse } from "./protocol/types";
export type {
  RelayStatsResponse,
  RelayTrackStats,
  RelaySubscriberStats,
  RelayReplayGroupStats,
} from "./protocol/types";

export type RelayPressure = {
  trackDroppedDelta: number;
  trackSlowSubscribers: number;
  subscriberQueuedObjects: number;
  subscriberQueuedBytes: number;
  subscriberSlowStrikes: number;
};

export type RelayPublisherIngressSample = {
  timestamp: number;
  senderBytes: number;
  relayIngestedBytes: number;
};

export type RelayPublisherIngressRate = {
  timestamp: number;
  sampleDurationMs: number;
  senderBytesDelta: number;
  relayIngestedBytesDelta: number;
  sendRateKbps: number;
  acknowledgedGoodputKbps: number;
  deliveryRatio: number;
  deliveryDeficitBytes: number;
  atSendCapacity: boolean;
};

export function relayPublisherIngestedBytes(
  stats: RelayStatsResponse,
  namespace: Namespace | undefined,
) {
  const namespaceText = namespacePath(namespace);
  if (!namespaceText) return undefined;
  const tracks = stats.track_stats?.filter((entry) => entry.namespace === namespaceText) ?? [];
  if (!tracks.length) return undefined;
  return tracks.reduce((total, entry) => total + entry.ingested_bytes, 0);
}

export function deriveRelayPublisherIngressRate(
  current: RelayPublisherIngressSample,
  previous?: RelayPublisherIngressSample,
): RelayPublisherIngressRate | undefined {
  if (!previous) return undefined;
  const sampleDurationMs = current.timestamp - previous.timestamp;
  if (sampleDurationMs <= 0 || sampleDurationMs > 30_000) return undefined;
  if (
    current.senderBytes < previous.senderBytes ||
    current.relayIngestedBytes < previous.relayIngestedBytes
  )
    return undefined;

  const senderBytesDelta = current.senderBytes - previous.senderBytes;
  const relayIngestedBytesDelta = current.relayIngestedBytes - previous.relayIngestedBytes;
  const seconds = sampleDurationMs / 1_000;
  const sendRateKbps = (senderBytesDelta * 8) / seconds / 1_000;
  const acknowledgedGoodputKbps = (relayIngestedBytesDelta * 8) / seconds / 1_000;
  const deliveryRatio =
    senderBytesDelta > 0 ? Math.min(1, relayIngestedBytesDelta / senderBytesDelta) : 1;
  const deliveryDeficitBytes = Math.max(0, senderBytesDelta - relayIngestedBytesDelta);
  const atSendCapacity =
    senderBytesDelta >= 16 * 1_024 && deliveryDeficitBytes >= 8 * 1_024 && deliveryRatio < 0.9;

  return {
    timestamp: current.timestamp,
    sampleDurationMs,
    senderBytesDelta,
    relayIngestedBytesDelta,
    sendRateKbps,
    acknowledgedGoodputKbps,
    deliveryRatio,
    deliveryDeficitBytes,
    atSendCapacity,
  };
}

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
    ?.filter((entry) => !entry.closed && entry.track === track && entry.namespace === namespaceText)
    .sort((left, right) => {
      if (right.slow_strikes !== left.slow_strikes) {
        return right.slow_strikes - left.slow_strikes;
      }
      if (right.pending_payload_bytes !== left.pending_payload_bytes) {
        return right.pending_payload_bytes - left.pending_payload_bytes;
      }
      return right.pending_objects - left.pending_objects;
    })[0];

  return {
    trackDroppedDelta: trackStats?.subscriber_queue_dropped_delta ?? 0,
    trackSlowSubscribers: trackStats?.slow_subscribers ?? 0,
    subscriberQueuedObjects: subscriberStats?.pending_objects ?? 0,
    subscriberQueuedBytes: subscriberStats?.pending_payload_bytes ?? 0,
    subscriberSlowStrikes: subscriberStats?.slow_strikes ?? 0,
  };
}
