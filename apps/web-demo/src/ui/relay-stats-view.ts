import type { RelayStatsResponse } from "@moqcast/web-sdk";
import type { ClientRelayStatsState } from "../observability/relay-stats";
import { escapeHtml, formatBytes } from "./display-format";
import { updateHtml, updateText } from "./dom";

export function renderRelayStats(state: ClientRelayStatsState, relayStatsUrl: string) {
  const stats = state.snapshot;
  if (!stats) {
    updateText(
      "#relayStatsStatus",
      relayStatsUrl ? (state.error ? "Stats unavailable" : "Waiting for stats") : "Not configured",
    );
    return;
  }

  updateText("#relayStatsStatus", "Connected");
  updateText("#relayActivePublishers", String(stats.active_publishers));
  updateText("#relayActiveSubscribers", String(stats.active_subscribers));
  updateText("#relayIngestedObjects", String(stats.ingested_objects));
  updateText("#relayIngestedBytes", formatBytes(stats.ingested_bytes));
  updateText("#relayFanoutObjects", String(stats.fanout_objects));
  updateText("#relayFanoutBytes", formatBytes(stats.fanout_bytes));
  updateText("#relayReplayObjects", String(stats.replay_objects));
  updateText("#relayReplayGroups", replayGroupText(stats));
  updateText("#relayDroppedSubscribers", String(stats.dropped_subscribers));
  updateText("#relayQueuedFanoutObjects", String(stats.total_enqueued_fanout_objects ?? 0));
  updateText("#relayQueueDroppedDelta", String(stats.subscriber_queue_dropped_delta ?? 0));
  updateText("#relayQueueDroppedNonDelta", String(stats.subscriber_queue_dropped_non_delta ?? 0));
  const slowSubscribers = stats.subscriber_stats?.filter((s) => !s.closed && s.slow_strikes > 0);
  updateText("#relaySlowSubscribers", String(slowSubscribers?.length ?? 0));
  updateText("#relaySlowSubscriberDisconnects", String(stats.slow_subscriber_disconnects ?? 0));
  updateText(
    "#relayDatagramIngest",
    `${stats.ingested_datagram_objects ?? 0} / ${formatBytes(stats.ingested_datagram_bytes ?? 0)}`,
  );
  updateText("#relayDatagramFanout", String(stats.fanout_datagram_objects ?? 0));
  updateText("#relayDatagramFailures", String(stats.fanout_datagram_send_failures ?? 0));
  updateText("#relayStreamFanout", String(stats.fanout_stream_objects ?? 0));
  updateHtml("#relayTrackStats", relayTrackStatsHtml(stats));
  updateHtml("#relaySubscriberStats", relaySubscriberStatsHtml(stats));
}

function replayGroupText(stats: RelayStatsResponse) {
  const objects = stats.replay_groups.reduce((sum, group) => sum + group.objects, 0);
  const bytes = stats.replay_groups.reduce((sum, group) => sum + group.payload_bytes, 0);
  return `${stats.replay_groups.length} groups / ${objects} objects / ${formatBytes(bytes)}`;
}

function relayTrackStatsHtml(stats: RelayStatsResponse) {
  const tracks = stats.track_stats ?? [];
  if (!tracks.length) {
    return `<p>Waiting for tracks</p>`;
  }
  return tracks
    .map(
      (track) => `
      <p>
        <strong>${escapeHtml(track.namespace)} / ${escapeHtml(track.track)}</strong>
        ingest ${track.ingested_objects} / ${formatBytes(track.ingested_bytes)},
        fanout ${track.fanout_objects} / ${formatBytes(track.fanout_bytes)},
        datagram ${track.ingested_datagram_objects ?? 0} -> ${track.fanout_datagram_objects ?? 0},
        stream ${track.fanout_stream_objects ?? 0},
        drop delta ${track.subscriber_queue_dropped_delta},
        dgram fail ${track.fanout_datagram_send_failures ?? 0},
        slow disconnects ${track.slow_subscribers}
      </p>
    `,
    )
    .join("");
}

function relaySubscriberStatsHtml(stats: RelayStatsResponse) {
  const subscribers = stats.subscriber_stats ?? [];
  if (!subscribers.length) {
    return `<p>Waiting for subscribers</p>`;
  }
  return subscribers
    .map(
      (subscriber) => `
      <p>
        <strong>#${subscriber.subscriber_id}</strong>
        ${escapeHtml(subscriber.namespace)} / ${escapeHtml(subscriber.track)},
        queue ${subscriber.pending_objects} / ${formatBytes(subscriber.pending_payload_bytes)},
        slow strikes ${subscriber.slow_strikes},
        drop delta ${subscriber.dropped_delta},
        ${subscriber.connected_seconds}s
      </p>
    `,
    )
    .join("");
}
