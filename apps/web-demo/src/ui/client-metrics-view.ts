import type { ClientCodecState } from "../media/codecs/state";
import type { ClientAudioPlaybackState } from "../media/playback-state";
import type { CongestionState } from "../media/publisher-congestion-policy";
import type { ClientAdaptationState, ClientPublisherSendState } from "../media/publisher/state";
import type { ClientTransportState } from "../media/transport/state";
import type { ClientMediaCountersState } from "../observability/metrics";
import type { ClientTelemetryState } from "../observability/telemetry-state";
import { formatBytes, formatMetric, formatOptionalNumber } from "./display-format";
import { updateText } from "./dom";
import type { ClientViewState } from "./view-state";

export type ClientMetricsViewState = {
  transport: ClientTransportState;
  publisherSend: ClientPublisherSendState;
  counters: ClientMediaCountersState;
  codec: ClientCodecState;
  audio: ClientAudioPlaybackState;
  view: ClientViewState;
  adaptation: ClientAdaptationState;
  telemetry: ClientTelemetryState;
};

export function renderClientMetrics(
  state: ClientMetricsViewState,
  videoProfileLabel: string,
  congestionLabel: (value: CongestionState) => string,
) {
  updateText(
    "#signalHealthMs",
    formatOptionalNumber(state.transport.media.networkProbe?.signalingHealthMs, " ms"),
  );
  updateText(
    "#browserNetworkType",
    state.transport.media.networkProbe?.browser?.effectiveType ?? "--",
  );
  updateText(
    "#browserNetworkDownlink",
    state.transport.media.networkProbe?.browser?.downlinkMbps === undefined
      ? "-- Mbps"
      : `${state.transport.media.networkProbe.browser.downlinkMbps.toFixed(1)} Mbps`,
  );
  updateText("#mediaTransportRtt", formatOptionalNumber(state.transport.media.stats?.rttMs, " ms"));
  updateText("#mediaTransportStatsSupport", state.transport.media.statsSupport);
  updateText(
    "#mediaTransportSendRate",
    state.transport.media.stats?.estimatedSendRateKbps === undefined
      ? "-- kbps"
      : `${state.transport.media.stats.estimatedSendRateKbps.toFixed(1)} kbps`,
  );
  updateText(
    "#mediaTransportGoodput",
    state.transport.media.stats?.acknowledgedGoodputKbps === undefined
      ? "-- kbps"
      : `${state.transport.media.stats.acknowledgedGoodputKbps.toFixed(1)} kbps`,
  );
  updateText(
    "#mediaTransportQueueDelay",
    state.transport.media.stats?.queueDelayMs === undefined
      ? "-- ms"
      : `${state.transport.media.stats.queueDelayMs.toFixed(1)} ms`,
  );
  updateText(
    "#mediaTransportDatagrams",
    `${state.transport.media.stats?.datagramsSent ?? "--"} / ${state.transport.media.stats?.datagramsReceived ?? "--"}`,
  );
  updateText(
    "#mediaTransportLoss",
    state.transport.media.stats?.packetsLost === undefined
      ? "--"
      : `${state.transport.media.stats.packetsLost} packets`,
  );
  updateText("#sentObjects", String(state.publisherSend.sent.objects));
  updateText("#receivedObjects", String(state.counters.receivedObjects));
  updateText("#decodeErrors", String(state.codec.video.decodeErrors));
  updateText("#receivedAudioObjects", String(state.counters.receivedAudioObjects));
  updateText("#playedAudioFrames", String(state.audio.playedFrames));
  updateText("#audioContextState", state.audio.contextState);
  const audioQueueMs = state.audio.sampleRate
    ? Math.round((state.audio.jitterStats.queuedFrames / state.audio.sampleRate) * 1000)
    : 0;
  updateText("#audioJitterState", state.audio.jitterState);
  updateText("#audioJitterQueue", `${audioQueueMs} ms`);
  updateText("#audioJitterUnderflows", String(state.audio.jitterStats.underflowFrames));
  updateText("#audioJitterDropped", String(state.audio.jitterStats.droppedFrames));
  updateText("#audioDecodeErrors", String(state.codec.audio.decodeErrors));
  updateText(
    "#firstFrameMs",
    state.codec.video.firstFrameMs === undefined ? "-- ms" : `${state.codec.video.firstFrameMs} ms`,
  );
  updateText(
    "#latencyMs",
    state.codec.latency.lastMs === undefined ? "-- ms" : `${state.codec.latency.lastMs} ms`,
  );
  updateText(
    "#paintLatencyMs",
    state.codec.latency.lastPaintMs === undefined
      ? "-- ms"
      : `${state.codec.latency.lastPaintMs} ms`,
  );
  updateText(
    "#avSyncSkewMs",
    state.audio.avSyncSkewMs === undefined ? "-- ms" : `${Math.round(state.audio.avSyncSkewMs)} ms`,
  );
  updateText("#videoProfile", videoProfileLabel);
  updateText("#encodeFps", state.view.derived.encodeFps.toFixed(1));
  updateText("#paintFps", state.view.derived.paintFps.toFixed(1));
  updateText("#sendKbps", `${formatMetric(state.view.derived.sendKbps)} kbps`);
  updateText("#receiveKbps", `${formatMetric(state.view.derived.receiveKbps)} kbps`);
  updateText("#pendingObjects", String(state.publisherSend.pending.objects));
  updateText("#pendingBytes", formatBytes(state.publisherSend.pending.bytes));
  updateText("#writeP95Ms", `${state.publisherSend.write.p95Ms.toFixed(1)} ms`);
  updateText(
    "#lastObjectAgeMs",
    state.adaptation.congestion.lastObjectAgeMs === undefined
      ? "-- ms"
      : `${state.adaptation.congestion.lastObjectAgeMs.toFixed(1)} ms`,
  );
  updateText("#congestionState", congestionLabel(state.adaptation.congestion.current));
  updateText(
    "#congestionStateAge",
    `${((performance.now() - state.adaptation.congestion.since) / 1000).toFixed(1)}s`,
  );
  const rateEstimate = state.adaptation.rateControl.estimate;
  updateText("#rateControlModeStatus", state.adaptation.rateControl.mode);
  updateText(
    "#rateControlTarget",
    rateEstimate ? `${Math.round(rateEstimate.targetBitrateBps / 1_000)} kbps` : "-- kbps",
  );
  updateText(
    "#rateControlSignal",
    rateEstimate
      ? `${rateEstimate.state} / ${rateEstimate.confidence} / ${rateEstimate.source}`
      : "--",
  );
  updateText("#droppedObjects", String(state.publisherSend.drops.objects));
  updateText("#droppedVideoDeltaObjects", String(state.publisherSend.drops.videoDeltaObjects));
  updateText("#keyframeRequestsSent", String(state.telemetry.keyframe.sent));
  updateText(
    "#qoeAdaptationRequestsReceived",
    String(state.telemetry.qoe.adaptationRequestsReceived),
  );
  updateText(
    "#remoteCongestion",
    state.telemetry.remote.congestionState
      ? `${congestionLabel(state.telemetry.remote.congestionState)} / ${state.telemetry.remote.congestionSource ?? "--"} / ${state.telemetry.remote.congestionReason ?? "--"}`
      : "--",
  );
}
