import { deriveRelayPublisherIngressRate, relayPublisherIngestedBytes, WebMediaRateController,
  type RelayPublisherIngressSample, type RelayStatsResponse, type WebTransportStatsSnapshot } from "@moqcast/web-sdk";
import type { PublisherSendControllerOptions } from "./types";

type PublisherRateControlOptions = Pick<PublisherSendControllerOptions,
  "state" | "congestionPolicy" | "currentVideoProfile" | "scheduleMetricsRender"> & {
  updateCongestionState: () => void;
  maybeAdaptVideoProfile: () => void;
};

/** Samples browser/Relay capacity and owns the rate estimator's history. */
export class PublisherRateControl {
  private static readonly RATE_CONTROL_SAMPLE_INTERVAL_MS = 1_000;
  private readonly rateController = new WebMediaRateController();
  private transportStats?: WebTransportStatsSnapshot;
  private relayIngressStats?: WebTransportStatsSnapshot;
  private relayIngressSample?: RelayPublisherIngressSample;
  private lastRateControlObservationAt?: number;
  constructor(private readonly options: PublisherRateControlOptions) {}

  reset() {
    this.options.state().adaptation.rateControl.estimate = undefined;
    this.rateController.reset();
    this.transportStats = undefined;
    this.relayIngressStats = undefined;
    this.relayIngressSample = undefined;
    this.lastRateControlObservationAt = undefined;
  }

  observeTransportStats(stats?: WebTransportStatsSnapshot) {
    this.transportStats = stats;
    this.observeRateControl(this.preferredRateControlStats());
  }

  observeRelayStats(stats: RelayStatsResponse, now = performance.now()) {
    const state = this.options.state();
    if (state.session.role !== "publisher") return;
    const relayIngestedBytes = relayPublisherIngestedBytes(stats, state.session.response?.namespace);
    if (relayIngestedBytes === undefined) return;
    const sample = {
      timestamp: now,
      senderBytes: state.publisherSend.sent.bytes,
      relayIngestedBytes,
    };
    const rate = deriveRelayPublisherIngressRate(sample, this.relayIngressSample);
    this.relayIngressSample = sample;
    if (!rate) return;
    this.relayIngressStats = {
      timestamp: rate.timestamp,
      measurementSource: "relay_ingress",
      sampleDurationMs: rate.sampleDurationMs,
      bytesSentDelta: rate.senderBytesDelta,
      bytesAcknowledgedDelta: rate.relayIngestedBytesDelta,
      sendRateKbps: rate.sendRateKbps,
      acknowledgedGoodputKbps: rate.acknowledgedGoodputKbps,
      estimatedSendRateKbps: rate.atSendCapacity ? rate.acknowledgedGoodputKbps : undefined,
      atSendCapacity: rate.atSendCapacity,
    };
    this.observeRateControl(this.preferredRateControlStats());
  }

  private preferredRateControlStats() {
    if (
      this.transportStats?.atSendCapacity === true &&
      this.transportStats.estimatedSendRateKbps !== undefined
    ) return this.transportStats;
    if (this.relayIngressStats?.atSendCapacity) {
      return { ...this.transportStats, ...this.relayIngressStats };
    }
    return this.transportStats ?? this.relayIngressStats;
  }

  private observeRateControl(stats?: WebTransportStatsSnapshot) {
    const state = this.options.state();
    this.rateController.setCongestionPressurePolicy(this.options.congestionPolicy());
    if (state.adaptation.rateControl.mode === "off") {
      state.adaptation.rateControl.estimate = undefined;
      return;
    }
    const now = stats?.timestamp ?? performance.now();
    if (
      this.lastRateControlObservationAt !== undefined &&
      now >= this.lastRateControlObservationAt &&
      now - this.lastRateControlObservationAt < PublisherRateControl.RATE_CONTROL_SAMPLE_INTERVAL_MS
    ) {
      return;
    }
    this.lastRateControlObservationAt = now;
    state.adaptation.rateControl.estimate = this.rateController.observe({
      now,
      currentBitrateBps: this.options.currentVideoProfile().bitrateBps,
      stats,
      pendingObjects: state.publisherSend.pending.objects,
      writeP95Ms: state.publisherSend.write.p95Ms,
      objectAgeMs: state.adaptation.congestion.lastObjectAgeMs,
    });
    this.options.updateCongestionState();
    if (state.adaptation.rateControl.mode === "enforced") this.options.maybeAdaptVideoProfile();
    this.options.scheduleMetricsRender();
  }
}
