import {
  DEFAULT_WEB_MEDIA_RATE_POLICY,
  deriveRelayPublisherIngressRate,
  relayPublisherIngestedBytes,
  WebMediaRateController,
  type RelayPublisherIngressSample,
  type RelayStatsResponse,
  type WebTransportStatsSnapshot,
} from "@moqcast/web-sdk";
import type { PublisherSendControllerOptions } from "./types";

type PublisherRateControlOptions = Pick<
  PublisherSendControllerOptions,
  "state" | "congestionPolicy" | "currentVideoProfile" | "scheduleMetricsRender"
> & {
  updateCongestionState: () => void;
  maybeAdaptVideoProfile: () => void;
};

/** Samples browser/Relay capacity and owns the rate estimator's history. */
export class PublisherRateControl {
  private static readonly RATE_CONTROL_SAMPLE_INTERVAL_MS = 1_000;
  private readonly rateController = new WebMediaRateController({
    ...DEFAULT_WEB_MEDIA_RATE_POLICY,
    minBitrateBps: 100_000,
    // Reserve Opus plus media/QUIC overhead before budgeting video.
    transportReserveBps: 96_000,
    // Probe steadily after pressure clears; the encoder still upgrades one
    // profile at a time and rejects probes that produce fresh congestion.
    healthySamplesBeforeIncrease: 3,
    increaseFactor: 1.5,
    // Relay samples are polled more often than the congestion controller is
    // allowed to act. Do not let a disappeared relay sample cap recovery for
    // the SDK default ten seconds.
    capacityValidityMs: 2_500,
  });
  private transportStats?: WebTransportStatsSnapshot;
  private relayIngressStats?: WebTransportStatsSnapshot;
  private relayIngressSample?: RelayPublisherIngressSample;
  private relayCapacitySamples = 0;
  private lastRateControlObservationAt?: number;
  constructor(private readonly options: PublisherRateControlOptions) {}

  reset() {
    this.options.state().adaptation.rateControl.estimate = undefined;
    this.rateController.reset();
    this.transportStats = undefined;
    this.relayIngressStats = undefined;
    this.relayIngressSample = undefined;
    this.relayCapacitySamples = 0;
    this.lastRateControlObservationAt = undefined;
  }

  observeTransportStats(stats?: WebTransportStatsSnapshot) {
    this.transportStats = stats;
    this.observeRateControl(this.preferredRateControlStats());
  }

  observeRelayStats(stats: RelayStatsResponse, now = performance.now()) {
    const state = this.options.state();
    if (state.session.role !== "publisher") return;
    const relayIngestedBytes = relayPublisherIngestedBytes(
      stats,
      state.session.response?.namespace,
    );
    if (relayIngestedBytes === undefined) return;
    const sample = {
      timestamp: now,
      senderBytes: state.publisherSend.sent.bytes,
      relayIngestedBytes,
    };
    const rate = deriveRelayPublisherIngressRate(sample, this.relayIngressSample);
    this.relayIngressSample = sample;
    if (!rate) {
      // A counter reset or an invalid interval breaks the consecutive-sample
      // proof; the next interval must establish it again.
      this.relayCapacitySamples = 0;
      return;
    }
    this.relayCapacitySamples = rate.atSendCapacity ? this.relayCapacitySamples + 1 : 0;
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
    )
      return this.transportStats;
    if (
      this.relayIngressStats?.atSendCapacity &&
      this.relayCapacitySamples >= 2 &&
      performance.now() - this.relayIngressStats.timestamp < 2_500
    ) {
      return { ...this.transportStats, ...this.relayIngressStats };
    }
    // A single Relay interval can straddle a profile/keyframe transition and
    // briefly look capacity limited. Keep its goodput for telemetry, but wait
    // for a second consecutive sample before making it a bitrate ceiling.
    if (this.relayIngressStats?.atSendCapacity && this.relayCapacitySamples < 2) {
      return (
        this.transportStats ?? {
          ...this.relayIngressStats,
          atSendCapacity: false,
          estimatedSendRateKbps: undefined,
        }
      );
    }
    return (
      this.transportStats ??
      (this.relayIngressStats && performance.now() - this.relayIngressStats.timestamp < 2_500
        ? this.relayIngressStats
        : undefined)
    );
  }

  private observeRateControl(stats?: WebTransportStatsSnapshot) {
    const state = this.options.state();
    this.rateController.setCongestionPressurePolicy(this.options.congestionPolicy());
    if (state.adaptation.rateControl.mode === "off") {
      state.adaptation.rateControl.estimate = undefined;
      return;
    }
    const now = performance.now();
    if (
      this.lastRateControlObservationAt !== undefined &&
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
      writeP95Ms: Math.max(
        state.publisherSend.write.p95Ms,
        state.publisherSend.write.videoStartedAt === undefined
          ? 0
          : now - state.publisherSend.write.videoStartedAt,
      ),
      objectAgeMs: state.adaptation.congestion.lastObjectAgeMs,
    });
    this.options.updateCongestionState();
    if (state.adaptation.rateControl.mode === "enforced") this.options.maybeAdaptVideoProfile();
    this.options.scheduleMetricsRender();
  }
}
