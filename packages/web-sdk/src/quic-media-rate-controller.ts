import type { WebTransportStatsSnapshot } from "./media-utils";

export type WebMediaRateControlMode = "off" | "shadow" | "enforced";
export type MediaRateState = "normal" | "guarded" | "congested" | "severe";
export type MediaRateConfidence = "low" | "medium" | "high";
export type MediaRateSource =
  | "quic_estimate"
  | "acknowledged_goodput"
  | "relay_ingress_goodput"
  | "current_bitrate";

export type WebMediaRateObservation = {
  now: number;
  currentBitrateBps: number;
  stats?: WebTransportStatsSnapshot;
  pendingObjects: number;
  writeP95Ms: number;
  objectAgeMs?: number;
};

export type WebMediaRateEstimate = {
  observedAt: number;
  targetBitrateBps: number;
  capacityBps?: number;
  state: MediaRateState;
  confidence: MediaRateConfidence;
  source: MediaRateSource;
  reasons: string[];
};

export type WebMediaRatePolicy = {
  minBitrateBps: number;
  maxBitrateBps: number;
  transportReserveBps: number;
  capacitySafetyMargin: number;
  ewmaAlpha: number;
  guardedDecreaseFactor: number;
  congestedDecreaseFactor: number;
  severeDecreaseFactor: number;
  healthySamplesBeforeIncrease: number;
  increaseFactor: number;
  capacityValidityMs: number;
};

export const DEFAULT_WEB_MEDIA_RATE_POLICY: WebMediaRatePolicy = {
  minBitrateBps: 300_000,
  maxBitrateBps: 1_200_000,
  transportReserveBps: 64_000,
  capacitySafetyMargin: 0.8,
  ewmaAlpha: 0.35,
  guardedDecreaseFactor: 0.9,
  congestedDecreaseFactor: 0.78,
  severeDecreaseFactor: 0.62,
  healthySamplesBeforeIncrease: 10,
  increaseFactor: 1.08,
  capacityValidityMs: 10_000,
};

export function isWebMediaRateControlMode(value: unknown): value is WebMediaRateControlMode {
  return value === "off" || value === "shadow" || value === "enforced";
}

const STATE_RANK: Record<MediaRateState, number> = {
  normal: 0,
  guarded: 1,
  congested: 2,
  severe: 3,
};

function clamp(value: number, min: number, max: number) {
  return Math.min(max, Math.max(min, value));
}

function classifyPressure(observation: WebMediaRateObservation) {
  const stats = observation.stats;
  const reasons: string[] = [];
  let rank = 0;
  const promote = (next: MediaRateState, reason: string) => {
    rank = Math.max(rank, STATE_RANK[next]);
    reasons.push(reason);
  };

  const loss = stats?.packetLossPerMille;
  const queueDelay = stats?.queueDelayMs;
  if ((loss ?? 0) >= 100) promote("severe", `loss=${loss?.toFixed(1)}permille`);
  else if ((loss ?? 0) >= 30) promote("congested", `loss=${loss?.toFixed(1)}permille`);
  else if ((loss ?? 0) >= 10) promote("guarded", `loss=${loss?.toFixed(1)}permille`);

  if ((queueDelay ?? 0) >= 200) promote("severe", `queue_delay=${queueDelay?.toFixed(1)}ms`);
  else if ((queueDelay ?? 0) >= 100) promote("congested", `queue_delay=${queueDelay?.toFixed(1)}ms`);
  else if ((queueDelay ?? 0) >= 50) promote("guarded", `queue_delay=${queueDelay?.toFixed(1)}ms`);

  if ((stats?.ptoCountDelta ?? 0) >= 2) promote("severe", `pto=${stats?.ptoCountDelta}`);
  else if ((stats?.ptoCountDelta ?? 0) >= 1) promote("congested", `pto=${stats?.ptoCountDelta}`);

  if (observation.pendingObjects >= 8) promote("severe", `pending=${observation.pendingObjects}`);
  else if (observation.pendingObjects >= 6) promote("congested", `pending=${observation.pendingObjects}`);
  else if (observation.pendingObjects >= 4) promote("guarded", `pending=${observation.pendingObjects}`);

  if (observation.writeP95Ms >= 250) promote("severe", `write_p95=${observation.writeP95Ms.toFixed(1)}ms`);
  else if (observation.writeP95Ms >= 120) promote("congested", `write_p95=${observation.writeP95Ms.toFixed(1)}ms`);
  else if (observation.writeP95Ms >= 60) promote("guarded", `write_p95=${observation.writeP95Ms.toFixed(1)}ms`);

  if ((observation.objectAgeMs ?? 0) >= 1_000) promote("severe", `object_age=${observation.objectAgeMs?.toFixed(1)}ms`);
  else if ((observation.objectAgeMs ?? 0) >= 600) promote("congested", `object_age=${observation.objectAgeMs?.toFixed(1)}ms`);
  else if ((observation.objectAgeMs ?? 0) >= 300) promote("guarded", `object_age=${observation.objectAgeMs?.toFixed(1)}ms`);

  return {
    state: (["normal", "guarded", "congested", "severe"] as const)[rank] ?? "severe",
    reasons,
  };
}

export class WebMediaRateController {
  private smoothedCapacityBps?: number;
  private capacityObservedAt?: number;
  private recoveringFromCapacity = false;
  private targetBitrateBps?: number;
  private healthySamples = 0;

  constructor(private readonly policy: WebMediaRatePolicy = DEFAULT_WEB_MEDIA_RATE_POLICY) {}

  reset() {
    this.smoothedCapacityBps = undefined;
    this.capacityObservedAt = undefined;
    this.recoveringFromCapacity = false;
    this.targetBitrateBps = undefined;
    this.healthySamples = 0;
  }

  observe(observation: WebMediaRateObservation): WebMediaRateEstimate {
    const { state, reasons } = classifyPressure(observation);
    const stats = observation.stats;
    let capacityBps: number | undefined;
    let confidence: MediaRateConfidence = "low";
    let source: MediaRateSource = "current_bitrate";

    if (stats?.atSendCapacity === true && (stats.estimatedSendRateKbps ?? 0) > 0) {
      capacityBps = stats.estimatedSendRateKbps! * 1_000;
      confidence = stats.measurementSource === "relay_ingress" ? "medium" : "high";
      source = stats.measurementSource === "relay_ingress"
        ? "relay_ingress_goodput"
        : "quic_estimate";
    } else if (state !== "normal" && (stats?.acknowledgedGoodputKbps ?? 0) > 0) {
      capacityBps = stats!.acknowledgedGoodputKbps! * 1_000;
      confidence = "medium";
      source = stats?.measurementSource === "relay_ingress"
        ? "relay_ingress_goodput"
        : "acknowledged_goodput";
    }

    if (capacityBps !== undefined) {
      this.capacityObservedAt = observation.now;
      this.recoveringFromCapacity = true;
      this.smoothedCapacityBps = this.smoothedCapacityBps === undefined
        ? capacityBps
        : capacityBps < this.smoothedCapacityBps
          ? capacityBps
          : this.policy.ewmaAlpha * capacityBps + (1 - this.policy.ewmaAlpha) * this.smoothedCapacityBps;
    } else if (
      this.capacityObservedAt !== undefined &&
      observation.now - this.capacityObservedAt >= this.policy.capacityValidityMs
    ) {
      this.smoothedCapacityBps = undefined;
      this.capacityObservedAt = undefined;
      reasons.push("capacity_estimate_expired");
    }

    const capacityBudget = this.smoothedCapacityBps === undefined
      ? undefined
      : Math.max(
          this.policy.minBitrateBps,
          this.smoothedCapacityBps * this.policy.capacitySafetyMargin - this.policy.transportReserveBps,
        );
    let target = this.targetBitrateBps ?? observation.currentBitrateBps;
    const decreaseFactor = state === "severe"
      ? this.policy.severeDecreaseFactor
      : state === "congested"
        ? this.policy.congestedDecreaseFactor
        : this.policy.guardedDecreaseFactor;

    if (state !== "normal") {
      this.healthySamples = 0;
      target = Math.min(target, observation.currentBitrateBps * decreaseFactor);
      if (capacityBudget !== undefined) target = Math.min(target, capacityBudget);
    } else {
      this.healthySamples += 1;
      if (capacityBudget !== undefined && observation.currentBitrateBps > capacityBudget) {
        target = capacityBudget;
        reasons.push("quic_capacity_below_current_profile");
      } else if (this.healthySamples >= this.policy.healthySamplesBeforeIncrease) {
        const probe = Math.max(target, observation.currentBitrateBps) * this.policy.increaseFactor;
        target = capacityBudget === undefined
          ? this.recoveringFromCapacity ? probe : observation.currentBitrateBps
          : Math.min(probe, capacityBudget);
        this.healthySamples = 0;
        if (target > observation.currentBitrateBps) reasons.push("healthy_capacity_probe");
      } else {
        target = Math.max(target, observation.currentBitrateBps);
      }
    }

    target = clamp(Math.round(target), this.policy.minBitrateBps, this.policy.maxBitrateBps);
    if (
      this.recoveringFromCapacity &&
      target >= this.policy.maxBitrateBps &&
      observation.currentBitrateBps >= this.policy.maxBitrateBps
    ) {
      this.recoveringFromCapacity = false;
    }
    this.targetBitrateBps = target;
    return {
      observedAt: observation.now,
      targetBitrateBps: target,
      capacityBps: this.smoothedCapacityBps === undefined ? undefined : Math.round(this.smoothedCapacityBps),
      state,
      confidence,
      source,
      reasons: reasons.length ? reasons : ["no_congestion_signal"],
    };
  }
}
