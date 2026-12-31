import type { WebTransportStatsSnapshot } from "./transport/stats";
import type { CongestionPolicy } from "./types";

export type WebMediaRateControlMode = "off" | "shadow" | "enforced";
export type MediaRateState = "normal" | "guarded" | "congested" | "severe";
export type MediaRateConfidence = "low" | "medium" | "high";
export type MediaRateSource =
  "quic_estimate" | "acknowledged_goodput" | "relay_ingress_goodput" | "current_bitrate";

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
  guardedQueueDelayMs: number;
  congestedQueueDelayMs: number;
  severeQueueDelayMs: number;
  congestedPtoCount: number;
  severePtoCount: number;
  guardedLossPerMille: number;
  congestedLossPerMille: number;
  severeLossPerMille: number;
  guardedPendingObjects: number;
  congestedPendingObjects: number;
  severePendingObjects: number;
  guardedWriteP95Ms: number;
  congestedWriteP95Ms: number;
  severeWriteP95Ms: number;
  guardedObjectAgeMs: number;
  congestedObjectAgeMs: number;
  severeObjectAgeMs: number;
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
  guardedQueueDelayMs: 50,
  congestedQueueDelayMs: 100,
  severeQueueDelayMs: 200,
  congestedPtoCount: 1,
  severePtoCount: 2,
  guardedLossPerMille: 10,
  congestedLossPerMille: 30,
  severeLossPerMille: 100,
  guardedPendingObjects: 4,
  congestedPendingObjects: 6,
  severePendingObjects: 8,
  guardedWriteP95Ms: 60,
  congestedWriteP95Ms: 120,
  severeWriteP95Ms: 250,
  guardedObjectAgeMs: 300,
  congestedObjectAgeMs: 600,
  severeObjectAgeMs: 1_000,
};

export function isWebMediaRateControlMode(value: unknown): value is WebMediaRateControlMode {
  return value === "off" || value === "shadow" || value === "enforced";
}

/** Maps the negotiated cross-platform pressure thresholds into the Web-only
 * transport statistics adapter without changing its capacity-tuning constants. */
export function withCongestionPressurePolicy(
  policy: WebMediaRatePolicy,
  congestion: Pick<
    CongestionPolicy,
    | "guarded_queue_delay_ms"
    | "congested_queue_delay_ms"
    | "severe_queue_delay_ms"
    | "rate_congested_pto_count"
    | "rate_severe_pto_count"
    | "guarded_loss_per_mille"
    | "congested_loss_per_mille"
    | "severe_loss_per_mille"
    | "guarded_pending_objects"
    | "congested_pending_objects"
    | "severe_pending_objects"
    | "guarded_write_p95_ms"
    | "congested_write_p95_ms"
    | "severe_write_p95_ms"
    | "guarded_object_age_ms"
    | "congested_object_age_ms"
    | "severe_object_age_ms"
  >,
): WebMediaRatePolicy {
  return {
    ...policy,
    guardedQueueDelayMs: congestion.guarded_queue_delay_ms,
    congestedQueueDelayMs: congestion.congested_queue_delay_ms,
    severeQueueDelayMs: congestion.severe_queue_delay_ms,
    congestedPtoCount: congestion.rate_congested_pto_count,
    severePtoCount: congestion.rate_severe_pto_count,
    guardedLossPerMille: congestion.guarded_loss_per_mille,
    congestedLossPerMille: congestion.congested_loss_per_mille,
    severeLossPerMille: congestion.severe_loss_per_mille,
    guardedPendingObjects: congestion.guarded_pending_objects,
    congestedPendingObjects: congestion.congested_pending_objects,
    severePendingObjects: congestion.severe_pending_objects,
    guardedWriteP95Ms: congestion.guarded_write_p95_ms,
    congestedWriteP95Ms: congestion.congested_write_p95_ms,
    severeWriteP95Ms: congestion.severe_write_p95_ms,
    guardedObjectAgeMs: congestion.guarded_object_age_ms,
    congestedObjectAgeMs: congestion.congested_object_age_ms,
    severeObjectAgeMs: congestion.severe_object_age_ms,
  };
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

function classifyPressure(observation: WebMediaRateObservation, policy: WebMediaRatePolicy) {
  const stats = observation.stats;
  const reasons: string[] = [];
  let rank = 0;
  const promote = (next: MediaRateState, reason: string) => {
    rank = Math.max(rank, STATE_RANK[next]);
    reasons.push(reason);
  };

  const loss = stats?.packetLossPerMille;
  const queueDelay = stats?.queueDelayMs;
  if ((loss ?? 0) >= policy.severeLossPerMille)
    promote("severe", `loss=${loss?.toFixed(1)}permille`);
  else if ((loss ?? 0) >= policy.congestedLossPerMille)
    promote("congested", `loss=${loss?.toFixed(1)}permille`);
  else if ((loss ?? 0) >= policy.guardedLossPerMille)
    promote("guarded", `loss=${loss?.toFixed(1)}permille`);

  if ((queueDelay ?? 0) >= policy.severeQueueDelayMs)
    promote("severe", `queue_delay=${queueDelay?.toFixed(1)}ms`);
  else if ((queueDelay ?? 0) >= policy.congestedQueueDelayMs)
    promote("congested", `queue_delay=${queueDelay?.toFixed(1)}ms`);
  else if ((queueDelay ?? 0) >= policy.guardedQueueDelayMs)
    promote("guarded", `queue_delay=${queueDelay?.toFixed(1)}ms`);

  if ((stats?.ptoCountDelta ?? 0) >= policy.severePtoCount)
    promote("severe", `pto=${stats?.ptoCountDelta}`);
  else if ((stats?.ptoCountDelta ?? 0) >= policy.congestedPtoCount)
    promote("congested", `pto=${stats?.ptoCountDelta}`);

  if (observation.pendingObjects >= policy.severePendingObjects)
    promote("severe", `pending=${observation.pendingObjects}`);
  else if (observation.pendingObjects >= policy.congestedPendingObjects)
    promote("congested", `pending=${observation.pendingObjects}`);
  else if (observation.pendingObjects >= policy.guardedPendingObjects)
    promote("guarded", `pending=${observation.pendingObjects}`);

  if (observation.writeP95Ms >= policy.severeWriteP95Ms)
    promote("severe", `write_p95=${observation.writeP95Ms.toFixed(1)}ms`);
  else if (observation.writeP95Ms >= policy.congestedWriteP95Ms)
    promote("congested", `write_p95=${observation.writeP95Ms.toFixed(1)}ms`);
  else if (observation.writeP95Ms >= policy.guardedWriteP95Ms)
    promote("guarded", `write_p95=${observation.writeP95Ms.toFixed(1)}ms`);

  if ((observation.objectAgeMs ?? 0) >= policy.severeObjectAgeMs)
    promote("severe", `object_age=${observation.objectAgeMs?.toFixed(1)}ms`);
  else if ((observation.objectAgeMs ?? 0) >= policy.congestedObjectAgeMs)
    promote("congested", `object_age=${observation.objectAgeMs?.toFixed(1)}ms`);
  else if ((observation.objectAgeMs ?? 0) >= policy.guardedObjectAgeMs)
    promote("guarded", `object_age=${observation.objectAgeMs?.toFixed(1)}ms`);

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

  constructor(private policy: WebMediaRatePolicy = DEFAULT_WEB_MEDIA_RATE_POLICY) {}

  setCongestionPressurePolicy(
    congestion: Pick<
      CongestionPolicy,
      | "guarded_queue_delay_ms"
      | "congested_queue_delay_ms"
      | "severe_queue_delay_ms"
      | "rate_congested_pto_count"
      | "rate_severe_pto_count"
      | "guarded_loss_per_mille"
      | "congested_loss_per_mille"
      | "severe_loss_per_mille"
      | "guarded_pending_objects"
      | "congested_pending_objects"
      | "severe_pending_objects"
      | "guarded_write_p95_ms"
      | "congested_write_p95_ms"
      | "severe_write_p95_ms"
      | "guarded_object_age_ms"
      | "congested_object_age_ms"
      | "severe_object_age_ms"
    >,
  ) {
    this.policy = withCongestionPressurePolicy(this.policy, congestion);
  }

  reset() {
    this.smoothedCapacityBps = undefined;
    this.capacityObservedAt = undefined;
    this.recoveringFromCapacity = false;
    this.targetBitrateBps = undefined;
    this.healthySamples = 0;
  }

  /** Resume healthy probes even if only a remote limit lowered the encoder rate. */
  noteProfileDownshift() {
    this.recoveringFromCapacity = true;
  }

  observe(observation: WebMediaRateObservation): WebMediaRateEstimate {
    const { state, reasons } = classifyPressure(observation, this.policy);
    const stats = observation.stats;
    let capacityBps: number | undefined;
    let confidence: MediaRateConfidence = "low";
    let source: MediaRateSource = "current_bitrate";

    if (stats?.atSendCapacity === true && (stats.estimatedSendRateKbps ?? 0) > 0) {
      capacityBps = stats.estimatedSendRateKbps! * 1_000;
      confidence = stats.measurementSource === "relay_ingress" ? "medium" : "high";
      source =
        stats.measurementSource === "relay_ingress" ? "relay_ingress_goodput" : "quic_estimate";
    } else if (state !== "normal" && (stats?.acknowledgedGoodputKbps ?? 0) > 0) {
      capacityBps = stats!.acknowledgedGoodputKbps! * 1_000;
      confidence = "medium";
      source =
        stats?.measurementSource === "relay_ingress"
          ? "relay_ingress_goodput"
          : "acknowledged_goodput";
    }

    if (capacityBps !== undefined) {
      this.capacityObservedAt = observation.now;
      this.recoveringFromCapacity = true;
      this.smoothedCapacityBps =
        this.smoothedCapacityBps === undefined
          ? capacityBps
          : capacityBps < this.smoothedCapacityBps
            ? capacityBps
            : this.policy.ewmaAlpha * capacityBps +
              (1 - this.policy.ewmaAlpha) * this.smoothedCapacityBps;
    } else if (
      this.capacityObservedAt !== undefined &&
      observation.now - this.capacityObservedAt >= this.policy.capacityValidityMs
    ) {
      this.smoothedCapacityBps = undefined;
      this.capacityObservedAt = undefined;
      reasons.push("capacity_estimate_expired");
    }

    const capacityBudget =
      this.smoothedCapacityBps === undefined
        ? undefined
        : Math.max(
            this.policy.minBitrateBps,
            this.smoothedCapacityBps * this.policy.capacitySafetyMargin -
              this.policy.transportReserveBps,
          );
    let target = this.targetBitrateBps ?? observation.currentBitrateBps;
    const decreaseFactor =
      state === "severe"
        ? this.policy.severeDecreaseFactor
        : state === "congested"
          ? this.policy.congestedDecreaseFactor
          : this.policy.guardedDecreaseFactor;

    if (state !== "normal") {
      this.recoveringFromCapacity = true;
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
        target =
          capacityBudget === undefined
            ? this.recoveringFromCapacity
              ? probe
              : observation.currentBitrateBps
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
      capacityBps:
        this.smoothedCapacityBps === undefined ? undefined : Math.round(this.smoothedCapacityBps),
      state,
      confidence,
      source,
      reasons: reasons.length ? reasons : ["no_congestion_signal"],
    };
  }
}
