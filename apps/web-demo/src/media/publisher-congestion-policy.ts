import type {
  CongestionPolicy,
  ObjectPriority,
  PayloadKind,
  WebTransportStatsSnapshot,
} from "@moqcast/web-sdk";
import {
  defaultVideoProfileId,
  VIDEO_PROFILES,
  videoProfileIndex,
  type VideoDeltaTransportMode,
  type VideoProfileId,
} from "./video-profiles";

export type CongestionState = "normal" | "guarded" | "congested" | "severe";
export type CongestionRank = 0 | 1 | 2 | 3;
export type DropReason =
  | "writer_missing"
  | "pending_limit"
  | "object_age"
  | "writer_slow"
  | "severe_congestion"
  | "dependency"
  | "encoder_queue"
  | "decoder_queue";

export type SenderControllerInput = {
  priority: ObjectPriority;
  payloadKind: PayloadKind;
  payloadBytes: number;
  maxDatagramSize: number;
  objectAgeMs: number;
};

export type SenderControllerDecision = {
  dropReason?: DropReason;
  preferDatagram: boolean;
  fallbackToStream: boolean;
  profileTarget: VideoProfileId;
};

export type CongestionMeasurements = {
  transport?: WebTransportStatsSnapshot;
  writeP95Ms: number;
  pendingObjects: number;
  lastObjectAgeMs?: number;
};

export function congestionLabel(value: CongestionState) {
  switch (value) {
    case "normal":
      return "Normal";
    case "guarded":
      return "Guarded";
    case "congested":
      return "Congested";
    case "severe":
      return "Severe";
  }
}

export function congestionRank(value: CongestionState): CongestionRank {
  switch (value) {
    case "normal":
      return 0;
    case "guarded":
      return 1;
    case "congested":
      return 2;
    case "severe":
      return 3;
  }
}

export function congestionAction(policy: CongestionPolicy, state: CongestionState) {
  switch (state) {
    case "normal":
      return { videoDeltaMaxAgeMs: policy.normal_delta_max_age_ms, profileDownshiftSteps: 0 };
    case "guarded":
      return {
        videoDeltaMaxAgeMs: policy.guarded_delta_max_age_ms,
        profileDownshiftSteps: policy.guarded_video_profile_downshift_steps,
      };
    case "congested":
      return {
        videoDeltaMaxAgeMs: policy.congested_delta_max_age_ms,
        profileDownshiftSteps: policy.congested_video_profile_downshift_steps,
      };
    case "severe":
      return {
        videoDeltaMaxAgeMs: policy.severe_delta_max_age_ms,
        profileDownshiftSteps: policy.severe_video_profile_downshift_steps,
      };
  }
}

export function pendingLimitForState(policy: CongestionPolicy, state: CongestionState) {
  switch (state) {
    case "normal":
      return policy.max_pending_objects;
    case "guarded":
      return policy.guarded_pending_limit;
    case "congested":
      return policy.congested_pending_limit;
    case "severe":
      return policy.severe_pending_limit;
  }
}

export function calculateCongestionState(
  measurements: CongestionMeasurements,
  policy: CongestionPolicy,
): CongestionState {
  const transport = measurements.transport;
  const packetLossPerMille =
    transport?.packetLossPerMille ??
    (transport?.packetsSentDelta && transport.packetsLostDelta !== undefined
      ? Math.min(
          1000,
          Math.round((transport.packetsLostDelta / Math.max(1, transport.packetsSentDelta)) * 1000),
        )
      : undefined);
  if (
    (transport?.queueDelayMs ?? 0) >= 200 ||
    (packetLossPerMille ?? 0) >= policy.severe_loss_per_mille ||
    (transport?.ptoCountDelta ?? 0) >= policy.severe_pto_count ||
    measurements.writeP95Ms >= policy.severe_write_p95_ms ||
    measurements.pendingObjects >= policy.severe_pending_objects ||
    (measurements.lastObjectAgeMs ?? 0) >= policy.severe_object_age_ms
  ) {
    return "severe";
  }
  if (
    (transport?.queueDelayMs ?? 0) >= 100 ||
    (packetLossPerMille ?? 0) >= policy.congested_loss_per_mille ||
    measurements.writeP95Ms >= policy.congested_write_p95_ms ||
    measurements.pendingObjects >= policy.congested_pending_objects ||
    (measurements.lastObjectAgeMs ?? 0) >= policy.congested_object_age_ms
  ) {
    return "congested";
  }
  if (
    (transport?.queueDelayMs ?? 0) >= 50 ||
    (packetLossPerMille ?? 0) >= policy.guarded_loss_per_mille ||
    measurements.writeP95Ms >= policy.guarded_write_p95_ms ||
    measurements.pendingObjects >= policy.guarded_pending_objects ||
    (measurements.lastObjectAgeMs ?? 0) >= policy.guarded_object_age_ms
  ) {
    return "guarded";
  }
  return "normal";
}

export function desiredVideoProfile(
  congestionState: CongestionState,
  transport: WebTransportStatsSnapshot | undefined,
  policy: CongestionPolicy,
): VideoProfileId {
  const nominalIndex = videoProfileIndex(defaultVideoProfileId());
  let targetIndex = Math.min(
    VIDEO_PROFILES.length - 1,
    nominalIndex + congestionAction(policy, congestionState).profileDownshiftSteps,
  );
  // An application-limited send rate is not a measurement of link capacity.
  const sendRateKbps =
    transport?.atSendCapacity === false ? undefined : transport?.estimatedSendRateKbps;
  if (sendRateKbps !== undefined && sendRateKbps > 0) {
    const capacityKbps = sendRateKbps * (policy.send_rate_safety_margin_per_mille / 1000);
    const capacityIndex = VIDEO_PROFILES.findIndex(
      (profile) => profile.bitrateBps / 1000 <= capacityKbps,
    );
    targetIndex = Math.max(
      targetIndex,
      capacityIndex < 0 ? VIDEO_PROFILES.length - 1 : capacityIndex,
    );
  }
  return VIDEO_PROFILES[targetIndex]?.id ?? defaultVideoProfileId();
}

export function senderControllerDecision(
  input: SenderControllerInput,
  state: {
    congestion: CongestionState;
    pendingObjects: number;
    deltaTransportMode: VideoDeltaTransportMode;
    profileTarget: VideoProfileId;
  },
  policy: CongestionPolicy,
): SenderControllerDecision {
  let dropReason: DropReason | undefined;
  if (input.priority === "video_delta") {
    const maxAge = congestionAction(policy, state.congestion).videoDeltaMaxAgeMs;
    if (maxAge !== undefined && input.objectAgeMs >= maxAge) {
      dropReason = "object_age";
    } else if (
      state.pendingObjects >=
      Math.min(pendingLimitForState(policy, state.congestion), policy.max_pending_objects - 1)
    ) {
      dropReason = "pending_limit";
    }
  } else if (
    state.pendingObjects >=
    policy.max_pending_objects - (input.priority === "audio" ? 0 : 1)
  ) {
    dropReason = "pending_limit";
  }
  const preferDatagram =
    input.payloadKind === "encoded_audio_batch" ||
    (input.priority === "video_delta" && state.deltaTransportMode === "datagram_first");
  return {
    dropReason,
    preferDatagram,
    fallbackToStream: preferDatagram && input.payloadBytes > input.maxDatagramSize,
    profileTarget: state.profileTarget,
  };
}

export function percentile(values: readonly number[], quantile: number) {
  if (!values.length) return 0;
  const sorted = [...values].sort((left, right) => left - right);
  const index = Math.min(sorted.length - 1, Math.ceil(sorted.length * quantile) - 1);
  return sorted[index];
}
