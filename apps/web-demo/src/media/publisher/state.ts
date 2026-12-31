import type {
  EncodedObjectHeader,
  ObjectPriority,
  WebMediaRateControlMode,
  WebMediaRateEstimate,
} from "@moqcast/web-sdk";
import type { ConnectionConfig } from "../../app/client-config";
import type { VideoDeltaTransportMode, VideoProfile, VideoProfileId } from "../video-profiles";
import type { CongestionState, DropReason } from "../publisher-congestion-policy";

export type PendingMediaSend = {
  header: EncodedObjectHeader;
  payload: Uint8Array;
  priority: ObjectPriority;
  createdAt: number;
};

export type ClientPublisherSendState = {
  sent: {
    objects: number;
    bytes: number;
  };
  drops: {
    objects: number;
    videoDeltaObjects: number;
    reasons: Record<DropReason, number>;
  };
  pending: {
    objects: number;
    bytes: number;
    maxObjects: number;
  };
  write: {
    videoStartedAt?: number;
    lastSlowVideoWriteAt?: number;
    lastMs?: number;
    p50Ms: number;
    p95Ms: number;
    maxMs: number;
  };
};

export type ClientAdaptationState = {
  congestion: {
    current: CongestionState;
    since: number;
    transitionCount: number;
    lastTransitionFrom?: CongestionState;
    lastTransitionTo?: CongestionState;
    lastTransitionAt?: number;
    lastTransitionDwellMs?: number;
    candidateState?: CongestionState;
    candidateSince: number;
    lastObjectAgeMs?: number;
    maxObjectAgeMs: number;
    lastSummaryAt?: number;
  };
  profile: {
    current: VideoProfileId;
    initial: VideoProfileId;
    remote?: { state: CongestionState; expires: number };
    probe?: { previousTier: number; expires: number };
    retryLimit?: { tier: number; expires: number };
    useConfiguredSettings: boolean;
    negotiatedInitial?: VideoProfile;
    since: number;
    transitionCount: number;
    lastTransitionFrom?: VideoProfileId;
    lastTransitionTo?: VideoProfileId;
    lastTransitionReason?: "downgrade" | "upgrade" | "initial";
    lastTransitionAt?: number;
    lastTransitionDwellMs?: number;
    lastChangeDrops: number;
    lastChangePlaybackGaps: number;
    lastChangeRemoteAdaptations: number;
  };
  recovery: {
    recoveringFromStall: boolean;
    consecutiveUpgrades: number;
    healthySince?: number;
    healthyScore: number;
  };
  rateControl: {
    mode: WebMediaRateControlMode;
    estimate?: WebMediaRateEstimate;
  };
  video: {
    forceNextKeyframe: boolean;
    dropDeltasUntilKeyframe: boolean;
    decodeGapCount: number;
    decodeMaxGapMs: number;
    continuousPlaybackGapThresholdMs: number;
    deltaTransportMode: VideoDeltaTransportMode;
  };
};

export function createPublisherSendState(): ClientPublisherSendState {
  return {
    sent: {
      objects: 0,
      bytes: 0,
    },
    drops: {
      objects: 0,
      videoDeltaObjects: 0,
      reasons: {
        writer_missing: 0,
        pending_limit: 0,
        object_age: 0,
        writer_slow: 0,
        severe_congestion: 0,
        dependency: 0,
        encoder_queue: 0,
        decoder_queue: 0,
      },
    },
    pending: {
      objects: 0,
      bytes: 0,
      maxObjects: 0,
    },
    write: {
      p50Ms: 0,
      p95Ms: 0,
      maxMs: 0,
    },
  };
}

export function createPublisherAdaptationState(
  config: Pick<ConnectionConfig, "videoProfile" | "videoDeltaTransportMode" | "rateControlMode">,
  now: number,
): ClientAdaptationState {
  return {
    congestion: {
      current: "normal",
      since: now,
      transitionCount: 0,
      candidateSince: now,
      maxObjectAgeMs: 0,
    },
    profile: {
      current: config.videoProfile,
      initial: config.videoProfile,
      useConfiguredSettings: true,
      since: now,
      transitionCount: 0,
      lastChangeDrops: 0,
      lastChangePlaybackGaps: 0,
      lastChangeRemoteAdaptations: 0,
    },
    recovery: {
      healthyScore: 0,
      consecutiveUpgrades: 0,
      recoveringFromStall: false,
    },
    rateControl: {
      mode: config.rateControlMode ?? "shadow",
    },
    video: {
      forceNextKeyframe: false,
      dropDeltasUntilKeyframe: false,
      deltaTransportMode: config.videoDeltaTransportMode,
      decodeGapCount: 0,
      decodeMaxGapMs: 0,
      continuousPlaybackGapThresholdMs: 500,
    },
  };
}
