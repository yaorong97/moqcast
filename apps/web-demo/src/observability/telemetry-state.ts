import type { CongestionState } from "../media/publisher-congestion-policy";

export type ClientTelemetryState = {
  keyframe: {
    sent: number;
    received: number;
    lastRequestAt?: number;
  };
  qoe: {
    reportsSent: number;
    adaptationRequestsReceived: number;
    lastReportAt?: number;
  };
  publisher: {
    reportsSent: number;
    lastReportAt?: number;
  };
  audioJitter: {
    lastReportedUnderflowFrames: number;
    lastReportedDroppedFrames: number;
  };
  remote: {
    lastAdaptationAt?: number;
    congestionState?: CongestionState;
    congestionReason?: string;
    congestionSource?: string;
  };
};

export function createQoeTelemetryState(): ClientTelemetryState {
  return {
    keyframe: {
      sent: 0,
      received: 0,
    },
    qoe: {
      reportsSent: 0,
      adaptationRequestsReceived: 0,
    },
    publisher: {
      reportsSent: 0,
    },
    audioJitter: {
      lastReportedUnderflowFrames: 0,
      lastReportedDroppedFrames: 0,
    },
    remote: {},
  };
}
