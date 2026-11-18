import {
  makeMetricsSample,
  type DerivedMetrics,
  type MetricsSample,
} from "../observability/metrics";
import type { ClientLogEntry } from "./client-logs";

export type ClientViewState = {
  metricsSample: MetricsSample;
  derived: DerivedMetrics;
  logs: ClientLogEntry[];
};

export function createViewState(): ClientViewState {
  return {
    metricsSample: makeMetricsSample(),
    derived: {
      encodeFps: 0,
      sendKbps: 0,
      receiveKbps: 0,
      decodeFps: 0,
      paintFps: 0,
    },
    logs: [],
  };
}
