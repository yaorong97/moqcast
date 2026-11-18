import {
  browserConnectionInfo,
  deriveWebTransportStats,
  readWebTransportStats,
} from "@moqcast/web-sdk";
import type { MediaTransportControllerOptions } from "./types";

type TransportMetricsOptions = Pick<
  MediaTransportControllerOptions,
  "state" | "onStatsUpdated" | "scheduleMetricsRender"
> & {
  connection: () => WebTransport | undefined;
};

/** Samples only the current connection; retired connections cannot overwrite metrics. */
export class TransportMetricsController {
  constructor(private readonly options: TransportMetricsOptions) {}

  async probeSignalingHealth(signalingBaseUrl: string) {
    if (!signalingBaseUrl) {
      return;
    }
    const startedAt = performance.now();
    try {
      const response = await fetch(`${signalingBaseUrl}/healthz`, { cache: "no-store" });
      if (!response.ok) {
        throw new Error(`healthz request failed: ${response.status}`);
      }
      this.options.state().transport.media.networkProbe = {
        at: performance.now(),
        signalingHealthMs: performance.now() - startedAt,
        browser: browserConnectionInfo(),
      };
    } catch {
      this.options.state().transport.media.networkProbe = {
        at: performance.now(),
        browser: browserConnectionInfo(),
      };
    }
    this.options.scheduleMetricsRender();
  }

  updateStats() {
    const state = this.options.state();
    const transport = this.options.connection();
    if (!transport) {
      state.transport.media.stats = undefined;
      state.transport.media.statsSupport = "unknown";
      return;
    }
    const statsRequest = readWebTransportStats(transport);
    if (!statsRequest) {
      state.transport.media.stats = undefined;
      state.transport.media.statsSupport = "unavailable";
      this.options.onStatsUpdated?.();
      this.options.scheduleMetricsRender();
      return;
    }
    void statsRequest.then((snapshot) => {
      if (this.options.connection() !== transport) {
        return;
      }
      const currentState = this.options.state();
      const derived = snapshot
        ? deriveWebTransportStats(snapshot, currentState.transport.media.stats)
        : undefined;
      currentState.transport.media.stats = derived;
      currentState.transport.media.statsSupport = derived ? "available" : "unavailable";
      this.options.onStatsUpdated?.(derived);
      this.options.scheduleMetricsRender();
    });
  }
}
