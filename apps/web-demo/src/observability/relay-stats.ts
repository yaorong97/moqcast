import { parseRelayStatsResponse, type RelayStatsResponse } from "@moqcast/web-sdk";

export type ClientRelayStatsState = {
  snapshot?: RelayStatsResponse;
  error?: string;
};

export function createRelayStatsState(): ClientRelayStatsState {
  return {};
}

type RelayStatsOptions = {
  state: () => ClientRelayStatsState;
  url: () => string;
  render: () => void;
  onStatsUpdated?: (stats: RelayStatsResponse) => void;
};

/** Owns Relay observation data; it does not create or modify signaling sessions. */
export class RelayStatsController {
  constructor(private readonly options: RelayStatsOptions) {}

  async fetch() {
    const state = this.options.state();
    const relayStatsUrl = this.options.url();
    if (!relayStatsUrl) {
      state.snapshot = undefined;
      state.error = undefined;
      this.options.render();
      return;
    }
    try {
      const response = await fetch(relayStatsUrl, { cache: "no-store" });
      if (!response.ok) {
        throw new Error(`stats request failed: ${response.status}`);
      }
      const raw = (await response.json()) as unknown;
      const stats = parseRelayStatsResponse(raw);
      state.snapshot = stats;
      state.error = undefined;
      this.options.onStatsUpdated?.(stats);
    } catch (error) {
      state.error = String(error);
    }
    this.options.render();
  }
}
