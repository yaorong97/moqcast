import { MoqCastClientError } from "./errors";
import { type PublishSource } from "./types";

export function trimTrailingSlash(value: string) {
  return value.replace(/\/+$/, "");
}

export function firstConfiguredValue(...values: Array<string | undefined>) {
  for (const value of values) {
    if (value?.trim()) {
      return value.trim();
    }
  }
  throw new MoqCastClientError("configuration", "missing runtime config value");
}

export function isPublishSource(value: unknown): value is PublishSource {
  return value === "camera" || value === "screen";
}
