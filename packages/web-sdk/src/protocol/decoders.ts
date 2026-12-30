import {
  validateCreateSessionResponse,
  validateRelayStatsResponse,
  validateServerSignalingMessage,
} from "../generated/validators.js";
import { MoqCastClientError } from "../errors";
import type {
  FlatMessage,
  WithoutNull,
  SessionResponse,
  RelayStatsResponse,
  SignalingEvent,
} from "./types";

/** Normalize JSON DTOs only; unknown extension properties are preserved. */
function withoutNull<T>(value: T): WithoutNull<T> {
  if (value === null) return undefined as WithoutNull<T>;
  if (Array.isArray(value)) return value.map(withoutNull) as WithoutNull<T>;
  if (value && typeof value === "object") {
    return Object.fromEntries(
      Object.entries(value)
        .filter(([, child]) => child !== null)
        .map(([key, child]) => [key, withoutNull(child)]),
    ) as WithoutNull<T>;
  }
  return value as WithoutNull<T>;
}

function flatten<Message extends { type: string; payload: object }>(
  message: Message,
): FlatMessage<Message> {
  // The discriminator belongs to the envelope, even if a payload extension is named "type".
  return { ...withoutNull(message.payload), type: message.type } as FlatMessage<Message>;
}

export function parseSessionResponse(value: unknown): SessionResponse {
  if (!validateCreateSessionResponse(value)) {
    throw new MoqCastClientError(
      "protocol",
      "Unsupported session protocol version or response format",
    );
  }
  const session = withoutNull(value);
  return {
    ...session,
    selected: {
      ...session.selected,
      allowed_video_profiles: session.selected.allowed_video_profiles ?? [],
    },
  };
}

export function parseRelayStatsResponse(value: unknown): RelayStatsResponse {
  if (!validateRelayStatsResponse(value)) {
    throw new MoqCastClientError(
      "protocol",
      "unsupported relay stats protocol version or response shape",
    );
  }
  return value;
}

export function parseServerSignalingMessage(value: unknown): SignalingEvent {
  if (!validateServerSignalingMessage(value)) {
    throw new MoqCastClientError("protocol", "Invalid signaling event");
  }
  return flatten(value);
}
