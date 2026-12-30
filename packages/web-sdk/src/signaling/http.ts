import { type SessionResponse } from "../types";
import { MoqCastClientError } from "../errors";

export function signalingWebSocketUrl(baseUrl: string) {
  const url = new URL("/v1/ws", baseUrl);
  url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
  return url.toString();
}

export function signalingWebSocketSessionUrl(
  baseUrl: string,
  session?: Pick<SessionResponse, "session_id" | "signaling_ticket">,
) {
  const url = new URL(baseUrl);
  if (session?.session_id) {
    url.searchParams.set("session_id", session.session_id);
  }
  if (session?.signaling_ticket) {
    url.searchParams.set("ticket", session.signaling_ticket);
  }
  return url.toString();
}

export function signalingFetchFailureHint(url: string, pageLocation: Location = window.location) {
  const target = new URL(url, pageLocation.href);
  const hints = [`Page origin=${pageLocation.origin}`];
  if (pageLocation.protocol === "https:" && target.protocol === "http:") {
    hints.push("Use HTTPS and WSS signaling endpoints on an HTTPS page");
  }
  hints.push("Check that the signaling service is running and reachable through the /v1/ proxy");
  return hints.join(". ");
}

export async function fetchSignaling(url: string, init: RequestInit, label: string) {
  try {
    return await fetch(url, init);
  } catch (error) {
    throw new MoqCastClientError(
      "network",
      `${label} failed: ${String(error)}. URL=${url}. ${signalingFetchFailureHint(url)}`,
      { cause: error },
    );
  }
}
