import type { SessionResponse } from "@moqcast/web-sdk";
import type { ClientState } from "../app/client-lifecycle";

export type SessionRole = "publisher" | "subscriber";

export type ClientSessionState = {
  clientState: ClientState;
  role?: SessionRole;
  response?: SessionResponse;
};

export function createSessionState(): ClientSessionState {
  return {
    clientState: "idle",
  };
}
