export type ClientState =
  | "idle"
  | "signaling"
  | "connecting_media"
  | "publishing"
  | "subscribing"
  | "reconnecting"
  | "failed"
  | "closed";

const CLIENT_STATE_TRANSITIONS: Record<ClientState, readonly ClientState[]> = {
  idle: ["idle", "signaling", "connecting_media", "failed", "closed"],
  signaling: ["signaling", "connecting_media", "failed", "closed", "idle"],
  connecting_media: [
    "connecting_media",
    "publishing",
    "subscribing",
    "reconnecting",
    "failed",
    "closed",
  ],
  publishing: ["publishing", "connecting_media", "reconnecting", "failed", "closed", "idle"],
  subscribing: ["subscribing", "reconnecting", "failed", "closed", "idle"],
  reconnecting: ["reconnecting", "connecting_media", "subscribing", "failed", "closed", "idle"],
  failed: ["failed", "idle", "signaling", "closed"],
  closed: ["closed", "idle", "signaling"],
};

export type ClientStateOwner = {
  session: { clientState: ClientState };
};

/** Keep lifecycle writes in one place while allowing teardown races to finish. */
export function setClientState(state: ClientStateOwner, next: ClientState) {
  const previous = state.session.clientState;
  if (!CLIENT_STATE_TRANSITIONS[previous].includes(next)) {
    console.warn(`[moqcast] unexpected client state transition: ${previous} -> ${next}`);
  }
  state.session.clientState = next;
}
