import { type SignalingEventHandler, type SessionResponse } from "../types";
import { MoqCastClientError } from "../errors";
import { parseServerSignalingMessage } from "../protocol/decoders";
import { PROTOCOL_SCHEMA_VERSION } from "../generated/defaults";

/** A small, lifecycle-aware WebSocket wrapper suitable for UI components. */
export class BrowserSignalingConnection {
  private readonly eventHandlers = new Set<SignalingEventHandler>();
  private readonly closeHandlers = new Set<(event: CloseEvent) => void>();
  private readonly errorHandlers = new Set<(event: Event) => void>();
  private settled = false;
  private snapshotSettled = false;

  readonly ready: Promise<void>;
  /** Resolves after the initial room snapshot has been received. */
  readonly snapshotReady: Promise<void>;

  constructor(
    readonly socket: WebSocket,
    readonly session: SessionResponse,
  ) {
    let resolveSnapshot!: () => void;
    let rejectSnapshot!: (error: unknown) => void;
    this.snapshotReady = new Promise<void>((resolve, reject) => {
      resolveSnapshot = resolve;
      rejectSnapshot = reject;
    });
    // A caller may close before `ready` settles; keep that rejection observed
    // while preserving the rejecting promise for callers that await it.
    void this.snapshotReady.catch(() => undefined);
    this.ready = new Promise<void>((resolve, reject) => {
      socket.addEventListener("open", () => {
        this.settled = true;
        resolve();
      });
      socket.addEventListener("error", (event) => {
        if (!this.settled) {
          this.settled = true;
          reject(
            new MoqCastClientError("network", "Could not connect to the signaling WebSocket", {
              cause: event,
            }),
          );
        }
        if (!this.snapshotSettled) {
          this.snapshotSettled = true;
          rejectSnapshot(
            new MoqCastClientError("network", "Could not receive the catalog snapshot", {
              cause: event,
            }),
          );
        }
        for (const handler of this.errorHandlers) handler(event);
      });
      socket.addEventListener("message", (event) => {
        if (typeof event.data !== "string") return;
        try {
          const raw = JSON.parse(event.data) as unknown;
          const message = parseServerSignalingMessage(raw);
          for (const handler of this.eventHandlers) handler(message, event.data);
          if (message.type === "room.snapshot" && !this.snapshotSettled) {
            this.snapshotSettled = true;
            resolveSnapshot();
          }
        } catch (error) {
          for (const handler of this.errorHandlers) {
            handler(
              new ErrorEvent("error", {
                error: new MoqCastClientError("protocol", "Invalid signaling event", {
                  cause: error,
                }),
              }),
            );
          }
        }
      });
      socket.addEventListener("close", (event) => {
        if (!this.settled) {
          this.settled = true;
          reject(
            new MoqCastClientError(
              "closed",
              `Signaling WebSocket closed before connecting (code=${event.code})`,
            ),
          );
        }
        if (!this.snapshotSettled) {
          this.snapshotSettled = true;
          rejectSnapshot(
            new MoqCastClientError(
              "closed",
              `Signaling WebSocket closed before receiving the catalog snapshot (code=${event.code})`,
            ),
          );
        }
        for (const handler of this.closeHandlers) handler(event);
      });
    });
  }

  onEvent(handler: SignalingEventHandler) {
    this.eventHandlers.add(handler);
    return () => this.eventHandlers.delete(handler);
  }

  onClose(handler: (event: CloseEvent) => void) {
    this.closeHandlers.add(handler);
    return () => this.closeHandlers.delete(handler);
  }

  onError(handler: (event: Event) => void) {
    this.errorHandlers.add(handler);
    return () => this.errorHandlers.delete(handler);
  }

  send(event: unknown) {
    if (this.socket.readyState !== WebSocket.OPEN) {
      throw new MoqCastClientError("closed", "Signaling WebSocket is not connected");
    }
    const record = event && typeof event === "object" ? (event as Record<string, unknown>) : {};
    const { type, ...payload } = record;
    this.socket.send(
      JSON.stringify({
        schema_version: PROTOCOL_SCHEMA_VERSION,
        type,
        payload,
      }),
    );
  }

  close(code?: number, reason?: string) {
    this.socket.close(code, reason);
  }
}
