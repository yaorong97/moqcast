import {
  type SignalingEventHandler,
  type SessionResponse,
} from "../types";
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
            new MoqCastClientError("network", "信令 WebSocket 连接失败", {
              cause: event,
            }),
          );
        }
        if (!this.snapshotSettled) {
          this.snapshotSettled = true;
          rejectSnapshot(
            new MoqCastClientError("network", "信令目录快照接收失败", {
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
                error: new MoqCastClientError("protocol", "无效的信令事件", {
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
              `信令 WebSocket 在连接建立前关闭（code=${event.code}）`,
            ),
          );
        }
        if (!this.snapshotSettled) {
          this.snapshotSettled = true;
          rejectSnapshot(
            new MoqCastClientError(
              "closed",
              `信令 WebSocket 在目录快照到达前关闭（code=${event.code}）`,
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
      throw new MoqCastClientError("closed", "信令 WebSocket 尚未连接");
    }
    const record =
      event && typeof event === "object"
        ? (event as Record<string, unknown>)
        : {};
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
