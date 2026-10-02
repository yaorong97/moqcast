import {
  type BrowserMediaControl,
  type SessionResponse,
  type BrowserMediaRole,
} from "../types";
import { MoqCastClientError } from "../errors";
import { makeMediaTransportOptions, initializeMoqtSession } from "../moqt";

/** Owns one WebTransport + MOQT control session for an embeddable client. */
export class BrowserMediaConnection {
  readonly transport: WebTransport;
  readonly ready: Promise<BrowserMediaControl>;
  /** Sanitized endpoint suitable for diagnostics; it deliberately excludes the session token. */
  readonly endpoint: string;
  private control?: BrowserMediaControl;
  private closed = false;

  constructor(
    readonly session: SessionResponse,
    readonly role: BrowserMediaRole,
  ) {
    if (!("WebTransport" in window)) {
      throw new MoqCastClientError(
        "configuration",
        "当前浏览器缺少 WebTransport",
      );
    }
    const endpoint = new URL(session.endpoint);
    endpoint.searchParams.set("token", session.token);
    if (role === "subscriber") endpoint.searchParams.set("role", "subscriber");
    this.endpoint = `${endpoint.origin}${endpoint.pathname}`;
    this.transport = new WebTransport(
      endpoint.toString(),
      makeMediaTransportOptions(session),
    );
    this.ready = this.connect();
    void this.transport.closed.then(
      () => {
        this.closed = true;
      },
      () => {
        this.closed = true;
      },
    );
  }

  private async connect() {
    try {
      await this.transport.ready;
      this.control = await initializeMoqtSession(this.transport);
      return this.control;
    } catch (error) {
      this.transport.close();
      if (error instanceof MoqCastClientError) throw error;
      const detail =
        error instanceof Error && error.message ? `：${error.message}` : "";
      throw new MoqCastClientError(
        "network",
        `建立媒体 WebTransport/MOQT 连接失败（${this.endpoint}）${detail}`,
        {
          cause: error,
        },
      );
    }
  }

  get controlStreams() {
    return this.control;
  }

  get isClosed() {
    return this.closed;
  }

  close() {
    if (this.closed) return;
    this.closed = true;
    this.control?.reader.releaseLock();
    this.control?.writer.releaseLock();
    this.transport.close();
  }
}
