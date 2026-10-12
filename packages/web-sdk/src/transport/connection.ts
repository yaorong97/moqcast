import {
  type BrowserMediaControl,
  type SessionResponse,
  type BrowserMediaRole,
  type BrowserMediaConnectionOptions,
  type BrowserTransportProfile,
} from "../types";
import { MoqCastClientError } from "../errors";
import { makeMediaTransportOptions } from "../moqt";

import { initializeStandardSession } from "./standard-media";

/** Owns one WebTransport + MOQT control session for an embeddable client. */
export class BrowserMediaConnection {
  readonly transport: WebTransport;
  readonly transportProfile: BrowserTransportProfile;
  readonly ready: Promise<BrowserMediaControl>;
  /** Sanitized endpoint suitable for diagnostics; it deliberately excludes the session token. */
  readonly endpoint: string;
  private control?: BrowserMediaControl;
  private closed = false;

  constructor(
    readonly session: SessionResponse,
    readonly role: BrowserMediaRole,
    options: BrowserMediaConnectionOptions = {},
  ) {
    this.transportProfile = "standard";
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
    this.transport = new WebTransport(endpoint.toString(), {
      ...makeMediaTransportOptions(session),
      protocols: ["moqt-18"],
    });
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
      if (this.closed)
        throw new MoqCastClientError("closed", "media connection closed");
      if ((this.transport as WebTransport & { readonly protocol?: string }).protocol !== "moqt-18")
        throw new MoqCastClientError(
          "protocol",
          "WebTransport did not select moqt-18; standard profile cannot fall back",
        );
      this.control = await initializeStandardSession(this.transport);
      void this.monitorStandardControl(this.control);
      void this.control.writer.closed.then(() => this.close(), () => this.close());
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

  /** This restricted endpoint has no supported post-SETUP session messages.
   * Loss/reset of either control half must close the session, not orphan media. */
  private async monitorStandardControl(control: BrowserMediaControl) {
    try {
      while (!this.closed) {
        const result = await control.reader.read();
        if (result.done || result.value.length) {
          this.close();
          return;
        }
      }
    } catch {
      this.close();
    } finally {
      control.reader.releaseLock();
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
    void this.control?.reader
        .cancel("media connection closed")
        .catch(() => undefined);
    this.control?.writer.releaseLock();
    this.transport.close();
  }
}
