import { type BrowserMediaControl, type SessionResponse, type BrowserMediaRole } from "../types";
import { MoqCastClientError } from "../errors";
import { makeMediaTransportOptions } from "../moqt";

import { initializeStandardSession } from "./standard-media";
import type { BrowserWebTransport } from "./browser-webtransport";

/** Owns one WebTransport + MOQT control session for an embeddable client. */
export class BrowserMediaConnection {
  readonly transport: BrowserWebTransport;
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
      throw new MoqCastClientError("configuration", "This browser does not support WebTransport");
    }
    const endpoint = new URL(session.endpoint);
    endpoint.searchParams.set("token", session.token);
    if (role === "subscriber") endpoint.searchParams.set("role", "subscriber");
    this.endpoint = `${endpoint.origin}${endpoint.pathname}`;
    const transportOptions = {
      ...makeMediaTransportOptions(session),
      protocols: ["moqt-23"],
    };
    this.transport = new WebTransport(endpoint.toString(), transportOptions);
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
      if (this.closed) throw new MoqCastClientError("closed", "media connection closed");
      if (this.transport.protocol !== "moqt-23")
        throw new MoqCastClientError(
          "protocol",
          "WebTransport did not select moqt-23; the client cannot fall back",
        );
      this.control = await initializeStandardSession(this.transport);
      void this.monitorStandardControl(this.control);
      void this.control.writer.closed.then(
        () => this.close(),
        () => this.close(),
      );
      return this.control;
    } catch (error) {
      this.transport.close();
      if (error instanceof MoqCastClientError) throw error;
      const detail = error instanceof Error && error.message ? `: ${error.message}` : "";
      throw new MoqCastClientError(
        "network",
        `Could not establish a WebTransport/MOQT connection to ${this.endpoint}${detail}`,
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
    void this.control?.reader.cancel("media connection closed").catch(() => undefined);
    this.control?.writer.releaseLock();
    this.transport.close();
  }
}
