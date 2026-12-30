import { BrowserSignalingConnection } from "../signaling/connection";
import { BrowserMediaConnection } from "../transport/connection";
import {
  type SessionRole,
  type SessionResponse,
  type BrowserMediaRole,
  type BrowserPublisherOptions,
  type BrowserSubscriberOptions,
} from "../types";
import { MoqCastClientError } from "../errors";
import { BrowserPublisher } from "../publisher/publisher";
import { BrowserSubscriber } from "../subscriber/subscriber";
import { mediaDeadline } from "../transport/requests";

export type BrowserSessionClient = {
  connectSignalingSocket(session: SessionResponse): WebSocket;
  closeSession(session: SessionResponse): Promise<Response>;
};

/** Session handle exposed to embeddable Web Client components. */
export class MoqCastBrowserSession {
  private signaling?: BrowserSignalingConnection;
  private media?: BrowserMediaConnection;
  private readonly independentMedia = new Set<BrowserMediaConnection>();
  private closed = false;
  private closePromise?: Promise<Response>;

  constructor(
    readonly client: BrowserSessionClient,
    readonly role: SessionRole,
    readonly session: SessionResponse,
  ) {}

  connectSignaling() {
    if (this.closed) {
      return Promise.reject(new MoqCastClientError("closed", "Session is closed"));
    }
    if (!this.signaling) {
      this.signaling = new BrowserSignalingConnection(
        this.client.connectSignalingSocket(this.session),
        this.session,
      );
    }
    return this.signaling.ready.then(() => this.signaling!);
  }

  get signalingConnection() {
    return this.signaling;
  }

  connectMedia(role: BrowserMediaRole = this.role) {
    if (this.closed) {
      return Promise.reject(new MoqCastClientError("closed", "Session is closed"));
    }
    if (!this.media || this.media.role !== role || this.media.isClosed) {
      this.media?.close();
      this.media = new BrowserMediaConnection(this.session, role);
    }
    return this.media.ready.then(() => this.media!);
  }

  async openPublisher(options: BrowserPublisherOptions = {}) {
    const connection = await this.connectMedia("publisher");
    return new BrowserPublisher(connection, options);
  }

  async openSubscriber(options: BrowserSubscriberOptions = {}) {
    const connection = await this.connectMedia("subscriber");
    return new BrowserSubscriber(connection, options);
  }

  /** Keep live audio independent of video stream backpressure and recovery. */
  async openIndependentPublisher(options: BrowserPublisherOptions = {}) {
    const connection = await this.connectIndependentMedia("publisher");
    try {
      return new BrowserPublisher(connection, options);
    } catch (error) {
      connection.close();
      throw error;
    }
  }

  /** One-track relay sessions need a separate media connection for paired audio. */
  async openIndependentSubscriber(options: BrowserSubscriberOptions = {}) {
    const connection = await this.connectIndependentMedia("subscriber");
    return new BrowserSubscriber(connection, options);
  }

  private async connectIndependentMedia(role: BrowserMediaRole) {
    if (this.closed) throw new MoqCastClientError("closed", "Session is closed");
    const connection = new BrowserMediaConnection(this.session, role);
    this.independentMedia.add(connection);
    void connection.transport.closed.then(
      () => this.independentMedia.delete(connection),
      () => this.independentMedia.delete(connection),
    );
    try {
      await mediaDeadline(connection.ready, () => connection.close());
      if (this.closed) throw new MoqCastClientError("closed", "Session is closed");
      return connection;
    } catch (error) {
      connection.close();
      this.independentMedia.delete(connection);
      throw error;
    }
  }

  get mediaConnection() {
    return this.media;
  }

  async close() {
    if (this.closePromise) return this.closePromise;
    if (this.closed) return;
    this.closed = true;
    this.media?.close();
    this.independentMedia.forEach((connection) => connection.close());
    this.independentMedia.clear();
    this.signaling?.close(1000, "client closed");
    this.closePromise = this.client.closeSession(this.session);
    return this.closePromise;
  }
}
