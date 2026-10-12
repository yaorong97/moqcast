import {
  BrowserSignalingConnection,
  type SessionResponse,
  type SignalingEvent,
} from "@moqcast/web-sdk";

type SignalingChannelHandlers<T extends string> = {
  onOpen: () => void;
  onEvent: (event: SignalingEvent<T>, raw: string) => void;
  onClose: () => void;
  onError: () => void;
};

/** Keeps the demo on the SDK's typed signaling lifecycle instead of raw socket listeners. */
export class SignalingChannel<T extends string = string> {
  private connection?: BrowserSignalingConnection;

  connect(
    session: SessionResponse,
    createSocket: (session: SessionResponse) => WebSocket,
    handlers: SignalingChannelHandlers<T>,
  ) {
    this.close();
    const connection = new BrowserSignalingConnection(createSocket(session), session);
    this.connection = connection;
    connection.ready
      .then(() => connection.snapshotReady)
      .then(handlers.onOpen)
      .catch(() => undefined);
    connection.onEvent((event, raw) => handlers.onEvent(event as SignalingEvent<T>, raw));
    connection.onClose(handlers.onClose);
    connection.onError(handlers.onError);
  }

  send(event: unknown) {
    if (!this.connection || this.connection.socket.readyState !== WebSocket.OPEN) return false;
    this.connection.send(event);
    return true;
  }

  get isOpen() {
    return this.connection?.socket.readyState === WebSocket.OPEN;
  }

  close(code?: number, reason?: string) {
    this.connection?.close(code, reason);
    this.connection = undefined;
  }
}
