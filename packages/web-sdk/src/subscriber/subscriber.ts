import {
  type DecodedMoqtObject,
  encodeRequest,
  readSubscribeOk,
  requestJoiningFetch,
  decodeMoqtObjectDatagram,
  readVarint,
  decodeMoqtFetchObjectPrefix,
  decodeMoqtSubgroupPrefix,
} from "../moqt";
import type { BrowserMediaConnection } from "../transport/connection";
import {
  type BrowserSubscriberOptions,
  type BrowserSubscriberState,
} from "../types";
import { mediaDeadline, nextRequestId } from "../transport/requests";
import { MoqCastClientError } from "../errors";
import { MOQ_SUBSCRIBE, MOQ_FETCH_HEADER } from "../media-protocol";

/** MOQT subscriber API with a single object callback for stream/datagram delivery. */
export class BrowserSubscriber {
  private requestId = 0;
  private alias?: number;
  private stopped = false;
  private subscribedTrack?: string;
  private readonly onObject?: (object: DecodedMoqtObject) => void;
  private readonly onError?: (error: unknown) => void;

  constructor(
    readonly connection: BrowserMediaConnection,
    options: BrowserSubscriberOptions = {},
  ) {
    this.onObject = options.onObject;
    this.onError = options.onError;
  }

  subscribeTrack(track: string) {
    return mediaDeadline(this.subscribeTrackRequest(track), () =>
      this.connection.close(),
    );
  }

  private async subscribeTrackRequest(track: string) {
    if (this.stopped)
      throw new MoqCastClientError("closed", "subscriber 已关闭");
    const subscribeRequestId = nextRequestId(this.requestId);
    const request = await this.connection.transport.createBidirectionalStream();
    const writer = request.writable.getWriter();
    await writer.write(
      encodeRequest(
        MOQ_SUBSCRIBE,
        subscribeRequestId,
        this.connection.session.namespace,
        track,
      ),
    );
    this.requestId += 2;
    await writer.close();
    this.alias = await readSubscribeOk(request.readable);
    this.subscribedTrack = track;
    this.startReaders();
    return this.alias;
  }

  get subscribeRequestId() {
    return this.requestId - 2;
  }

  get track() {
    return this.subscribedTrack;
  }

  get state(): BrowserSubscriberState {
    return this.stopped
      ? "closed"
      : this.alias === undefined
        ? "idle"
        : "subscribed";
  }

  async fetchJoining(joiningRequestId = this.subscribeRequestId) {
    if (joiningRequestId < 0) {
      throw new MoqCastClientError(
        "protocol",
        "缺少有效的 SUBSCRIBE request ID",
      );
    }
    await requestJoiningFetch(
      this.connection.transport,
      nextRequestId(this.requestId),
      joiningRequestId,
    );
    this.requestId += 2;
  }

  private startReaders() {
    const transport = this.connection.transport;
    const datagrams = transport.datagrams.readable.getReader();
    void (async () => {
      try {
        while (!this.stopped) {
          const { done, value } = await datagrams.read();
          if (done) break;
          const object = decodeMoqtObjectDatagram(new Uint8Array(value));
          if (object.trackAlias === this.alias) this.onObject?.(object);
        }
      } catch (error) {
        this.onError?.(error);
      } finally {
        datagrams.releaseLock();
      }
    })();
    const streams = transport.incomingUnidirectionalStreams.getReader();
    void (async () => {
      try {
        while (!this.stopped) {
          const { done, value } = await streams.read();
          if (done) break;
          void this.readStream(value).catch((error: unknown) => {
            // Relay cancels obsolete GOPs with 0x4d43. Some browser/relay
            // combinations expose that reset as code 0 instead. Both terminate
            // only this stream; sequence-gap recovery protects the decoder.
            const reset = error as {
              source?: string;
              streamErrorCode?: number;
            } | null;
            if (
              reset?.source === "stream" &&
              (reset.streamErrorCode === 0x4d43 || reset.streamErrorCode === 0)
            )
              return;
            if (!this.stopped) this.onError?.(error);
          });
        }
      } catch (error) {
        this.onError?.(error);
      } finally {
        streams.releaseLock();
      }
    })();
  }

  private async readStream(stream: ReadableStream<Uint8Array>) {
    const reader = stream.getReader();
    let buffer = new Uint8Array(0);
    let fetchHeaderConsumed = false;
    try {
      while (!this.stopped) {
        const { done, value } = await reader.read();
        if (done) break;
        const next = new Uint8Array(buffer.byteLength + value.byteLength);
        next.set(buffer);
        next.set(value, buffer.byteLength);
        buffer = next;
        if (
          !fetchHeaderConsumed &&
          buffer.byteLength &&
          buffer[0] === MOQ_FETCH_HEADER
        ) {
          try {
            const header = readVarint(buffer, 0);
            const request = readVarint(buffer, header.offset);
            buffer = buffer.slice(request.offset);
            fetchHeaderConsumed = true;
          } catch {
            continue;
          }
        }
        while (buffer.byteLength) {
          let decoded;
          try {
            decoded = fetchHeaderConsumed
              ? decodeMoqtFetchObjectPrefix(buffer)
              : decodeMoqtSubgroupPrefix(buffer);
            buffer = buffer.slice(decoded.consumed);
          } catch {
            break;
          }
          if (
            decoded.object.trackAlias === undefined ||
            decoded.object.trackAlias === this.alias
          ) {
            this.onObject?.(decoded.object);
          }
        }
      }
    } finally {
      reader.releaseLock();
    }
  }

  close() {
    this.stopped = true;
    this.connection.close();
  }
}
