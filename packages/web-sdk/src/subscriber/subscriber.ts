import {
  type DecodedMoqtObject,
  encodeRequest,
  readSubscribeOk,
  requestJoiningFetch,
  decodeMoqtObjectDatagram,
  decodeMoqtFetchStream,
  decodeMoqtSubgroup,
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
  private subscriptionId = -1;
  private readersStarted = false;
  private readonly readers = new Set<ReadableStreamDefaultReader<Uint8Array>>();
  private streamsReader?: ReadableStreamDefaultReader<
    ReadableStream<Uint8Array>
  >;
  private readonly streamTasks = new Set<Promise<void>>();
  private readonly maxStreamReaders = 32;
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
    return mediaDeadline(this.subscribeTrackRequest(track), () => this.close());
  }

  private async subscribeTrackRequest(track: string) {
    if (this.stopped)
      throw new MoqCastClientError("closed", "subscriber 已关闭");
    const subscribeRequestId = nextRequestId(this.requestId);
    this.requestId += 2;
    const request = await this.connection.transport.createBidirectionalStream();
    const writer = request.writable.getWriter();
    try {
      if (this.stopped)
        throw new MoqCastClientError("closed", "subscriber 已关闭");
      await writer.write(
        encodeRequest(
          MOQ_SUBSCRIBE,
          subscribeRequestId,
          this.connection.session.namespace,
          track,
        ),
      );
      await writer.close();
    } catch (error) {
      void writer.abort(error).catch(() => undefined);
      throw error;
    } finally {
      writer.releaseLock();
    }
    const alias = await readSubscribeOk(request.readable);
    if (this.stopped)
      throw new MoqCastClientError("closed", "subscriber 已关闭");
    this.alias = alias;
    this.subscriptionId = subscribeRequestId;
    this.subscribedTrack = track;
    this.startReaders();
    return this.alias;
  }

  get subscribeRequestId() {
    return this.subscriptionId;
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
    if (this.stopped)
      throw new MoqCastClientError("closed", "subscriber 已关闭");
    if (joiningRequestId < 0) {
      throw new MoqCastClientError(
        "protocol",
        "缺少有效的 SUBSCRIBE request ID",
      );
    }
    const fetchRequestId = nextRequestId(this.requestId);
    this.requestId += 2;
    await requestJoiningFetch(
      this.connection.transport,
      fetchRequestId,
      joiningRequestId,
    );
  }

  private startReaders() {
    if (this.readersStarted || this.stopped) return;
    this.readersStarted = true;
    const transport = this.connection.transport;
    const datagrams = transport.datagrams.readable.getReader();
    this.readers.add(datagrams);
    void (async () => {
      try {
        while (!this.stopped) {
          const { done, value } = await datagrams.read();
          if (done) break;
          const object = decodeMoqtObjectDatagram(new Uint8Array(value));
          if (!this.stopped && object.trackAlias === this.alias)
            this.onObject?.(object);
        }
      } catch (error) {
        if (!this.stopped) this.onError?.(error);
      } finally {
        this.readers.delete(datagrams);
        datagrams.releaseLock();
      }
    })();
    const streams = transport.incomingUnidirectionalStreams.getReader();
    this.streamsReader = streams;
    void (async () => {
      try {
        while (!this.stopped) {
          while (
            !this.stopped &&
            this.streamTasks.size >= this.maxStreamReaders
          ) {
            await Promise.race(this.streamTasks);
          }
          if (this.stopped) break;
          const { done, value } = await streams.read();
          if (done) break;
          if (this.stopped) {
            void value.cancel().catch(() => undefined);
            break;
          }
          const task = this.readStream(value)
            .catch((error: unknown) => {
              // Relay cancels obsolete object streams with 0x4d43. Some browser/relay
              // combinations expose that reset as code 0 instead. Both terminate
              // only this stream; sequence-gap recovery protects the decoder.
              const reset = error as {
                source?: string;
                streamErrorCode?: number;
              } | null;
              if (
                reset?.source === "stream" &&
                (reset.streamErrorCode === 0x4d43 ||
                  reset.streamErrorCode === 0)
              )
                return;
              if (!this.stopped) this.onError?.(error);
            })
            .finally(() => this.streamTasks.delete(task));
          this.streamTasks.add(task);
        }
      } catch (error) {
        if (!this.stopped) this.onError?.(error);
      } finally {
        streams.releaseLock();
      }
    })();
  }

  private async readStream(stream: ReadableStream<Uint8Array>) {
    const reader = stream.getReader();
    this.readers.add(reader);
    let buffer = new Uint8Array(0);
    try {
      while (!this.stopped) {
        const { done, value } = await reader.read();
        if (done) {
          if (this.stopped) return;
          // Live objects are committed only after a normal FIN. Decoding the
          // entire stream rejects second headers, trailing bytes and truncation.
          const objects =
            buffer[0] === MOQ_FETCH_HEADER
              ? decodeMoqtFetchStream(buffer).objects
              : [decodeMoqtSubgroup(buffer)];
          for (const object of objects) {
            if (
              !this.stopped &&
              (object.trackAlias === undefined ||
                object.trackAlias === this.alias)
            )
              this.onObject?.(object);
          }
          return;
        }
        if (buffer.byteLength + value.byteLength > 16 * 1024 * 1024)
          throw new Error("MOQT stream exceeds 16 MiB limit");
        const next = new Uint8Array(buffer.byteLength + value.byteLength);
        next.set(buffer);
        next.set(value, buffer.byteLength);
        buffer = next;
      }
    } catch (error) {
      void reader.cancel(error).catch(() => undefined);
      throw error;
    } finally {
      this.readers.delete(reader);
      reader.releaseLock();
    }
  }

  close() {
    if (this.stopped) return;
    this.stopped = true;
    void this.streamsReader?.cancel("subscriber closed").catch(() => undefined);
    for (const reader of this.readers)
      void reader.cancel("subscriber closed").catch(() => undefined);
    this.connection.close();
  }
}
