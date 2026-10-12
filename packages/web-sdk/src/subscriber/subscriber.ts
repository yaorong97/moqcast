import type { DecodedMoqtObject } from "../moqt";
import type { BrowserMediaConnection } from "../transport/connection";
import {
  type BrowserSubscriberOptions,
  type BrowserSubscriberState,
} from "../types";
import { mediaDeadline, nextRequestId } from "../transport/requests";
import { MoqCastClientError } from "../errors";


import {
  encodeStandardControl,
  decodeDatagram,
  SubgroupDecoder,
  FetchDecoder,
  type FullTrackName,
  type OpaqueObject,
} from "../moqt-standard";
import {
  readStandardResponse,
  cancelStandardResponse,
  standardTrack,
  decodeStandardMedia,
} from "../transport/standard-media";

const MAX_PENDING_FETCHES = 32;

/** MOQT subscriber API with a single object callback for stream/datagram delivery. */
export class BrowserSubscriber {
  private requestId = 0;
  private opaque = false;
  private readonly pendingFetches = new Map<
    bigint,
    {
      alias: bigint;
      active: boolean;
      order?: import("../moqt-standard").GroupOrder;
    }
  >();
  private readonly requestStreams = new Set<WebTransportBidirectionalStream>();
  private readonly fetchStreams = new Map<
    bigint,
    WebTransportBidirectionalStream
  >();
  private readonly onOpaqueObject?: BrowserSubscriberOptions["onOpaqueObject"];
  private subscriptionId = -1;
  private readersStarted = false;
  private readonly readers = new Set<ReadableStreamDefaultReader<Uint8Array>>();
  private streamsReader?: ReadableStreamDefaultReader<
    ReadableStream<Uint8Array>
  >;
  private readonly streamTasks = new Set<Promise<void>>();
  private readonly maxStreamReaders = 32;
  private alias?: number;
  private wireAlias?: bigint;
  private stopped = false;
  private subscribedTrack?: string;
  private readonly onObject?: (object: DecodedMoqtObject) => void;
  private readonly onError?: (error: unknown) => void;

  constructor(
    readonly connection: BrowserMediaConnection,
    options: BrowserSubscriberOptions = {},
  ) {
    this.onObject = options.onObject;
    this.onOpaqueObject = options.onOpaqueObject;
    this.onError = options.onError;
  }

  subscribeTrack(track: string) {
    this.opaque = false;
    return mediaDeadline(this.subscribeTrackRequest(track), () =>
      this.close(),
    ).then(Number);
  }

  /** Subscribe to an opaque binary full track name. */
  subscribeOpaqueTrack(track: FullTrackName) {
    this.opaque = true;
    return mediaDeadline(this.subscribeTrackRequest("", track), () =>
      this.close(),
    ).then(BigInt);
  }

  private async subscribeTrackRequest(
    track: string,
    opaqueTrack?: FullTrackName,
  ) {
    if (this.stopped)
      throw new MoqCastClientError("closed", "subscriber 已关闭");
    const subscribeRequestId = nextRequestId(this.requestId);
    this.requestId += 2;
    const request = await this.connection.transport.createBidirectionalStream();
    this.requestStreams.add(request);
    const writer = request.writable.getWriter();
    try {
      if (this.stopped)
        throw new MoqCastClientError("closed", "subscriber 已关闭");
      await writer.write(
        encodeStandardControl({
              kind: "subscribe",
              requestId: BigInt(subscribeRequestId),
              track:
                opaqueTrack ?? standardTrack(this.connection.session, track),
              parameters: [],
            })
      );
    } catch (error) {
      void writer.abort(error).catch(() => undefined);
      throw error;
    } finally {
      writer.releaseLock();
    }
    let alias: number;
    {
      const response = await readStandardResponse(request.readable);
      if (
        response.kind !== "subscribe-ok" ||
        (!this.opaque && response.trackAlias > BigInt(Number.MAX_SAFE_INTEGER))
      )
        throw new MoqCastClientError("protocol", "invalid SUBSCRIBE_OK");
      this.wireAlias = response.trackAlias;
      alias = Number(response.trackAlias);
    }
    if (this.stopped)
      throw new MoqCastClientError("closed", "subscriber 已关闭");
    this.alias = alias;
    this.subscriptionId = subscribeRequestId;
    this.subscribedTrack = track;
    this.startReaders();
    return this.opaque ? this.wireAlias! : this.alias;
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
    {
      if (this.alias === undefined)
        throw new MoqCastClientError(
          "protocol",
          "FETCH requires a subscription",
        );
      return this.requestFetch({
        kind: "relative",
        joiningRequestId: BigInt(joiningRequestId),
        joiningStart: 0n,
      });
    }
  }

  /** All draft-18 FETCH forms. Standalone FETCH needs no prior subscription.
   * trackAlias is local callback metadata because FETCH_HEADER contains only request ID.
   */
  requestFetch(
    fetch: Extract<
      import("../moqt-standard").StandardControl,
      { kind: "fetch" }
    >["fetch"],
    trackAlias = this.wireAlias ?? BigInt(this.alias ?? 0),
    groupOrder: import("../moqt-standard").GroupOrder = "ascending",
  ) {
    return mediaDeadline(
      this.requestFetchOperation(fetch, trackAlias, groupOrder),
      () => this.close(),
    );
  }

  private async requestFetchOperation(
    fetch: Extract<
      import("../moqt-standard").StandardControl,
      { kind: "fetch" }
    >["fetch"],
    trackAlias: bigint,
    groupOrder: import("../moqt-standard").GroupOrder,
  ) {
    if (this.stopped)
      throw new MoqCastClientError("closed", "subscriber closed");
    if (this.pendingFetches.size >= MAX_PENDING_FETCHES)
      throw new MoqCastClientError(
        "network",
        "too many outstanding FETCH requests",
      );
    const id = nextRequestId(this.requestId);
    this.requestId += 2;
    // Validate before opening a stream, and reserve routing before any await.
    const frame = encodeStandardControl({
      kind: "fetch",
      requestId: BigInt(id),
      fetch,
      parameters: [{ type: 34n, value: groupOrder === "ascending" ? 1 : 2 }],
    });
    this.pendingFetches.set(BigInt(id), {
      alias: trackAlias,
      active: false,
      order: groupOrder,
    });
    this.startReaders();
    try {
      const request =
        await this.connection.transport.createBidirectionalStream();
      const writer = request.writable.getWriter();
      try {
        if (this.stopped)
          throw new MoqCastClientError("closed", "subscriber closed");
        await writer.write(frame);
        // FETCH has no request updates. FIN the request half after the single
        // control message so the relay can distinguish completion from a
        // client that is still streaming request bytes.
        await writer.close();
        writer.releaseLock();
        this.requestStreams.add(request);
        this.fetchStreams.set(BigInt(id), request);
        const response = await readStandardResponse(request.readable);
        if (response.kind !== "fetch-ok")
          throw new MoqCastClientError(
            "protocol",
            "Relay did not return FETCH_OK",
          );
      } catch (error) {
        void writer.abort(error).catch(() => undefined);
        throw error;
      } finally {
        try {
          writer.releaseLock();
        } catch {
          /* Already released before response. */
        }
      }
    } catch (error) {
      this.retireFetch(BigInt(id));
      throw error;
    }
    return id;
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
          // A malformed datagram must not terminate the independent receive lane.
          let object;
          try {
            object = decodeDatagram(new Uint8Array(value));
          } catch (error) {
            if (!this.stopped) this.onError?.(error);
            continue;
          }
          {
            const wire = object as ReturnType<typeof decodeDatagram>;
            if (
              wire.trackAlias === (this.wireAlias ?? BigInt(this.alias ?? -1))
            ) {
              try {
                this.deliverStandard(wire, wire.trackAlias);
              } catch (error) {
                if (!this.stopped) this.onError?.(error);
              }
            }
          }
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
    let decoder: SubgroupDecoder | FetchDecoder | undefined;
    let fetchId: bigint | undefined;
    let claimedFetch = false;
    const fetchHeaderBytes: number[] = [];
    const standard = true;
    try {
      while (!this.stopped) {
        const { done, value } = await reader.read();
        if (done) {
          if (this.stopped) return;
          if (standard) {
            if (!decoder) throw new Error("empty MOQT object stream");
            decoder.finish();
            if (claimedFetch && fetchId !== undefined)
              this.retireFetch(fetchId);
            return;
          }
          throw new Error("incomplete standard MOQT object stream");
        }
        if (standard) {
          if (!decoder) {
            if (!value.length) continue;
            decoder =
              value[0] === 0x05
                ? new FetchDecoder()
                : new SubgroupDecoder();
          }
          // Feed bounded pieces so arbitrarily long multi-object streams retain
          // only the current partial object, not the full stream until FIN.
          for (let offset = 0; offset < value.length;) {
            // Parse FETCH_HEADER alone first: order is request-scoped, not on wire.
            const readingFetchHeader =
              decoder instanceof FetchDecoder &&
              decoder.requestId === undefined;
            const length = readingFetchHeader ? 1 : 2048;
            const chunk = value.subarray(offset, offset + length);
            offset += chunk.length;
            if (readingFetchHeader) fetchHeaderBytes.push(...chunk);
            const events = decoder.push(chunk);
            for (const event of events) {
              if (event.kind === "header" && "requestId" in event) {
                fetchId = event.requestId;
                const pending = this.pendingFetches.get(fetchId);
                if (!pending || pending.active)
                  throw new Error("unsolicited or duplicate FETCH stream");
                pending.active = true;
                claimedFetch = true;
                if (pending.order === "descending") {
                  decoder = new FetchDecoder("descending");
                  decoder.push(new Uint8Array(fetchHeaderBytes));
                }
              } else if (event.kind === "object") {
                const alias =
                  decoder instanceof FetchDecoder
                    ? this.pendingFetches.get(fetchId!)?.alias
                    : decoder.header?.trackAlias;
                if (alias === undefined)
                  throw new Error("missing object stream association");
                if (
                  fetchId !== undefined ||
                  alias === (this.wireAlias ?? BigInt(this.alias ?? -1))
                )
                  this.deliverStandard(event.object, alias, fetchId);
              }
            }
          }
          continue;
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
      if (claimedFetch && fetchId !== undefined) this.retireFetch(fetchId);
      this.readers.delete(reader);
      reader.releaseLock();
    }
  }

  private retireFetch(id: bigint) {
    this.pendingFetches.delete(id);
    const stream = this.fetchStreams.get(id);
    if (!stream) return;
    this.fetchStreams.delete(id);
    this.requestStreams.delete(stream);
    void cancelStandardResponse(stream.readable, "FETCH complete");
    void stream.writable.close().catch(() => undefined);
  }

  private deliverStandard(
    object: OpaqueObject,
    alias: bigint,
    fetchRequestId?: bigint,
  ) {
    if (this.stopped) return;
    this.onOpaqueObject?.({ ...object, trackAlias: alias, fetchRequestId });
    if (!this.opaque && this.onObject) {
      const media = decodeStandardMedia(object, alias);
      if (media) this.onObject(media);
    }
  }

  close() {
    if (this.stopped) return;
    this.stopped = true;
    this.pendingFetches.clear();
    for (const request of this.requestStreams) {
      void cancelStandardResponse(request.readable, "subscriber closed");
      void request.writable.abort("subscriber closed").catch(() => undefined);
    }
    this.requestStreams.clear();
    this.fetchStreams.clear();
    void this.streamsReader?.cancel("subscriber closed").catch(() => undefined);
    for (const reader of this.readers)
      void reader.cancel("subscriber closed").catch(() => undefined);
    this.connection.close();
  }
}
