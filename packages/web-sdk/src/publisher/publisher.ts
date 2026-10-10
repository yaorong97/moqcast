import type { BrowserMediaConnection } from "../transport/connection";
import {
  type BrowserPublisherOptions,
  type BrowserMediaObject,
} from "../types";
import { MoqCastClientError } from "../errors";
import {
  encodeRequest,
  readMoqtControlMessage,
  readVarint,
  encodeMoqtObjectDatagram,
  encodeMoqtSubgroup,
  writeVarint,
} from "../moqt";
import {
  MOQ_PUBLISH,
  MOQ_REQUEST_ERROR,
  MOQ_REQUEST_OK,
  MOQ_PUBLISH_DONE,
} from "../media-protocol";
import { nextRequestId } from "../transport/requests";

type InflightObject = {
  track: string;
  writer?: WritableStreamDefaultWriter<Uint8Array>;
  cancelled: boolean;
  retiring: boolean;
  cancel: (reason: string) => void;
};

/** MOQT publisher API: track announcement, object transport and graceful finish. */
export class BrowserPublisher {
  private readonly aliases = new Map<string, number>();
  private readonly publishRequests = new Map<
    string,
    WritableStreamDefaultWriter<Uint8Array>
  >();
  private readonly inflight = new Set<InflightObject>();
  private readonly pendingSends = new Set<{
    track: string;
    cancel: (reason: string) => void;
  }>();
  private readonly reliableLifecycles = new Set<Promise<void>>();
  private readonly streamCounts = new Map<string, number>();
  private closePromise?: Promise<void>;
  private readonly publishing = new Map<string, Promise<number>>();
  private nextAlias = 0;
  private datagramWriter?: WritableStreamDefaultWriter<Uint8Array>;
  private pendingDatagrams = 0;
  private requestId = 0;
  private closed = false;

  constructor(
    readonly connection: BrowserMediaConnection,
    readonly options: BrowserPublisherOptions = {},
  ) {}

  get publishedTracks() {
    return [...this.aliases.keys()];
  }

  async publishTrack(track: string) {
    if (this.closed) throw new MoqCastClientError("closed", "publisher 已关闭");
    const existing = this.aliases.get(track);
    if (existing !== undefined) return existing;
    const pending = this.publishing.get(track);
    if (pending) return pending;
    const request = this.publishTrackRequest(track);
    this.publishing.set(track, request);
    try {
      return await request;
    } finally {
      this.publishing.delete(track);
    }
  }

  private async publishTrackRequest(track: string) {
    if (this.closed) throw new MoqCastClientError("closed", "publisher 已关闭");
    const existing = this.aliases.get(track);
    if (existing !== undefined) return existing;
    const alias = this.nextAlias++;
    const requestId = nextRequestId(this.requestId);
    this.requestId += 2;
    const request = await this.connection.transport.createBidirectionalStream();
    const writer = request.writable.getWriter();
    try {
      if (this.closed)
        throw new MoqCastClientError("closed", "publisher 已关闭");
      await writer.write(
        encodeRequest(
          MOQ_PUBLISH,
          requestId,
          this.connection.session.namespace,
          track,
          alias,
        ),
      );
      const response = await readMoqtControlMessage(request.readable);
      if (response[0] === undefined)
        throw new MoqCastClientError("protocol", "MOQT PUBLISH 响应为空");
      const responseType = readVarint(response, 0).value;
      if (responseType === BigInt(MOQ_REQUEST_ERROR))
        throw new MoqCastClientError("protocol", "MOQT PUBLISH 被 Relay 拒绝");
      if (responseType !== BigInt(MOQ_REQUEST_OK))
        throw new MoqCastClientError(
          "protocol",
          "Relay 未返回 MOQT PUBLISH_OK",
        );
      if (this.closed)
        throw new MoqCastClientError("closed", "publisher 已关闭");
      this.aliases.set(track, alias);
      this.publishRequests.set(track, writer);
      return alias;
    } catch (error) {
      this.abortWriter(writer, "publish request failed");
      throw error;
    }
  }

  async send(object: BrowserMediaObject) {
    if (this.closed) throw new MoqCastClientError("closed", "publisher 已关闭");
    let cancelled = false;
    let rejectCancellation!: (error: Error) => void;
    const cancellation = new Promise<never>((_, reject) => {
      rejectCancellation = reject;
    });
    const gate = {
      track: object.header.track,
      cancel: (reason: string) => {
        cancelled = true;
        rejectCancellation(new MoqCastClientError("network", reason));
      },
    };
    this.pendingSends.add(gate);
    let timer: ReturnType<typeof setTimeout> | undefined;
    if (this.options.writeTimeoutMs !== undefined) {
      timer = setTimeout(
        () =>
          gate.cancel(
            `media writer stalled: reliable media write exceeded ${this.options.writeTimeoutMs}ms`,
          ),
        this.options.writeTimeoutMs,
      );
    }
    try {
      return await Promise.race([
        this.sendObject(
          object,
          () => cancelled,
          () => {
            if (timer !== undefined) clearTimeout(timer);
          },
        ),
        cancellation,
      ]);
    } finally {
      if (timer !== undefined) clearTimeout(timer);
      this.pendingSends.delete(gate);
    }
  }

  private async sendObject(
    object: BrowserMediaObject,
    cancelled: () => boolean,
    published: () => void,
  ) {
    if (this.closed) throw new MoqCastClientError("closed", "publisher 已关闭");
    const generation = this.trackGenerations.get(object.header.track) ?? 0;
    const startedAt = Date.now();
    const alias = await this.publishTrack(object.header.track);
    if (
      this.closed ||
      cancelled() ||
      generation !== (this.trackGenerations.get(object.header.track) ?? 0)
    )
      throw new MoqCastClientError("closed", "media send cancelled");
    published();
    const sendHeader = {
      ...object.header,
      sendTimestampUs: BigInt(Date.now()) * 1000n,
    };
    const datagramFirst =
      this.options.videoDeltaTransportMode === "datagram_first";
    const useDatagram =
      sendHeader.payloadKind === "encoded_audio_batch" ||
      (datagramFirst && sendHeader.priority === "video_delta");
    if (
      useDatagram &&
      encodeMoqtObjectDatagram(sendHeader, alias, object.payload).byteLength <=
        this.connection.transport.datagrams.maxDatagramSize
    ) {
      const writer = (this.datagramWriter ??=
        this.connection.transport.datagrams.writable.getWriter());
      const frame = encodeMoqtObjectDatagram(sendHeader, alias, object.payload);
      // A single writer serializes concurrent audio/video datagrams. Each lane
      // remains bounded by the sender; a video stream write cannot hold this lock.
      await this.writeDatagram(writer, frame);
      const result = {
        transport: "datagram" as const,
        fallbackToStream: false,
        wireBytes: frame.byteLength,
      };
      if (this.closed || cancelled())
        throw new MoqCastClientError("closed", "media send cancelled");
      this.options.onSend?.(result);
      return result;
    }
    const frame = encodeMoqtSubgroup(sendHeader, alias, object.payload);
    await this.sendReliableObject(object.header.track, frame, startedAt);
    const result = {
      transport: "stream" as const,
      fallbackToStream: useDatagram,
      wireBytes: frame.byteLength,
    };
    if (this.closed || cancelled())
      throw new MoqCastClientError("closed", "media send cancelled");
    this.options.onSend?.(result);
    return result;
  }

  private async writeDatagram(
    writer: WritableStreamDefaultWriter<Uint8Array>,
    frame: Uint8Array,
  ) {
    if (this.pendingDatagrams >= 2)
      throw new MoqCastClientError("network", "datagram queue is full");
    this.pendingDatagrams++;
    const write = writer.write(frame);
    void write.then(
      () => {
        this.pendingDatagrams--;
      },
      () => {
        this.pendingDatagrams--;
      },
    );
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      await Promise.race([
        write,
        new Promise<never>((_, reject) => {
          timer = setTimeout(
            () =>
              reject(
                new MoqCastClientError("network", "datagram writer stalled"),
              ),
            this.options.writeTimeoutMs ?? 250,
          );
        }),
      ]);
    } finally {
      if (timer !== undefined) clearTimeout(timer);
    }
  }

  private readonly trackGenerations = new Map<string, number>();

  resetReliableTrackWriter(track: string, reason: string) {
    this.trackGenerations.set(
      track,
      (this.trackGenerations.get(track) ?? 0) + 1,
    );
    for (const send of this.pendingSends) {
      if (send.track === track) send.cancel(reason);
    }
    for (const operation of this.inflight) {
      if (operation.track === track) operation.cancel(reason);
    }
  }

  resetRetiringReliableTrackWriters(reason: string) {
    for (const operation of this.inflight) {
      if (operation.retiring) operation.cancel(reason);
    }
  }

  finishReliableTrackWriter(track: string) {
    // Retirement changes cancellation scope, never the write/FIN ordering.
    for (const operation of this.inflight) {
      if (operation.track === track) operation.retiring = true;
    }
  }

  private async sendReliableObject(
    track: string,
    frame: Uint8Array,
    startedAt: number,
  ) {
    let rejectCancellation!: (error: Error) => void;
    const cancellation = new Promise<never>((_, reject) => {
      rejectCancellation = reject;
    });
    const operation: InflightObject = {
      track,
      cancelled: false,
      retiring: false,
      cancel: (reason) => {
        if (operation.cancelled) return;
        operation.cancelled = true;
        rejectCancellation(new MoqCastClientError("network", reason));
        if (operation.writer) this.abortWriter(operation.writer, reason);
      },
    };
    this.inflight.add(operation);
    let timer: ReturnType<typeof setTimeout> | undefined;
    const timeout = this.options.writeTimeoutMs;
    if (timeout !== undefined) {
      timer = setTimeout(
        () => operation.cancel(`reliable media write exceeded ${timeout}ms`),
        Math.max(0, timeout - (Date.now() - startedAt)),
      );
    }
    const lifecycle = (async () => {
      const stream =
        await this.connection.transport.createUnidirectionalStream();
      this.streamCounts.set(track, (this.streamCounts.get(track) ?? 0) + 1);
      const writer = stream.getWriter();
      operation.writer = writer;
      if (operation.cancelled || this.closed) {
        this.abortWriter(writer, "media send cancelled while opening");
        throw new MoqCastClientError("closed", "media send cancelled");
      }
      try {
        await writer.write(frame);
        if (operation.cancelled || this.closed)
          throw new Error("media send cancelled");
        await writer.close();
      } catch (error) {
        if (!operation.cancelled)
          this.abortWriter(writer, "media object failed");
        throw error;
      } finally {
        if (!operation.cancelled) {
          try {
            writer.releaseLock();
          } catch {
            /* Failure cleanup already released it. */
          }
        }
      }
    })();
    this.reliableLifecycles.add(lifecycle);
    void lifecycle.then(
      () => this.reliableLifecycles.delete(lifecycle),
      () => this.reliableLifecycles.delete(lifecycle),
    );
    try {
      await Promise.race([lifecycle, cancellation]);
    } finally {
      if (timer !== undefined) clearTimeout(timer);
      this.inflight.delete(operation);
    }
  }

  private abortWriter(
    writer: WritableStreamDefaultWriter<Uint8Array>,
    reason: string,
  ) {
    void writer.abort(reason).catch(() => undefined);
    // releaseLock is synchronous even when the underlying sink is stalled.
    try {
      writer.releaseLock();
    } catch {
      /* Already released by its lifecycle. */
    }
  }

  close() {
    if (this.closePromise) return this.closePromise;
    this.closed = true;
    for (const send of this.pendingSends) send.cancel("publisher closed");
    for (const operation of this.inflight) operation.cancel("publisher closed");
    if (this.datagramWriter)
      this.abortWriter(this.datagramWriter, "publisher closed");
    this.closePromise = this.finishPublishRequests();
    return this.closePromise;
  }

  private async finishPublishRequests() {
    // Give already-opening streams a bounded chance to resolve and be counted
    // before PUBLISH_DONE. A transport open that resolves after connection close
    // is still counted locally and immediately aborted by its object identity.
    let cleanupTimer: ReturnType<typeof setTimeout> | undefined;
    if (this.reliableLifecycles.size) {
      try {
        await Promise.race([
          Promise.allSettled(this.reliableLifecycles),
          new Promise<void>((resolve) => {
            cleanupTimer = setTimeout(
              resolve,
              this.options.writeTimeoutMs ?? 250,
            );
          }),
        ]);
      } finally {
        if (cleanupTimer !== undefined) clearTimeout(cleanupTimer);
      }
    }
    const reason = new TextEncoder().encode("publisher finished");
    let timer: ReturnType<typeof setTimeout> | undefined;
    const writers = [...this.publishRequests.values()];
    try {
      await Promise.race([
        Promise.allSettled(
          [...this.publishRequests.entries()].map(async ([track, writer]) => {
            const body: number[] = [];
            writeVarint(2n, body);
            writeVarint(BigInt(this.streamCounts.get(track) ?? 0), body);
            writeVarint(BigInt(reason.byteLength), body);
            body.push(...reason);
            await writer.write(
              new Uint8Array([
                MOQ_PUBLISH_DONE,
                body.length >> 8,
                body.length & 0xff,
                ...body,
              ]),
            );
            await writer.close();
          }),
        ),
        new Promise<void>((resolve) => {
          timer = setTimeout(resolve, this.options.writeTimeoutMs ?? 250);
        }),
      ]);
    } finally {
      if (timer !== undefined) clearTimeout(timer);
      for (const writer of writers)
        this.abortWriter(writer, "publisher closed");
      this.publishRequests.clear();
      this.connection.close();
    }
  }
}
