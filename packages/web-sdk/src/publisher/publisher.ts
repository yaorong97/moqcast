import type { BrowserMediaConnection } from "../transport/connection";
import {
  type BrowserPublisherOptions,
  type BrowserMediaObject,
} from "../types";
import { MoqCastClientError } from "../errors";
import { nextRequestId } from "../transport/requests";

import {
  encodeStandardControl,
  type FullTrackName,
  type OpaqueObject,
} from "../moqt-standard";
import {
  standardTrack,
  readStandardResponse,
  cancelStandardResponse,
  encodeStandardMedia,
  encodeOpaqueDatagram,
  encodeOpaqueSubgroup,
  encodeStandardPublishDone,
} from "../transport/standard-media";

type InflightObject = {
  track: string;
  writer?: WritableStreamDefaultWriter<Uint8Array>;
  cancelled: boolean;
  cancel: (reason: string) => void;
};

/** MOQT publisher API: track announcement, object transport and graceful finish. */
export class BrowserPublisher {
  private readonly aliases = new Map<string, number>();
  private readonly publishRequests = new Map<
    string,
    WritableStreamDefaultWriter<Uint8Array>
  >();
  private readonly standardRequests = new Set<ReadableStream<Uint8Array>>();
  private readonly inflight = new Set<InflightObject>();
  private readonly pendingSends = new Set<{
    track: string;
    cancel: (reason: string) => void;
  }>();
  private readonly reliableLifecycles = new Set<Promise<void>>();
  // Written-completion sends return after write(), but their FINs still occupy
  // the transport. Keep a small, cancellable cap on those FIN lifecycles.
  private reliableWrittenSlots = 0;
  private readonly reliableSlotWaiters = new Set<{
    resolve: (release: () => void) => void;
  }>();
  private readonly streamCounts = new Map<string, number>();
  private closePromise?: Promise<void>;
  private readonly publishing = new Map<string, Promise<number>>();
  private nextAlias = 0;
  private readonly opaqueSubgroups = new Set<string>();
  private datagramWriter?: WritableStreamDefaultWriter<Uint8Array>;
  private pendingDatagrams = 0;
  private requestId = 0;
  private closed = false;

  constructor(
    readonly connection: BrowserMediaConnection,
    readonly options: BrowserPublisherOptions = {},
  ) {
    // Application write completion can precede delivery. Bound the browser's
    // internal queue too; feature-detect both generations of the API.
    const datagrams = connection.transport.datagrams;
    if (options.datagramMaxAgeMs !== undefined) {
      if (!Number.isFinite(options.datagramMaxAgeMs) || options.datagramMaxAgeMs <= 0)
        throw new RangeError("datagramMaxAgeMs must be positive and finite");
      if ("outgoingMaxAge" in datagrams) datagrams.outgoingMaxAge = options.datagramMaxAgeMs;
      if ("outgoingMaxBufferedDatagrams" in datagrams) datagrams.outgoingMaxBufferedDatagrams = 2;
      else if ("outgoingHighWaterMark" in datagrams) datagrams.outgoingHighWaterMark = 2;
    }
  }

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

  /** Publishes a binary full track name without assuming a media envelope. */
  async publishOpaqueTrack(track: FullTrackName) {
    const key = JSON.stringify([
      track.namespace.map((value) => [...value]),
      [...track.name],
    ]);
    const existing = this.aliases.get(key);
    if (existing !== undefined) return existing;
    const pending = this.publishing.get(key);
    if (pending) return pending;
    const request = this.publishTrackRequest(key, track);
    this.publishing.set(key, request);
    try {
      return await request;
    } finally {
      this.publishing.delete(key);
    }
  }

  /** Opaque objects use the same bounded reliable lifecycle as media objects. */
  async sendOpaque(
    track: FullTrackName,
    object: OpaqueObject,
    datagram = false,
  ) {
    const alias = await this.publishOpaqueTrack(track);
    if (this.closed) throw new MoqCastClientError("closed", "publisher closed");
    const key = JSON.stringify([
      track.namespace.map((value) => [...value]),
      [...track.name],
    ]);
    const subgroupKey = `${alias}:${object.groupId}:${object.subgroupId ?? object.objectId}`;
    if (!datagram && this.opaqueSubgroups.has(subgroupKey))
      throw new MoqCastClientError(
        "protocol",
        "opaque subgroup already sent; choose a new subgroup ID",
      );
    const frame = datagram
      ? encodeOpaqueDatagram(object, BigInt(alias))
      : encodeOpaqueSubgroup(object, BigInt(alias));
    if (!datagram) this.opaqueSubgroups.add(subgroupKey);
    if (datagram) {
      if (frame.length > this.connection.transport.datagrams.maxDatagramSize)
        throw new MoqCastClientError(
          "protocol",
          "opaque datagram exceeds transport limit",
        );
      await this.writeDatagram(
        (this.datagramWriter ??=
          this.connection.transport.datagrams.writable.getWriter()),
        frame,
      );
    } else await this.sendReliableObject(key, frame, Date.now());
    return {
      transport: datagram ? ("datagram" as const) : ("stream" as const),
      fallbackToStream: false,
      wireBytes: frame.length,
    };
  }

  private async publishTrackRequest(
    track: string,
    opaqueTrack?: FullTrackName,
  ) {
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
        encodeStandardControl({
              kind: "publish",
              requestId: BigInt(requestId),
              track:
                opaqueTrack ?? standardTrack(this.connection.session, track),
              trackAlias: BigInt(alias),
              parameters: [],
              properties: [],
            })
      );
      this.standardRequests.add(request.readable);
      const response = await readStandardResponse(request.readable);
      if (response.kind !== "request-ok") throw new MoqCastClientError("protocol", "Relay did not return REQUEST_OK");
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
    const opaque = encodeStandardMedia(sendHeader, object.payload);
    const datagramFrame = () =>
      encodeOpaqueDatagram(opaque, BigInt(alias));
    if (
      useDatagram &&
      datagramFrame().byteLength <=
        this.connection.transport.datagrams.maxDatagramSize
    ) {
      const writer = (this.datagramWriter ??=
        this.connection.transport.datagrams.writable.getWriter());
      const frame = datagramFrame();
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
    const frame = encodeOpaqueSubgroup(opaque, BigInt(alias));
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

  private async sendReliableObject(
    track: string,
    frame: Uint8Array,
    startedAt: number,
  ) {
    const writtenCompletion = this.options.reliableCompletion === "written";
    const generation = this.trackGenerations.get(track) ?? 0;
    let resolveWritten!: () => void;
    const written = new Promise<void>((resolve) => { resolveWritten = resolve; });
    let rejectCancellation!: (error: Error) => void;
    const cancellation = new Promise<never>((_, reject) => {
      rejectCancellation = reject;
    });
    const operation: InflightObject = {
      track,
      cancelled: false,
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
    let releaseWrittenSlot: (() => void) | undefined;
    if (timeout !== undefined) {
      timer = setTimeout(
        () => operation.cancel(`reliable media write exceeded ${timeout}ms`),
        Math.max(0, timeout - (Date.now() - startedAt)),
      );
    }
    const lifecycle = (async () => {
      // Keep a bounded number of FIN acknowledgements in flight. The caller
      // returns after write(), but an unbounded FIN backlog still consumes the
      // QUIC congestion window and must feed back into the media sender.
      if (writtenCompletion) {
        const slot = this.acquireReliableWrittenSlot();
        try {
          releaseWrittenSlot = await Promise.race([slot.promise, cancellation]);
        } catch (error) {
          slot.cancel();
          throw error;
        }
        if (operation.cancelled || this.closed) {
          releaseWrittenSlot();
          releaseWrittenSlot = undefined;
          throw new MoqCastClientError("closed", "media send cancelled");
        }
      }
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
        const closing = writer.close();
        if (writtenCompletion) {
          if (timer !== undefined) clearTimeout(timer);
          timer = setTimeout(() => operation.cancel("reliable media FIN acknowledgement stalled"),
            Math.max(1_000, (timeout ?? 250) * 4));
          resolveWritten();
        }
        await closing;
      } catch (error) {
        if (!operation.cancelled)
          this.abortWriter(writer, "media object failed");
        throw error;
      } finally {
        releaseWrittenSlot?.();
        releaseWrittenSlot = undefined;
        if (!operation.cancelled) {
          try {
            writer.releaseLock();
          } catch {
            /* Failure cleanup already released it. */
          }
        }
      }
    })();
    const completion = Promise.race([lifecycle, cancellation]).finally(() => {
      if (timer !== undefined) clearTimeout(timer);
      releaseWrittenSlot?.();
      releaseWrittenSlot = undefined;
      this.inflight.delete(operation);
      this.reliableLifecycles.delete(completion);
    });
    this.reliableLifecycles.add(completion);
    if (!writtenCompletion) return await completion;
    let returned = false;
    void completion.catch((error) => {
      if (returned && !this.closed && generation === (this.trackGenerations.get(track) ?? 0)) {
        this.options.onReliableError?.(track, error);
      }
    });
    await Promise.race([written, completion]);
    returned = true;
  }

  private acquireReliableWrittenSlot() {
    if (this.reliableWrittenSlots < 8) {
      this.reliableWrittenSlots += 1;
      const release = this.makeReliableWrittenSlotRelease();
      return { promise: Promise.resolve(release), cancel: release };
    }
    let release: (() => void) | undefined;
    let waiter!: { resolve: (release: () => void) => void };
    const promise = new Promise<() => void>((resolve) => {
      waiter = { resolve: (granted) => { release = granted; resolve(granted); } };
      this.reliableSlotWaiters.add(waiter);
    });
    return { promise, cancel: () => {
      this.reliableSlotWaiters.delete(waiter);
      release?.();
    } };
  }

  private makeReliableWrittenSlotRelease() {
    let released = false;
    return () => {
      if (released) return;
      released = true;
      const next = this.reliableSlotWaiters.values().next().value as
        | { resolve: (release: () => void) => void }
        | undefined;
      if (next) {
        this.reliableSlotWaiters.delete(next);
        next.resolve(this.makeReliableWrittenSlotRelease());
      } else {
        this.reliableWrittenSlots -= 1;
      }
    };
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
    let timer: ReturnType<typeof setTimeout> | undefined;
    const writers = [...this.publishRequests.values()];
    try {
      await Promise.race([
        Promise.allSettled(
          [...this.publishRequests.entries()].map(async ([track, writer]) => {
            await writer.write(encodeStandardPublishDone(this.streamCounts.get(track) ?? 0));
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
      for (const stream of this.standardRequests)
        void cancelStandardResponse(stream, "publisher closed");
      this.standardRequests.clear();
      this.connection.close();
    }
  }
}
