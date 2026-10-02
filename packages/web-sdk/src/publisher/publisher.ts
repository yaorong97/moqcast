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

/** MOQT publisher API: track announcement, object transport and graceful finish. */
export class BrowserPublisher {
  private readonly aliases = new Map<string, number>();
  private readonly publishRequests = new Map<
    string,
    WritableStreamDefaultWriter<Uint8Array>
  >();
  private readonly subgroupWriters = new Map<
    string,
    WritableStreamDefaultWriter<Uint8Array>
  >();
  private readonly retiringSubgroupWriters = new Set<
    WritableStreamDefaultWriter<Uint8Array>
  >();
  private readonly subgroupTracks = new Set<string>();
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
    const alias = this.aliases.size;
    const request = await this.connection.transport.createBidirectionalStream();
    const writer = request.writable.getWriter();
    await writer.write(
      encodeRequest(
        MOQ_PUBLISH,
        nextRequestId(this.requestId),
        this.connection.session.namespace,
        track,
        alias,
      ),
    );
    this.requestId += 2;
    const response = await readMoqtControlMessage(request.readable);
    if (response[0] === undefined)
      throw new MoqCastClientError("protocol", "MOQT PUBLISH 响应为空");
    const responseType = readVarint(response, 0).value;
    if (responseType === BigInt(MOQ_REQUEST_ERROR))
      throw new MoqCastClientError("protocol", "MOQT PUBLISH 被 Relay 拒绝");
    if (responseType !== BigInt(MOQ_REQUEST_OK))
      throw new MoqCastClientError("protocol", "Relay 未返回 MOQT PUBLISH_OK");
    this.aliases.set(track, alias);
    this.publishRequests.set(track, writer);
    return alias;
  }

  async send(object: BrowserMediaObject) {
    if (this.closed) throw new MoqCastClientError("closed", "publisher 已关闭");
    const alias = await this.publishTrack(object.header.track);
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
      this.options.onSend?.(result);
      return result;
    }
    let writer = this.subgroupWriters.get(object.header.track);
    if (!writer) {
      writer = (
        await this.connection.transport.createUnidirectionalStream()
      ).getWriter();
      this.subgroupWriters.set(object.header.track, writer);
      this.subgroupTracks.add(object.header.track);
    }
    const frame = encodeMoqtSubgroup(sendHeader, alias, object.payload);
    await this.writeReliableFrame(object.header.track, writer, frame);
    const result = {
      transport: "stream" as const,
      fallbackToStream: useDatagram,
      wireBytes: frame.byteLength,
    };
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

  resetReliableTrackWriter(track: string, reason: string) {
    const writer = this.subgroupWriters.get(track);
    if (!writer) return;
    this.subgroupWriters.delete(track);
    void writer.abort(reason).catch(() => undefined);
  }

  resetRetiringReliableTrackWriters(reason: string) {
    const writers = [...this.retiringSubgroupWriters];
    this.retiringSubgroupWriters.clear();
    writers.forEach((writer) => {
      void writer.abort(reason).catch(() => undefined);
    });
  }

  finishReliableTrackWriter(track: string) {
    const writer = this.subgroupWriters.get(track);
    if (!writer) return;
    this.subgroupWriters.delete(track);
    this.retiringSubgroupWriters.add(writer);
    void writer
      .close()
      .catch(() => undefined)
      .finally(() => this.retiringSubgroupWriters.delete(writer));
  }

  private async writeReliableFrame(
    track: string,
    writer: WritableStreamDefaultWriter<Uint8Array>,
    frame: Uint8Array,
  ) {
    const timeoutMs = this.options.writeTimeoutMs;
    let timeoutId: number | undefined;
    try {
      if (timeoutMs === undefined) {
        await writer.write(frame);
        return;
      }
      await new Promise<void>((resolve, reject) => {
        timeoutId = window.setTimeout(
          () =>
            reject(
              new MoqCastClientError(
                "network",
                `reliable media write exceeded ${timeoutMs}ms`,
              ),
            ),
          timeoutMs,
        );
        writer.write(frame).then(resolve, reject);
      });
    } catch (error) {
      if (this.subgroupWriters.get(track) === writer) {
        this.subgroupWriters.delete(track);
      }
      void writer
        .abort("reliable media write exceeded live latency budget")
        .catch(() => undefined);
      throw error;
    } finally {
      if (timeoutId !== undefined) {
        window.clearTimeout(timeoutId);
      }
    }
  }

  async close() {
    if (this.closed) return;
    this.closed = true;
    void this.datagramWriter?.abort("publisher closed").catch(() => undefined);
    await Promise.allSettled(
      [
        ...this.subgroupWriters.values(),
        ...this.retiringSubgroupWriters.values(),
      ].map((writer) => writer.close()),
    );
    this.subgroupWriters.clear();
    this.retiringSubgroupWriters.clear();
    const reason = new TextEncoder().encode("publisher finished");
    await Promise.allSettled(
      [...this.publishRequests.entries()].map(async ([track, writer]) => {
        const body: number[] = [];
        writeVarint(2n, body);
        writeVarint(this.subgroupTracks.has(track) ? 1n : 0n, body);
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
    );
    this.connection.close();
  }
}
