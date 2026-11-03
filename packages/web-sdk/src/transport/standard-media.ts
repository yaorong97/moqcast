import {
  ControlDecoder,
  ControlType,
  decodeStandardControl,
  encodeStandardControl,
  concatBytes,
  SubgroupEncoder,
  encodeDatagram,
  type StandardControl,
  type FullTrackName,
  type OpaqueObject,
  type Property,
} from "../moqt-standard";
import { moqtNamespaceFields, type EncodedObjectHeader, type DecodedMoqtObject } from "../moqt";
import { priorityToMoq, priorityFromMoq } from "../media-protocol";
import type { SessionResponse } from "../types";

export function standardTrack(
  session: SessionResponse,
  track: string,
): FullTrackName {
  const encoder = new TextEncoder();
  return {
    namespace: moqtNamespaceFields(session.namespace).map((value) =>
      encoder.encode(value),
    ),
    name: encoder.encode(track),
  };
}

/**
 * LOC Timestamp (draft-ietf-moq-loc-04 §2.3.1.1): wall-clock µs without a Timescale.
 * MoqCast profile choice: draft-18's provisional registry lists 0x06, which collides
 * with SUBGROUP_DELIVERY_TIMEOUT, so this follows LOC-04 (docs/protocol/moqt-profile.md).
 */
export const LOC_TIMESTAMP_PROPERTY = 0x10n;
/** MoqCast properties in the draft-18 §2.5 application range; relays forward them unchanged. */
export const MOQCAST_DURATION_PROPERTY = 0x3800n;
export const MOQCAST_ENCODE_TIMESTAMP_PROPERTY = 0x3802n;
export const MOQCAST_SEND_TIMESTAMP_PROPERTY = 0x3804n;

/** Converts the caller's bytes into one standard MOQT object; timing travels as properties. */
export function encodeStandardMedia(
  header: EncodedObjectHeader,
  payload: Uint8Array,
): OpaqueObject {
  return {
    groupId: header.groupId,
    objectId: header.objectId,
    subgroupId: header.objectId,
    priority: priorityToMoq(header.priority),
    properties: mediaProperties(header),
    status: 0,
    payload: new Uint8Array(payload),
  };
}
/** Key-Value-Pair delta encoding needs ascending types; zero timestamps mean unknown. */
function mediaProperties(header: EncodedObjectHeader): Property[] {
  const entries: [bigint, bigint | undefined][] = [
    [4n, header.priority === "audio" ? 200n : header.priority === "video_delta" ? 350n : 1_000n],
    [LOC_TIMESTAMP_PROPERTY, nonzero(header.captureTimestampUs)],
    [MOQCAST_DURATION_PROPERTY, header.durationUs],
    [MOQCAST_ENCODE_TIMESTAMP_PROPERTY, nonzero(header.encodeTimestampUs)],
    [MOQCAST_SEND_TIMESTAMP_PROPERTY, nonzero(header.sendTimestampUs)],
  ];
  return entries.flatMap(([type, value]) => (value === undefined ? [] : [{ type, value }]));
}
function nonzero(value: bigint) {
  return value > 0n ? value : undefined;
}
function propertyNumber(properties: Property[], type: bigint) {
  const value = properties.find((property) => property.type === type)?.value;
  if (typeof value !== "bigint") return undefined;
  if (value > BigInt(Number.MAX_SAFE_INTEGER))
    throw new Error("media property exceeds safe integer range");
  return Number(value);
}
export function decodeStandardMedia(object: OpaqueObject, alias: bigint) {
  if (object.status !== 0) return undefined;
  if (alias > BigInt(Number.MAX_SAFE_INTEGER))
    throw new Error("media track alias exceeds safe integer range");
  const priority = priorityFromMoq(object.priority);
  const property = (type: bigint) => propertyNumber(object.properties, type);
  return {
    trackAlias: Number(alias), groupId: object.groupId, objectId: object.objectId,
    priority, payloadKind: priority === "audio" ? "encoded_audio_batch" : "encoded_video_chunk",
    captureTimestampUs: property(LOC_TIMESTAMP_PROPERTY) ?? 0,
    encodeTimestampUs: property(MOQCAST_ENCODE_TIMESTAMP_PROPERTY) ?? 0,
    sendTimestampUs: property(MOQCAST_SEND_TIMESTAMP_PROPERTY) ?? 0,
    // Relay timing is not carried on the wire.
    relayIngestTimestampUs: 0, relayFanoutTimestampUs: 0,
    durationUs: property(MOQCAST_DURATION_PROPERTY),
    payloadLen: object.payload.byteLength, payload: object.payload,
  } satisfies DecodedMoqtObject;
}
export function encodeOpaqueSubgroup(object: OpaqueObject, alias: bigint) {
  const encoder = new SubgroupEncoder({
    trackAlias: alias,
    groupId: object.groupId,
    subgroupMode: "explicit",
    subgroupId: object.subgroupId ?? object.objectId,
    priority: object.priority,
    properties: object.properties.length > 0,
    endOfGroup: false,
    firstObject: false,
  });
  return concatBytes(encoder.encodeHeader(), encoder.encodeObject(object));
}
export function encodeOpaqueDatagram(object: OpaqueObject, alias: bigint) {
  return encodeDatagram({
    ...object,
    trackAlias: alias,
    endOfGroup: false,
    defaultPriority: false,
    zeroObjectId: false,
    statusOnly: object.status !== 0,
  });
}

const responseReaders = new WeakMap<
  ReadableStream<Uint8Array>,
  ReadableStreamDefaultReader<Uint8Array>
>();
export function cancelStandardResponse(
  stream: ReadableStream<Uint8Array>,
  reason: string,
) {
  const reader = responseReaders.get(stream);
  return reader
    ? reader.cancel(reason).catch(() => undefined)
    : stream.cancel(reason).catch(() => undefined);
}

/** Reads exactly one response frame, including fragmented varint headers. */
export async function readStandardResponse(
  stream: ReadableStream<Uint8Array>,
): Promise<StandardControl> {
  const reader = stream.getReader();
  const decoder = new ControlDecoder();
  let succeeded = false;
  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) throw new Error("MOQT request closed before response");
      const frames = decoder.push(value);
      if (!frames.length) continue;
      if (frames.length !== 1)
        throw new Error("unexpected additional MOQT response");
      decoder.finish();
      if (frames[0].type === ControlType.RequestError)
        throw new Error("MOQT request rejected");
      const message = decodeStandardControl(frames[0]);
      succeeded = true;
      responseReaders.set(stream, reader);
      // Retain the receive half and drain request updates until cancellation/FIN.
      void (async () => {
        try {
          while (!(await reader.read()).done) {
            /* Endpoint has no request-update callbacks. */
          }
        } catch {
          /* Stream reset terminates only this request. */
        } finally {
          responseReaders.delete(stream);
          reader.releaseLock();
        }
      })();
      return message;
    }
  } finally {
    if (!succeeded) void reader.cancel().catch(() => undefined);
    if (!succeeded) reader.releaseLock();
  }
}

export async function initializeStandardSession(transport: WebTransport) {
  const writer = (await transport.createUnidirectionalStream()).getWriter();
  let reader: ReadableStreamDefaultReader<Uint8Array> | undefined;
  try {
    await writer.write(
      encodeStandardControl({
        kind: "setup",
        options: [
          { type: 7n, value: new TextEncoder().encode("moqcast-web/0.1") },
        ],
      }),
    );
    const streams = transport.incomingUnidirectionalStreams.getReader();
    let stream: ReadableStream<Uint8Array>;
    try {
      const result = await streams.read();
      if (result.done)
        throw new Error("Relay did not open a MOQT control stream");
      stream = result.value;
    } finally {
      streams.releaseLock();
    }
    reader = stream.getReader();
    const decoder = new ControlDecoder();
    while (true) {
      const result = await reader.read();
      if (result.done) throw new Error("Relay closed before SETUP");
      const frames = decoder.push(result.value);
      if (!frames.length) continue;
      if (
        frames.length !== 1 ||
        decodeStandardControl(frames[0]).kind !== "setup"
      )
        throw new Error("invalid MOQT SETUP");
      decoder.finish();
      return { writer, reader };
    }
  } catch (error) {
    void writer.abort(error).catch(() => undefined);
    writer.releaseLock();
    if (reader) {
      void reader.cancel(error).catch(() => undefined);
      reader.releaseLock();
    }
    throw error;
  }
}

export function encodeStandardPublishDone(streamCount: number) {
  return encodeStandardControl({
    kind: "publish-done",
    statusCode: 2n,
    streamCount: BigInt(streamCount),
    reason: "publisher finished",
  });
}
