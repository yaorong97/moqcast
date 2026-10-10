import {
  MOQ_APPLICATION_PAYLOAD_VERSION,
  MOQ_FETCH,
  MOQ_FETCH_HEADER,
  MOQ_FETCH_OK,
  MOQ_NO_DURATION,
  MOQ_OBJECT_DATAGRAM,
  MOQ_PUBLISH_DONE,
  MOQ_REQUEST_ERROR,
  MOQ_REQUEST_OK,
  MOQ_SETUP,
  MOQ_SUBGROUP_HEADER,
  MOQ_SUBSCRIBE_OK,
  payloadKindToWire,
  priorityFromMoq,
  priorityToMoq,
  wireToPayloadKind,
  type ObjectPriority,
  type PayloadKind,
} from "./media-protocol";
import type { Namespace, SessionResponse } from "./types";

export type EncodedObjectHeader = {
  track: string;
  groupId: bigint;
  objectId: bigint;
  sequence: bigint;
  captureTimestampUs: bigint;
  encodeTimestampUs: bigint;
  sendTimestampUs: bigint;
  durationUs?: bigint;
  priority: ObjectPriority;
  payloadKind: PayloadKind;
};

export type DecodedMoqtObject = {
  trackAlias: number;
  groupId: bigint;
  objectId: bigint;
  priority: ObjectPriority;
  payloadKind: PayloadKind;
  sequence: number;
  captureTimestampUs: number;
  encodeTimestampUs: number;
  sendTimestampUs: number;
  relayIngestTimestampUs: number;
  relayFanoutTimestampUs: number;
  durationUs?: number;
  payloadLen: number;
  payload: Uint8Array;
};

export function appendBytes(left: Uint8Array, right: Uint8Array<ArrayBufferLike>): Uint8Array {
  if (left.byteLength === 0) {
    return new Uint8Array(right);
  }
  const output = new Uint8Array(left.byteLength + right.byteLength);
  output.set(left, 0);
  output.set(right, left.byteLength);
  return output;
}

export function writeVarint(value: bigint, output: number[]) {
  if (value < 64n) output.push(Number(value));
  else if (value < 16384n) output.push(Number((value >> 8n) | 0x40n), Number(value & 0xffn));
  else if (value < 1073741824n) {
    output.push(Number((value >> 24n) | 0x80n), Number((value >> 16n) & 0xffn), Number((value >> 8n) & 0xffn), Number(value & 0xffn));
  } else {
    output.push(Number((value >> 56n) | 0xc0n), Number((value >> 48n) & 0xffn), Number((value >> 40n) & 0xffn), Number((value >> 32n) & 0xffn), Number((value >> 24n) & 0xffn), Number((value >> 16n) & 0xffn), Number((value >> 8n) & 0xffn), Number(value & 0xffn));
  }
}

export function readVarint(bytes: Uint8Array, offset: number) {
  const first = bytes[offset];
  if (first === undefined) throw new Error("truncated MOQT varint");
  const length = 1 << (first >> 6);
  if (offset + length > bytes.byteLength) throw new Error("truncated MOQT varint");
  let value = BigInt(first & 0x3f);
  for (let i = 1; i < length; i += 1) {
    value = (value << 8n) | BigInt(bytes[offset + i]);
  }
  return { value, offset: offset + length };
}

export function encodeMoqtSetup(implementation: string) {
  const implementationBytes = new TextEncoder().encode(implementation);
  const body: number[] = [];
  writeVarint(7n, body);
  writeVarint(BigInt(implementationBytes.byteLength), body);
  body.push(...implementationBytes);
  const output: number[] = [];
  writeVarint(BigInt(MOQ_SETUP), output);
  output.push((body.length >> 8) & 0xff, body.length & 0xff, ...body);
  return new Uint8Array(output);
}

export function decodeMoqtSetup(bytes: Uint8Array) {
  let cursor = readVarint(bytes, 0);
  if (cursor.value !== BigInt(MOQ_SETUP)) throw new Error("Relay control stream 未以 MOQT SETUP 开始");
  if (cursor.offset + 2 > bytes.byteLength) throw new Error("截断的 MOQT SETUP");
  const length = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getUint16(cursor.offset, false);
  cursor.offset += 2;
  const end = cursor.offset + length;
  let previousType = 0n;
  while (cursor.offset < end) {
    const delta = readVarint(bytes, cursor.offset);
    cursor = delta;
    const type = previousType + delta.value;
    previousType = type;
    if (type & 1n) {
      const valueLength = readVarint(bytes, cursor.offset);
      cursor = valueLength;
      cursor.offset += Number(valueLength.value);
      if (cursor.offset > end) throw new Error("截断的 MOQT SETUP option");
    } else {
      cursor = readVarint(bytes, cursor.offset);
    }
  }
  if (cursor.offset !== end || end !== bytes.byteLength) throw new Error("无效的 MOQT SETUP");
}

export async function initializeMoqtSession(transport: WebTransport, implementation = "moqcast-web/0.1") {
  const stream = await transport.createUnidirectionalStream();
  const writer = stream.getWriter();
  await writer.write(encodeMoqtSetup(implementation));

  const incoming = transport.incomingUnidirectionalStreams.getReader();
  const { done, value } = await incoming.read();
  incoming.releaseLock();
  if (done || !value) throw new Error("Relay 未建立 MOQT control stream");
  const reader = value.getReader();
  decodeMoqtSetup(await readMoqtSetupMessage(reader));
  return { writer, reader };
}

export async function readMoqtSetupMessage(reader: ReadableStreamDefaultReader<Uint8Array>) {
  let bytes: Uint8Array<ArrayBufferLike> = new Uint8Array(0);
  let expectedLength: number | undefined;
  while (expectedLength === undefined || bytes.byteLength < expectedLength) {
    const { done, value } = await reader.read();
    if (done) throw new Error("Relay 在 SETUP 完成前关闭 control stream");
    bytes = appendBytes(bytes, new Uint8Array(value));
    if (bytes.byteLength >= 1) {
      const type = readVarint(bytes, 0);
      if (bytes.byteLength >= type.offset + 2) {
        const bodyLength = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getUint16(type.offset, false);
        expectedLength = type.offset + 2 + bodyLength;
      }
    }
  }
  if (bytes.byteLength !== expectedLength) throw new Error("MOQT control stream 在 SETUP 后携带未支持的消息");
  return new Uint8Array(bytes);
}

export function moqtNamespaceFields(namespace: Namespace) {
  return ["tenant", namespace.tenant_id, "room", namespace.room_id, "publisher", namespace.publisher_id];
}

export function encodeRequest(type: number, requestId: number, namespace: Namespace, track: string, alias?: number) {
  const body: number[] = [];
  writeVarint(BigInt(requestId), body);
  const fields = moqtNamespaceFields(namespace);
  writeVarint(BigInt(fields.length), body);
  for (const field of fields) {
    const bytes = new TextEncoder().encode(field);
    writeVarint(BigInt(bytes.byteLength), body);
    body.push(...bytes);
  }
  const trackBytes = new TextEncoder().encode(track);
  writeVarint(BigInt(trackBytes.byteLength), body);
  body.push(...trackBytes);
  if (alias !== undefined) writeVarint(BigInt(alias), body);
  writeVarint(0n, body);
  const output: number[] = [];
  writeVarint(BigInt(type), output);
  output.push((body.length >> 8) & 0xff, body.length & 0xff, ...body);
  return new Uint8Array(output);
}

export function encodeMoqtSubgroup(header: EncodedObjectHeader, alias: number, payload: Uint8Array) {
  const app = encodeApplicationPayload(header, payload);
  const prefix: number[] = [];
  writeVarint(BigInt(MOQ_SUBGROUP_HEADER), prefix);
  writeVarint(BigInt(alias), prefix);
  writeVarint(header.groupId, prefix);
  prefix.push(priorityToMoq(header.priority));
  writeVarint(header.objectId, prefix);
  writeVarint(BigInt(app.byteLength), prefix);
  return new Uint8Array([...prefix, ...app]);
}

function encodeApplicationPayload(header: EncodedObjectHeader, payload: Uint8Array) {
  const app = new Uint8Array(58 + payload.byteLength);
  const appView = new DataView(app.buffer);
  appView.setUint8(0, MOQ_APPLICATION_PAYLOAD_VERSION);
  appView.setUint8(1, payloadKindToWire(header.payloadKind));
  appView.setBigUint64(2, header.sequence, false);
  appView.setBigUint64(10, header.captureTimestampUs, false);
  appView.setBigUint64(18, header.encodeTimestampUs, false);
  appView.setBigUint64(26, header.sendTimestampUs, false);
  appView.setBigUint64(34, 0n, false);
  appView.setBigUint64(42, 0n, false);
  appView.setBigUint64(50, header.durationUs ?? MOQ_NO_DURATION, false);
  app.set(payload, 58);
  return app;
}

export function encodeMoqtObjectDatagram(header: EncodedObjectHeader, alias: number, payload: Uint8Array) {
  const subgroup = encodeMoqtSubgroup(header, alias, payload);
  let cursor = readVarint(subgroup, 0);
  cursor = readVarint(subgroup, cursor.offset);
  cursor = readVarint(subgroup, cursor.offset);
  const priority = subgroup[cursor.offset++];
  cursor = readVarint(subgroup, cursor.offset);
  const appLength = readVarint(subgroup, cursor.offset);
  const app = subgroup.slice(appLength.offset, appLength.offset + Number(appLength.value));
  const prefix: number[] = [];
  writeVarint(BigInt(MOQ_OBJECT_DATAGRAM), prefix);
  writeVarint(BigInt(alias), prefix);
  writeVarint(header.groupId, prefix);
  writeVarint(header.objectId, prefix);
  prefix.push(priority);
  return new Uint8Array([...prefix, ...app]);
}

export function decodeMoqtSubgroup(bytes: Uint8Array) {
  const decoded = decodeMoqtSubgroupPrefix(bytes);
  if (decoded.consumed !== bytes.byteLength) throw new Error("MOQT subgroup stream contains trailing bytes");
  return decoded.object;
}

export function decodeMoqtSubgroupPrefix(bytes: Uint8Array) {
  let cursor = readVarint(bytes, 0);
  if (cursor.value !== BigInt(MOQ_SUBGROUP_HEADER)) throw new Error("unsupported MOQT subgroup header");
  cursor = readVarint(bytes, cursor.offset);
  const trackAlias = Number(cursor.value);
  cursor = readVarint(bytes, cursor.offset);
  const groupId = cursor.value;
  const priority = priorityFromMoq(bytes[cursor.offset++]);
  cursor = readVarint(bytes, cursor.offset);
  const objectId = cursor.value;
  cursor = readVarint(bytes, cursor.offset);
  const length = Number(cursor.value);
  if (cursor.offset + length > bytes.byteLength) throw new Error("incomplete MOQT subgroup");
  const app = bytes.slice(cursor.offset, cursor.offset + length);
  return {
    consumed: cursor.offset + length,
    object: decodeApplicationPayload(app, trackAlias, groupId, objectId, priority),
  };
}

export function decodeMoqtObjectDatagram(bytes: Uint8Array) {
  let cursor = readVarint(bytes, 0);
  if (cursor.value !== BigInt(MOQ_OBJECT_DATAGRAM)) throw new Error("unsupported MOQT object datagram");
  cursor = readVarint(bytes, cursor.offset);
  const trackAlias = Number(cursor.value);
  cursor = readVarint(bytes, cursor.offset);
  const groupId = cursor.value;
  cursor = readVarint(bytes, cursor.offset);
  const objectId = cursor.value;
  const priority = priorityFromMoq(bytes[cursor.offset++]);
  const app = bytes.slice(cursor.offset);
  return decodeApplicationPayload(app, trackAlias, groupId, objectId, priority);
}

function decodeApplicationPayload(
  app: Uint8Array,
  trackAlias: number,
  groupId: bigint,
  objectId: bigint,
  priority: ObjectPriority,
): DecodedMoqtObject {
  const version = app[0];
  if (app.byteLength < 58 || version !== 3) {
    throw new Error("invalid MOQT application payload");
  }
  const view = new DataView(app.buffer, app.byteOffset, app.byteLength);
  const headerBytes = 58;
  if (app.byteLength < headerBytes) throw new Error("invalid MOQT application payload");
  const sendTimestampUs = Number(view.getBigUint64(26, false));
  const relayIngestTimestampUs = Number(view.getBigUint64(34, false));
  const relayFanoutTimestampUs = Number(view.getBigUint64(42, false));
  const duration = view.getBigUint64(50, false);
  return {
    trackAlias,
    groupId,
    objectId,
    priority,
    payloadKind: wireToPayloadKind(app[1]),
    sequence: Number(view.getBigUint64(2, false)),
    captureTimestampUs: Number(view.getBigUint64(10, false)),
    encodeTimestampUs: Number(view.getBigUint64(18, false)),
    sendTimestampUs,
    relayIngestTimestampUs,
    relayFanoutTimestampUs,
    durationUs: duration === MOQ_NO_DURATION ? undefined : Number(duration),
    payloadLen: app.byteLength - headerBytes,
    payload: app.slice(headerBytes),
  };
}

export function decodeMoqtFetchObjectPrefix(bytes: Uint8Array) {
  let cursor = readVarint(bytes, 0);
  if (cursor.value !== 0x1fn) throw new Error("unsupported MOQT FETCH serialization flags");
  cursor = readVarint(bytes, cursor.offset);
  const groupId = cursor.value;
  cursor = readVarint(bytes, cursor.offset);
  cursor = readVarint(bytes, cursor.offset);
  const objectId = cursor.value;
  const priority = priorityFromMoq(bytes[cursor.offset++]);
  cursor = readVarint(bytes, cursor.offset);
  const appLength = Number(cursor.value);
  const end = cursor.offset + appLength;
  if (end > bytes.byteLength) throw new Error("incomplete MOQT FETCH payload");
  const app = bytes.slice(cursor.offset, end);
  return {
    consumed: end,
    object: decodeApplicationPayload(app, undefined as unknown as number, groupId, objectId, priority),
  };
}

export function decodeMoqtFetchStream(bytes: Uint8Array) {
  let cursor = readVarint(bytes, 0);
  if (cursor.value !== BigInt(MOQ_FETCH_HEADER)) throw new Error("unsupported MOQT FETCH_HEADER");
  cursor = readVarint(bytes, cursor.offset);
  const requestId = Number(cursor.value);
  const objects: Array<ReturnType<typeof decodeMoqtSubgroup>> = [];
  while (cursor.offset < bytes.byteLength) {
    const decoded = decodeMoqtFetchObjectPrefix(bytes.slice(cursor.offset));
    cursor = { value: cursor.value, offset: cursor.offset + decoded.consumed };
    objects.push(decoded.object);
  }
  return { requestId, objects };
}

export function encodeJoiningFetch(requestId: number, joiningRequestId: number) {
  const body: number[] = [];
  writeVarint(BigInt(requestId), body);
  writeVarint(2n, body);
  writeVarint(BigInt(joiningRequestId), body);
  writeVarint(0n, body);
  writeVarint(0n, body);
  const output: number[] = [];
  writeVarint(BigInt(MOQ_FETCH), output);
  output.push((body.length >> 8) & 0xff, body.length & 0xff, ...body);
  return new Uint8Array(output);
}

export function decodeFetchOk(bytes: Uint8Array) {
  let cursor = readVarint(bytes, 0);
  if (cursor.value !== BigInt(MOQ_FETCH_OK) || cursor.offset + 2 > bytes.byteLength) {
    if (cursor.value === BigInt(MOQ_REQUEST_ERROR)) throw new Error(requestErrorText(bytes));
    throw new Error("Relay 未返回 MOQT FETCH_OK");
  }
  const end = cursor.offset + 2 + new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getUint16(cursor.offset, false);
  cursor.offset += 2;
  const endOfTrack = bytes[cursor.offset++];
  if (endOfTrack !== 0 && endOfTrack !== 1) throw new Error("无效的 MOQT FETCH_OK");
  cursor = readVarint(bytes, cursor.offset);
  cursor = readVarint(bytes, cursor.offset);
  cursor = readVarint(bytes, cursor.offset);
  if (cursor.value !== 0n || cursor.offset !== end) throw new Error("不支持带参数的 MOQT FETCH_OK");
}

export async function requestJoiningFetch(
  transport: WebTransport,
  requestId: number,
  joiningRequestId: number,
) {
  const request = await transport.createBidirectionalStream();
  const writer = request.writable.getWriter();
  try {
    await writer.write(encodeJoiningFetch(requestId, joiningRequestId));
    await writer.close();
    decodeFetchOk(await readCompleteStream(request.readable));
  } finally {
    writer.releaseLock();
  }
}

export async function readSubscribeOk(stream: ReadableStream<Uint8Array>) {
  const bytes = await readMoqtControlMessage(stream);
  let cursor = readVarint(bytes, 0);
  if (cursor.value === BigInt(MOQ_REQUEST_ERROR)) throw new Error(requestErrorText(bytes));
  if (cursor.value !== BigInt(MOQ_SUBSCRIBE_OK)) throw new Error("Relay 未返回 MOQT SUBSCRIBE_OK");
  if (cursor.offset + 2 > bytes.byteLength) throw new Error("截断的 MOQT SUBSCRIBE_OK");
  const bodyEnd = cursor.offset + 2 + new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getUint16(cursor.offset, false);
  cursor.offset += 2;
  cursor = readVarint(bytes, cursor.offset);
  const alias = Number(cursor.value);
  cursor = readVarint(bytes, cursor.offset);
  if (cursor.value !== 0n || cursor.offset !== bodyEnd) throw new Error("不支持带参数的 MOQT SUBSCRIBE_OK");
  return alias;
}

export async function readMoqtControlMessage(stream: ReadableStream<Uint8Array>) {
  const reader = stream.getReader();
  let bytes: Uint8Array<ArrayBufferLike> = new Uint8Array(0);
  let expectedLength: number | undefined;
  let handedOff = false;
  try {
    while (expectedLength === undefined || bytes.byteLength < expectedLength) {
      const { done, value } = await reader.read();
      if (done) throw new Error("MOQT response ended before its first control message");
      bytes = appendBytes(bytes, new Uint8Array(value));
      if (bytes.byteLength >= 1) {
        const type = readVarint(bytes, 0);
        if (bytes.byteLength >= type.offset + 2) {
          const length = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getUint16(type.offset, false);
          expectedLength = type.offset + 2 + length;
        }
      }
    }
    const result = bytes.slice(0, expectedLength);
    handedOff = true;
    // The owning connection reports transport failures. Retiring it also rejects
    // this background read; consume that rejection after the reader is released.
    void drainSubscriptionResponse(reader, bytes.slice(expectedLength)).catch(() => undefined);
    return result;
  } finally {
    if (!handedOff) reader.releaseLock();
  }
}

async function drainSubscriptionResponse(
  reader: ReadableStreamDefaultReader<Uint8Array>,
  initial: Uint8Array<ArrayBufferLike>,
) {
  let buffered: Uint8Array<ArrayBufferLike> = new Uint8Array(initial);
  try {
    for (;;) {
      if (buffered.byteLength >= 1) {
        const type = readVarint(buffered, 0);
        if (buffered.byteLength >= type.offset + 2) {
          const length = new DataView(buffered.buffer, buffered.byteOffset, buffered.byteLength).getUint16(type.offset, false);
          const end = type.offset + 2 + length;
          if (buffered.byteLength >= end) {
            buffered = buffered.slice(end);
            if (type.value === BigInt(MOQ_PUBLISH_DONE) || type.value === BigInt(MOQ_REQUEST_ERROR)) {
              return;
            }
            continue;
          }
        }
      }
      const { done, value } = await reader.read();
      if (done) return;
      buffered = appendBytes(buffered, new Uint8Array(value));
    }
  } finally {
    reader.releaseLock();
  }
}

export async function readCompleteStream(stream: ReadableStream<Uint8Array>) {
  const reader = stream.getReader();
  let bytes: Uint8Array<ArrayBufferLike> = new Uint8Array(0);
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) return bytes;
      if (bytes.byteLength + value.byteLength > 16 * 1024 * 1024)
        throw new Error("MOQT stream exceeds 16 MiB limit");
      bytes = appendBytes(bytes, new Uint8Array(value));
    }
  } catch (error) {
    void reader.cancel(error).catch(() => undefined);
    throw error;
  } finally {
    reader.releaseLock();
  }
}

export function decodeRequestError(bytes: Uint8Array) {
  let cursor = readVarint(bytes, 0);
  if (cursor.value !== BigInt(MOQ_REQUEST_ERROR) || cursor.offset + 2 > bytes.byteLength) {
    throw new Error("响应既不是 MOQT 成功消息，也不是 REQUEST_ERROR");
  }
  const end = cursor.offset + 2 + new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getUint16(cursor.offset, false);
  cursor.offset += 2;
  cursor = readVarint(bytes, cursor.offset);
  const code = cursor.value;
  cursor = readVarint(bytes, cursor.offset);
  const retryInterval = cursor.value;
  cursor = readVarint(bytes, cursor.offset);
  const reasonLength = Number(cursor.value);
  if (cursor.offset + reasonLength !== end || end !== bytes.byteLength) throw new Error("截断的 MOQT REQUEST_ERROR");
  const reason = new TextDecoder().decode(bytes.slice(cursor.offset, end));
  return { code, retryInterval, reason };
}

export function requestErrorText(bytes: Uint8Array) {
  const error = decodeRequestError(bytes);
  return `MOQT REQUEST_ERROR code=0x${error.code.toString(16)}${error.reason ? `: ${error.reason}` : ""}`;
}

export function makeMediaTransportOptions(session?: SessionResponse) {
  const options: WebTransportOptions = {
    allowPooling: false,
    congestionControl: "low-latency",
  };
  if (session?.media_certificate_hash?.length) {
    options.serverCertificateHashes = [
      {
        algorithm: "sha-256",
        value: new Uint8Array(session.media_certificate_hash),
      },
    ];
  }
  return options;
}
