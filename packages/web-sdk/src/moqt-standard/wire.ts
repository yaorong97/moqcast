/** MOQT draft-23 wire primitives, binary reader/writer, namespaces, properties, and incremental framing.
 * Normative source: https://www.ietf.org/archive/id/draft-ietf-moq-transport-23.txt §§1.4, 8.1, 10.2.
 */
import { objectStatus, wireLimits } from "../generated/moqt-constants";

export const DRAFT23 = "draft-ietf-moq-transport-23";
export const MAX_U64 = (1n << 64n) - 1n;
export type Namespace = readonly Uint8Array[];
export type FullTrackName = { namespace: Namespace; name: Uint8Array };
export type Location = { groupId: bigint; objectId: bigint };
export type Property = { type: bigint; value: bigint | Uint8Array };
export type ObjectStatus = (typeof objectStatus)[keyof typeof objectStatus];
export type OpaqueObject = Location & {
  subgroupId?: bigint;
  priority: number;
  properties: Property[];
  status: ObjectStatus;
  payload: Uint8Array;
};

export class MoqtProtocolError extends Error {}
class Incomplete extends Error {}

export function fail(message: string): never {
  throw new MoqtProtocolError(message);
}

export function u64(value: bigint): bigint {
  if (typeof value !== "bigint" || value < 0n || value > MAX_U64)
    fail("integer outside unsigned 64-bit range");
  return value;
}

export function byte(value: number): number {
  if (!Number.isInteger(value) || value < 0 || value > 255) fail("invalid uint8");
  return value;
}

export function size(value: bigint, maximum = Number.MAX_SAFE_INTEGER): number {
  if (value > BigInt(maximum)) fail("length exceeds limit");
  return Number(value);
}

export function concatBytes(...chunks: readonly Uint8Array[]): Uint8Array {
  const out = new Uint8Array(chunks.reduce((n, c) => n + c.length, 0));
  let offset = 0;
  for (const chunk of chunks) {
    out.set(chunk, offset);
    offset += chunk.length;
  }
  return out;
}

/** MOQT vi64 is NOT a QUIC varint: leading-one length, 1–9 bytes (§8.1). */
export function encodeVarint(value: bigint): Uint8Array {
  u64(value);
  let length = 1;
  while (length < 9 && value >= 1n << BigInt(length * 7)) length++;
  const out = new Uint8Array(length);
  for (let i = length - 1; i > 0; i--) {
    out[i] = Number(value & 255n);
    value >>= 8n;
  }
  out[0] = length === 9 ? 255 : ((255 << (9 - length)) & 255) | Number(value);
  return out;
}

export function readVarint(bytes: Uint8Array, offset = 0): { value: bigint; offset: number } {
  if (!Number.isInteger(offset) || offset < 0) fail("invalid offset");
  const r = new Reader(bytes, offset);
  try {
    const value = r.vi();
    return { value, offset: r.offset };
  } catch (error) {
    if (error instanceof Incomplete) fail("truncated vi64");
    throw error;
  }
}

export class Writer {
  chunks: Uint8Array[] = [];
  vi(value: bigint) {
    this.chunks.push(encodeVarint(value));
  }
  u8(value: number) {
    this.chunks.push(Uint8Array.of(byte(value)));
  }
  bytes(value: Uint8Array) {
    this.chunks.push(value);
  }
  blob(value: Uint8Array) {
    this.vi(BigInt(value.length));
    this.bytes(value);
  }
  location(value: Location) {
    this.vi(value.groupId);
    this.vi(value.objectId);
  }
  finish() {
    return concatBytes(...this.chunks);
  }
}

export class Reader {
  constructor(
    readonly bytes: Uint8Array,
    public offset = 0,
    readonly maxBlobBytes = Number.MAX_SAFE_INTEGER,
  ) {}
  take(length: number): Uint8Array {
    if (this.offset + length > this.bytes.length) throw new Incomplete();
    const value = this.bytes.slice(this.offset, this.offset + length);
    this.offset += length;
    return value;
  }
  u8(): number {
    if (this.offset >= this.bytes.length) throw new Incomplete();
    return this.bytes[this.offset++];
  }
  vi(): bigint {
    const first = this.u8();
    let leading = 0;
    while (leading < 8 && first & (128 >> leading)) leading++;
    let value = BigInt(first & (127 >> leading));
    for (let i = 0; i < leading; i++) value = (value << 8n) | BigInt(this.u8());
    return value;
  }
  blob(maximum = Number.MAX_SAFE_INTEGER) {
    return this.take(size(this.vi(), Math.min(maximum, this.maxBlobBytes)));
  }
  location(): Location {
    return { groupId: this.vi(), objectId: this.vi() };
  }
  end() {
    if (this.offset !== this.bytes.length) fail("trailing bytes");
  }
}

export function complete<T>(bytes: Uint8Array, parse: (r: Reader) => T): T {
  const r = new Reader(bytes);
  try {
    const result = parse(r);
    r.end();
    return result;
  } catch (error) {
    if (error instanceof Incomplete) fail("truncated message");
    throw error;
  }
}

function validateNamespace(namespace: Namespace) {
  if (
    namespace.length > wireLimits.MAX_NAMESPACE_FIELDS ||
    namespace.some((c) => !c.length) ||
    namespace.reduce((n, c) => n + c.length, 0) > wireLimits.MAX_FULL_TRACK_NAME_BYTES
  )
    fail("invalid namespace");
}

export function writeNamespace(w: Writer, namespace: Namespace) {
  validateNamespace(namespace);
  w.vi(BigInt(namespace.length));
  for (const c of namespace) w.blob(c);
}

export function parseNamespace(r: Reader): Uint8Array[] {
  const count = size(r.vi(), wireLimits.MAX_NAMESPACE_FIELDS);
  const namespace: Uint8Array[] = [];
  let total = 0;
  for (let i = 0; i < count; i++) {
    const c = r.blob(wireLimits.MAX_FULL_TRACK_NAME_BYTES - total);
    if (!c.length) fail("empty namespace component");
    total += c.length;
    namespace.push(c);
  }
  return namespace;
}

export function writeTrack(w: Writer, track: FullTrackName) {
  if (!track.name.length) fail("empty track name");
  if (
    track.namespace.reduce((n, c) => n + c.length, 0) + track.name.length >
    wireLimits.MAX_FULL_TRACK_NAME_BYTES
  )
    fail("full track name too long");
  writeNamespace(w, track.namespace);
  w.blob(track.name);
}

export function parseTrack(r: Reader): FullTrackName {
  const namespace = parseNamespace(r);
  const name = r.blob(
    wireLimits.MAX_FULL_TRACK_NAME_BYTES - namespace.reduce((n, c) => n + c.length, 0),
  );
  if (!name.length) fail("empty track name");
  return { namespace, name };
}

export function encodeNamespace(namespace: Namespace) {
  const w = new Writer();
  writeNamespace(w, namespace);
  return w.finish();
}

export function decodeNamespace(bytes: Uint8Array) {
  return complete(bytes, parseNamespace);
}

export function encodeFullTrackName(track: FullTrackName) {
  const w = new Writer();
  writeTrack(w, track);
  return w.finish();
}

export function decodeFullTrackName(bytes: Uint8Array) {
  return complete(bytes, parseTrack);
}

/** Key types are delta-coded; value parity uses the absolute type, not the delta (§1.4.3). */
export function encodeProperties(properties: readonly Property[]): Uint8Array {
  const w = new Writer();
  let previous = 0n;
  for (const p of properties) {
    u64(p.type);
    if (p.type < previous) fail("properties not ordered");
    w.vi(p.type - previous);
    previous = p.type;
    if (p.type & 1n) {
      if (!(p.value instanceof Uint8Array) || p.value.length > wireLimits.MAX_PROPERTY_VALUE_BYTES)
        fail("invalid byte property");
      w.blob(p.value);
    } else {
      if (typeof p.value !== "bigint") fail("invalid integer property");
      w.vi(p.value);
    }
  }
  return w.finish();
}

export function decodeProperties(bytes: Uint8Array, maxItems = 4096): Property[] {
  if (!Number.isSafeInteger(maxItems) || maxItems < 1) fail("invalid property item limit");
  return complete(bytes, (r) => {
    const properties: Property[] = [];
    let previous = 0n;
    while (r.offset < bytes.length) {
      if (properties.length >= maxItems) fail("property item limit exceeded");
      const type = u64(previous + r.vi());
      previous = type;
      properties.push({
        type,
        value: type & 1n ? r.blob(wireLimits.MAX_PROPERTY_VALUE_BYTES) : r.vi(),
      });
    }
    return properties;
  });
}

export function writeObjectProperties(w: Writer, properties: readonly Property[]) {
  w.blob(encodeProperties(properties));
}

export function parseObjectProperties(r: Reader): Property[] {
  return decodeProperties(r.blob());
}

export function status(value: bigint): ObjectStatus {
  const code = Number(value);
  if (
    code === objectStatus.NORMAL ||
    code === objectStatus.END_OF_GROUP ||
    code === objectStatus.END_OF_TRACK
  )
    return code;
  return fail("invalid object status");
}

export function validateObject(object: Pick<OpaqueObject, "status" | "payload" | "properties">) {
  status(BigInt(object.status));
  if (object.status !== objectStatus.NORMAL && (object.payload.length || object.properties.length))
    fail("non-normal status has payload or properties");
}

/** Transactional incremental parsing. A partial record never advances semantic state.
 * maxBufferedBytes bounds retained input; transport callers should feed bounded chunks.
 */
export abstract class Incremental<T> {
  private buffer: Uint8Array = new Uint8Array(0);
  private closed = false;
  private failed = false;
  constructor(
    readonly maxBufferedBytes = 16 * 1024 * 1024,
    readonly maxItemsPerPush = 4096,
  ) {
    if (!Number.isSafeInteger(maxBufferedBytes) || maxBufferedBytes < 1)
      fail("invalid buffer limit");
    if (!Number.isSafeInteger(maxItemsPerPush) || maxItemsPerPush < 1) fail("invalid item limit");
  }
  protected abstract parse(r: Reader): T;
  protected abstract commit(event: T): void;
  protected abstract checkFinished(): void;
  push(chunk: Uint8Array): T[] {
    if (this.closed || this.failed) fail("decoder is closed");
    try {
      if (this.buffer.length + chunk.length > this.maxBufferedBytes)
        fail("incremental buffer limit exceeded");
      this.buffer = concatBytes(this.buffer, chunk);
      const events: T[] = [];
      let offset = 0;
      while (offset < this.buffer.length) {
        if (events.length >= this.maxItemsPerPush) fail("records per push limit exceeded");
        const r = new Reader(this.buffer, offset, this.maxBufferedBytes);
        let event: T;
        try {
          event = this.parse(r);
        } catch (error) {
          if (error instanceof Incomplete) break;
          throw error;
        }
        this.commit(event);
        events.push(event);
        offset = r.offset;
      }
      this.buffer = this.buffer.slice(offset);
      return events;
    } catch (error) {
      this.failed = true;
      throw error;
    }
  }
  finish(): void {
    if (this.closed || this.failed) fail("decoder is closed");
    this.closed = true;
    if (this.buffer.length) fail("truncated stream");
    this.checkFinished();
  }
}
