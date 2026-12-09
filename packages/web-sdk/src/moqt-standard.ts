/** Pure, opaque draft-ietf-moq-transport-23 codec.
 * Normative source: https://www.ietf.org/archive/id/draft-ietf-moq-transport-23.txt
 * §§1.4, 2.4–2.5, 10, 11.2–11.4. No endpoint or media-payload interpretation.
 */
import {
  controlType,
  datagramType,
  errorDetail,
  fetchFlags,
  groupOrder,
  locationFilterType,
  objectStatus,
  parameter,
  priority,
  requestError,
  setupOption,
  streamType,
  subgroupType,
  wireLimits,
} from "./generated/moqt-constants";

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
function fail(message: string): never {
  throw new MoqtProtocolError(message);
}
function u64(value: bigint): bigint {
  if (typeof value !== "bigint" || value < 0n || value > MAX_U64)
    fail("integer outside unsigned 64-bit range");
  return value;
}
function byte(value: number): number {
  if (!Number.isInteger(value) || value < 0 || value > 255) fail("invalid uint8");
  return value;
}
function size(value: bigint, maximum = Number.MAX_SAFE_INTEGER): number {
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
class Writer {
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
class Reader {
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
function complete<T>(bytes: Uint8Array, parse: (r: Reader) => T): T {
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
function writeNamespace(w: Writer, namespace: Namespace) {
  validateNamespace(namespace);
  w.vi(BigInt(namespace.length));
  for (const c of namespace) w.blob(c);
}
function parseNamespace(r: Reader): Uint8Array[] {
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
function writeTrack(w: Writer, track: FullTrackName) {
  if (!track.name.length) fail("empty track name");
  if (
    track.namespace.reduce((n, c) => n + c.length, 0) + track.name.length >
    wireLimits.MAX_FULL_TRACK_NAME_BYTES
  )
    fail("full track name too long");
  writeNamespace(w, track.namespace);
  w.blob(track.name);
}
function parseTrack(r: Reader): FullTrackName {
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
function writeObjectProperties(w: Writer, properties: readonly Property[]) {
  w.blob(encodeProperties(properties));
}
function parseObjectProperties(r: Reader): Property[] {
  return decodeProperties(r.blob());
}
function status(value: bigint): ObjectStatus {
  const code = Number(value);
  if (
    code === objectStatus.NORMAL ||
    code === objectStatus.END_OF_GROUP ||
    code === objectStatus.END_OF_TRACK
  )
    return code;
  return fail("invalid object status");
}
function validateObject(object: Pick<OpaqueObject, "status" | "payload" | "properties">) {
  status(BigInt(object.status));
  if (object.status !== objectStatus.NORMAL && (object.payload.length || object.properties.length))
    fail("non-normal status has payload or properties");
}
export type SubgroupHeader = {
  trackAlias: bigint;
  groupId: bigint;
  subgroupMode: "zero" | "first-object" | "explicit";
  subgroupId?: bigint;
  priority?: number;
  properties: boolean;
  endOfGroup: boolean;
  firstObject: boolean;
};
function subgroupHeaderType(h: SubgroupHeader): number {
  return (
    subgroupType.HEADER |
    (h.properties ? subgroupType.PROPERTIES : 0) |
    (h.subgroupMode === "explicit"
      ? subgroupType.ID_EXPLICIT
      : h.subgroupMode === "first-object"
        ? subgroupType.ID_FIRST_OBJECT
        : subgroupType.ID_ZERO) |
    (h.endOfGroup ? subgroupType.END_OF_GROUP : 0) |
    (h.priority === undefined ? subgroupType.OMIT_PRIORITY : 0) |
    (h.firstObject ? subgroupType.FIRST_OBJECT : 0)
  );
}
export function encodeSubgroupHeader(h: SubgroupHeader): Uint8Array {
  const w = new Writer();
  w.vi(BigInt(subgroupHeaderType(h)));
  w.vi(h.trackAlias);
  w.vi(h.groupId);
  if (h.subgroupMode === "explicit") {
    if (h.subgroupId === undefined) fail("missing subgroup ID");
    w.vi(h.subgroupId);
  }
  if (h.priority !== undefined) w.u8(h.priority);
  return w.finish();
}
function parseSubgroupHeader(r: Reader): SubgroupHeader {
  const t = size(r.vi(), subgroupType.TYPE_MASK);
  if (!(t & subgroupType.HEADER) || (t & subgroupType.ID_MASK) === subgroupType.ID_MASK)
    fail("invalid subgroup type");
  const trackAlias = r.vi(),
    groupId = r.vi();
  const subgroupMode =
    (t & subgroupType.ID_MASK) === subgroupType.ID_EXPLICIT
      ? "explicit"
      : (t & subgroupType.ID_MASK) === subgroupType.ID_FIRST_OBJECT
        ? "first-object"
        : "zero";
  const subgroupId = subgroupMode === "explicit" ? r.vi() : undefined;
  const priority = t & subgroupType.OMIT_PRIORITY ? undefined : r.u8();
  return {
    trackAlias,
    groupId,
    subgroupMode,
    subgroupId,
    priority,
    properties: !!(t & subgroupType.PROPERTIES),
    endOfGroup: !!(t & subgroupType.END_OF_GROUP),
    firstObject: !!(t & subgroupType.FIRST_OBJECT),
  };
}
export function decodeSubgroupHeader(bytes: Uint8Array) {
  return complete(bytes, parseSubgroupHeader);
}
export class SubgroupEncoder {
  private previous?: bigint;
  private terminal = false;
  constructor(readonly header: SubgroupHeader) {}
  encodeHeader() {
    return encodeSubgroupHeader(this.header);
  }
  encodeObject(
    object: Pick<OpaqueObject, "objectId" | "payload" | "properties" | "status">,
  ): Uint8Array {
    if (this.terminal) fail("object after terminal status");
    validateObject(object);
    u64(object.objectId);
    const delta =
      this.previous === undefined ? object.objectId : object.objectId - this.previous - 1n;
    const w = new Writer();
    w.vi(delta);
    if (this.header.properties) writeObjectProperties(w, object.properties);
    else if (object.properties.length) fail("properties absent from subgroup header");
    w.blob(object.payload);
    if (!object.payload.length) w.vi(BigInt(object.status));
    const result = w.finish();
    this.previous = object.objectId;
    this.terminal = object.status !== objectStatus.NORMAL;
    return result;
  }
}
/** Transactional incremental parsing. A partial record never advances semantic state.
 * maxBufferedBytes bounds retained input; transport callers should feed bounded chunks.
 */
abstract class Incremental<T> {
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
export type SubgroupEvent =
  { kind: "header"; header: SubgroupHeader } | { kind: "object"; object: OpaqueObject };
export class SubgroupDecoder extends Incremental<SubgroupEvent> {
  header?: SubgroupHeader;
  private previous?: bigint;
  private subgroupId?: bigint;
  private terminal = false;
  constructor(
    readonly defaultPriority: number = priority.DEFAULT_PUBLISHER,
    maxBufferedBytes?: number,
    maxItemsPerPush?: number,
  ) {
    super(maxBufferedBytes, maxItemsPerPush);
    byte(defaultPriority);
  }
  protected parse(r: Reader): SubgroupEvent {
    if (!this.header) return { kind: "header", header: parseSubgroupHeader(r) };
    if (this.terminal) fail("object after terminal status");
    const delta = r.vi(),
      objectId = u64(this.previous === undefined ? delta : this.previous + delta + 1n);
    const properties = this.header.properties ? parseObjectProperties(r) : [];
    const payload = r.blob();
    const code = payload.length ? objectStatus.NORMAL : status(r.vi());
    const object: OpaqueObject = {
      groupId: this.header.groupId,
      objectId,
      subgroupId: this.subgroupId ?? objectId,
      priority: this.header.priority ?? this.defaultPriority,
      properties,
      status: code,
      payload,
    };
    validateObject(object);
    return { kind: "object", object };
  }
  protected commit(event: SubgroupEvent) {
    if (event.kind === "header") {
      this.header = event.header;
      this.subgroupId = event.header.subgroupMode === "zero" ? 0n : event.header.subgroupId;
    } else {
      this.previous = event.object.objectId;
      this.subgroupId = event.object.subgroupId;
      this.terminal = event.object.status !== objectStatus.NORMAL;
    }
  }
  protected checkFinished() {
    if (!this.header) fail("missing subgroup header");
    if (this.previous === undefined) fail("empty subgroup FIN");
  }
}
export type Datagram = OpaqueObject & {
  trackAlias: bigint;
  endOfGroup: boolean;
  defaultPriority: boolean;
  zeroObjectId: boolean;
  statusOnly: boolean;
};
export function encodeDatagram(object: Datagram): Uint8Array {
  validateObject(object);
  if (object.zeroObjectId && object.objectId !== 0n) fail("ZERO_OBJECT_ID with nonzero ID");
  if (object.statusOnly && object.endOfGroup) fail("STATUS with END_OF_GROUP");
  if (!object.statusOnly && object.status !== objectStatus.NORMAL)
    fail("status requires STATUS flag");
  if (object.statusOnly && object.payload.length) fail("status datagram has payload");
  const t =
    (object.properties.length ? datagramType.PROPERTIES : 0) |
    (object.endOfGroup ? datagramType.END_OF_GROUP : 0) |
    (object.zeroObjectId ? datagramType.ZERO_OBJECT_ID : 0) |
    (object.defaultPriority ? datagramType.OMIT_PRIORITY : 0) |
    (object.statusOnly ? datagramType.STATUS : 0);
  const w = new Writer();
  w.vi(BigInt(t));
  w.vi(object.trackAlias);
  w.vi(object.groupId);
  if (!object.zeroObjectId) w.vi(object.objectId);
  if (!object.defaultPriority) w.u8(object.priority);
  if (object.properties.length) writeObjectProperties(w, object.properties);
  if (object.statusOnly) w.vi(BigInt(object.status));
  else w.bytes(object.payload);
  return w.finish();
}
export function decodeDatagram(
  bytes: Uint8Array,
  defaultPriority: number = priority.DEFAULT_PUBLISHER,
): Datagram {
  byte(defaultPriority);
  return complete(bytes, (r) => {
    const t = size(r.vi(), datagramType.TYPE_MASK);
    if (
      t & ~datagramType.TYPE_MASK ||
      (t & datagramType.CONFLICTING_FLAGS) === datagramType.CONFLICTING_FLAGS
    )
      fail("invalid datagram type");
    const trackAlias = r.vi(),
      groupId = r.vi(),
      objectId = t & datagramType.ZERO_OBJECT_ID ? 0n : r.vi(),
      priority = t & datagramType.OMIT_PRIORITY ? defaultPriority : r.u8();
    const properties = t & datagramType.PROPERTIES ? parseObjectProperties(r) : [];
    if (t & datagramType.PROPERTIES && !properties.length) fail("empty datagram properties");
    const code = t & datagramType.STATUS ? status(r.vi()) : objectStatus.NORMAL;
    const payload = t & datagramType.STATUS ? new Uint8Array(0) : r.take(bytes.length - r.offset);
    const object: Datagram = {
      trackAlias,
      groupId,
      objectId,
      priority,
      properties,
      status: code,
      payload,
      endOfGroup: !!(t & datagramType.END_OF_GROUP),
      defaultPriority: !!(t & datagramType.OMIT_PRIORITY),
      zeroObjectId: !!(t & datagramType.ZERO_OBJECT_ID),
      statusOnly: !!(t & datagramType.STATUS),
    };
    validateObject(object);
    return object;
  });
}
export type GroupOrder = "ascending" | "descending";
export type FetchRange = Location & { kind: "nonexistent" | "unknown" | "timed-out" | "gone" };
export type FetchEvent =
  | { kind: "header"; requestId: bigint }
  | { kind: "object"; object: OpaqueObject }
  | { kind: "range"; range: FetchRange }
  | { kind: "end-group" | "end-track" };
export function encodeFetchHeader(requestId: bigint) {
  return concatBytes(encodeVarint(streamType.FETCH_STREAM_TYPE), encodeVarint(requestId));
}
const FETCH_RANGE_FLAGS = new Set<bigint>([
  fetchFlags.RANGE_NON_EXISTENT,
  fetchFlags.RANGE_UNKNOWN,
  fetchFlags.RANGE_TIMED_OUT,
  fetchFlags.RANGE_GONE,
]);
export class FetchDecoder extends Incremental<FetchEvent> {
  requestId?: bigint;
  private location?: Location;
  private subgroupId?: bigint;
  private priority?: number;
  constructor(
    readonly order: GroupOrder = "ascending",
    maxBufferedBytes?: number,
    maxItemsPerPush?: number,
  ) {
    super(maxBufferedBytes, maxItemsPerPush);
  }
  protected parse(r: Reader): FetchEvent {
    if (this.requestId === undefined) {
      if (r.vi() !== streamType.FETCH_STREAM_TYPE) fail("invalid FETCH_HEADER");
      return { kind: "header", requestId: r.vi() };
    }
    const flags = r.vi();
    if (flags === fetchFlags.END_OF_GROUP || flags === fetchFlags.END_OF_TRACK) {
      if (!this.location) fail("end without prior object");
      return { kind: flags === fetchFlags.END_OF_GROUP ? "end-group" : "end-track" };
    }
    if (FETCH_RANGE_FLAGS.has(flags)) {
      const group = r.vi(),
        object = r.vi();
      const groupId = !this.location
        ? group
        : u64(
            this.order === "ascending"
              ? this.location.groupId + group
              : this.location.groupId - group,
          );
      const objectId =
        this.location && group === 0n ? u64(this.location.objectId + object + 1n) : object;
      return {
        kind: "range",
        range: {
          groupId,
          objectId,
          kind:
            flags === fetchFlags.RANGE_NON_EXISTENT
              ? "nonexistent"
              : flags === fetchFlags.RANGE_UNKNOWN
                ? "unknown"
                : flags === fetchFlags.RANGE_TIMED_OUT
                  ? "timed-out"
                  : "gone",
        },
      };
    }
    if (flags >= fetchFlags.END_OF_GROUP) fail("invalid fetch flags");
    const mode = flags & fetchFlags.SUBGROUP_MASK;
    if (!this.location && (flags & fetchFlags.LOCATION) !== fetchFlags.LOCATION)
      fail("first fetch record needs absolute group and object IDs");
    let groupId = this.location?.groupId ?? 0n;
    if (flags & fetchFlags.GROUP_DELTA) {
      const delta = r.vi();
      groupId = !this.location
        ? delta
        : u64(this.order === "ascending" ? groupId + delta + 1n : groupId - delta - 1n);
    }
    let subgroupId: bigint | undefined;
    if (!(flags & fetchFlags.NO_SUBGROUP)) {
      if (mode === fetchFlags.SUBGROUP_ZERO) subgroupId = 0n;
      else if (mode === fetchFlags.SUBGROUP_EXPLICIT) subgroupId = r.vi();
      else {
        if (this.subgroupId === undefined) fail("missing prior subgroup ID");
        subgroupId = u64(this.subgroupId + (mode === fetchFlags.SUBGROUP_INCREMENT ? 1n : 0n));
      }
    }
    const objectId =
      flags & fetchFlags.OBJECT_DELTA
        ? u64((flags & fetchFlags.GROUP_DELTA ? 0n : this.location!.objectId + 2n) + r.vi())
        : u64(this.location!.objectId + 1n);
    const priority = flags & fetchFlags.PRIORITY ? r.u8() : this.priority;
    if (priority === undefined) fail("missing prior priority");
    const properties = flags & fetchFlags.PROPERTIES ? parseObjectProperties(r) : [];
    return {
      kind: "object",
      object: {
        groupId,
        objectId,
        subgroupId,
        priority,
        properties,
        status: objectStatus.NORMAL,
        payload: r.blob(),
      },
    };
  }
  protected commit(event: FetchEvent) {
    if (event.kind === "header") this.requestId = event.requestId;
    else if (event.kind === "range") this.location = event.range;
    else if (event.kind === "end-group" || event.kind === "end-track")
      this.location = { groupId: this.location!.groupId, objectId: MAX_U64 };
    else if (event.kind === "object") {
      this.location = event.object;
      this.subgroupId = event.object.subgroupId;
      this.priority = event.object.priority;
    }
  }
  protected checkFinished() {
    if (this.requestId === undefined) fail("missing fetch header");
  }
}
export class FetchEncoder {
  private location?: Location;
  private subgroupId?: bigint;
  private priority?: number;
  constructor(
    readonly requestId: bigint,
    readonly order: GroupOrder = "ascending",
  ) {}
  encodeHeader() {
    return encodeFetchHeader(this.requestId);
  }
  encodeRange(range: FetchRange) {
    const w = new Writer();
    w.vi(
      range.kind === "nonexistent"
        ? fetchFlags.RANGE_NON_EXISTENT
        : range.kind === "unknown"
          ? fetchFlags.RANGE_UNKNOWN
          : range.kind === "timed-out"
            ? fetchFlags.RANGE_TIMED_OUT
            : fetchFlags.RANGE_GONE,
    );
    const group = !this.location
      ? range.groupId
      : u64(
          this.order === "ascending"
            ? range.groupId - this.location.groupId
            : this.location.groupId - range.groupId,
        );
    w.vi(group);
    w.vi(
      this.location && group === 0n
        ? u64(range.objectId - this.location.objectId - 1n)
        : range.objectId,
    );
    const result = w.finish();
    this.location = { groupId: range.groupId, objectId: range.objectId };
    return result;
  }
  encodeEnd(endOfTrack = false): Uint8Array {
    if (!this.location) fail("end without prior object");
    this.location = { groupId: this.location.groupId, objectId: MAX_U64 };
    return encodeVarint(endOfTrack ? fetchFlags.END_OF_TRACK : fetchFlags.END_OF_GROUP);
  }
  encodeObject(object: OpaqueObject): Uint8Array {
    validateObject(object);
    if (object.status !== objectStatus.NORMAL) fail("FETCH cannot carry status");
    u64(object.groupId);
    u64(object.objectId);
    byte(object.priority);
    const changedGroup = !this.location || object.groupId !== this.location.groupId;
    const explicitObject = changedGroup || object.objectId !== this.location!.objectId + 1n;
    let mode: bigint = fetchFlags.SUBGROUP_ZERO;
    if (object.subgroupId !== undefined && object.subgroupId !== 0n)
      mode =
        this.subgroupId === object.subgroupId
          ? fetchFlags.SUBGROUP_PREVIOUS
          : this.subgroupId !== undefined && this.subgroupId + 1n === object.subgroupId
            ? fetchFlags.SUBGROUP_INCREMENT
            : fetchFlags.SUBGROUP_EXPLICIT;
    const flags =
      mode |
      (explicitObject ? fetchFlags.OBJECT_DELTA : 0n) |
      (changedGroup ? fetchFlags.GROUP_DELTA : 0n) |
      (this.priority !== object.priority ? fetchFlags.PRIORITY : 0n) |
      (object.properties.length ? fetchFlags.PROPERTIES : 0n) |
      (object.subgroupId === undefined ? fetchFlags.NO_SUBGROUP : 0n);
    const w = new Writer();
    w.vi(flags);
    if (changedGroup)
      w.vi(
        !this.location
          ? object.groupId
          : this.order === "ascending"
            ? object.groupId - this.location.groupId - 1n
            : this.location.groupId - object.groupId - 1n,
      );
    if (mode === fetchFlags.SUBGROUP_EXPLICIT) w.vi(object.subgroupId!);
    if (explicitObject)
      w.vi(changedGroup ? object.objectId : object.objectId - this.location!.objectId - 2n);
    if (flags & fetchFlags.PRIORITY) w.u8(object.priority);
    if (flags & fetchFlags.PROPERTIES) writeObjectProperties(w, object.properties);
    w.blob(object.payload);
    const result = w.finish();
    this.location = { groupId: object.groupId, objectId: object.objectId };
    this.subgroupId = object.subgroupId;
    this.priority = object.priority;
    return result;
  }
}
export type ControlFrame = { type: bigint; payload: Uint8Array };
export const ControlType = {
  Setup: controlType.SETUP,
  Subscribe: controlType.SUBSCRIBE,
  SubscribeOk: controlType.SUBSCRIBE_OK,
  Publish: controlType.PUBLISH,
  PublishDone: controlType.PUBLISH_DONE,
  Fetch: controlType.FETCH,
  RequestOk: controlType.REQUEST_OK,
  RequestError: controlType.REQUEST_ERROR,
} as const;
const CONTROL_TYPES = new Set<bigint>(Object.values(controlType));
export function encodeControlFrame(frame: ControlFrame): Uint8Array {
  if (!CONTROL_TYPES.has(frame.type)) fail("unknown control type");
  if (frame.payload.length > wireLimits.DEFAULT_CONTROL_MESSAGE_SIZE_LIMIT)
    fail("control payload exceeds MAX_CONTROL_MESSAGE_SIZE");
  return concatBytes(
    encodeVarint(frame.type),
    encodeVarint(BigInt(frame.payload.length)),
    frame.payload,
  );
}
function parseControlFrame(r: Reader): ControlFrame {
  const type = r.vi();
  if (!CONTROL_TYPES.has(type)) fail("unknown control type");
  const length = size(
    r.vi(),
    Math.min(wireLimits.DEFAULT_CONTROL_MESSAGE_SIZE_LIMIT, r.maxBlobBytes),
  );
  if (length > r.maxBlobBytes) fail("control payload limit exceeded");
  return { type, payload: r.take(length) };
}
export function decodeControlFrame(bytes: Uint8Array) {
  return complete(bytes, parseControlFrame);
}
/** Framing is deliberately generic; typed helpers reject unsupported semantics instead of guessing. */
export class ControlDecoder extends Incremental<ControlFrame> {
  protected parse(r: Reader) {
    return parseControlFrame(r);
  }
  protected commit(_event: ControlFrame) {}
  protected checkFinished() {}
}
export class RequestIdAllocator {
  private next: bigint;
  private received = new Set<bigint>();
  constructor(readonly role: "client" | "server") {
    this.next = role === "client" ? 0n : 1n;
  }
  allocate(): bigint {
    const value = u64(this.next);
    this.next += 2n;
    return value;
  }
  /** Validate IDs received from the peer, not this endpoint's own IDs (§10.1). */
  acceptPeer(id: bigint) {
    u64(id);
    if ((id & 1n) !== (this.role === "client" ? 1n : 0n) || this.received.has(id))
      fail("INVALID_REQUEST_ID");
    this.received.add(id);
  }
}
export type LocationFilter =
  | { kind: "none" | "next-object" }
  | { kind: "relative-start"; groups: bigint }
  | { kind: "absolute-start"; start: Location }
  | { kind: "group-range"; start: Location; endGroupDelta: bigint }
  | { kind: "absolute-range"; start: Location; endGroupDelta: bigint; endObject: bigint };
export type Parameter = {
  type: bigint;
  value: bigint | number | Uint8Array | Location | Namespace | LocationFilter | Parameter[];
};
const VARINT_PARAMS = new Set<bigint>([
  parameter.OBJECT_DELIVERY_TIMEOUT,
  parameter.RENDEZVOUS_TIMEOUT,
  parameter.SUBGROUP_DELIVERY_TIMEOUT,
  parameter.EXPIRES,
  parameter.FILL_TIMEOUT,
  parameter.NEW_GROUP_REQUEST,
  parameter.SUBSCRIBE_TRACKS_ID,
]);
const BYTE_PARAMS = new Set<bigint>([
  parameter.PAUSED,
  parameter.SUBSCRIBER_PRIORITY,
  parameter.GROUP_ORDER,
  parameter.INCLUDE_PROPERTIES,
]);
const BLOB_PARAMS = new Set<bigint>([
  parameter.AUTHORIZATION_TOKEN,
  parameter.SUBGROUP_FILTER,
  parameter.OBJECTID_FILTER,
  parameter.PRIORITY_FILTER,
  parameter.OBJECT_PROPERTY_FILTER,
  parameter.TRACK_PROPERTY_FILTER,
]);
const FILL_SCOPE = -1n;
const FILL_PARAMS = new Set<bigint>([
  parameter.FILL_TIMEOUT,
  parameter.SUBSCRIBER_PRIORITY,
  parameter.LOCATION_FILTER,
  parameter.GROUP_ORDER,
  parameter.SUBGROUP_FILTER,
  parameter.OBJECTID_FILTER,
  parameter.PRIORITY_FILTER,
  parameter.OBJECT_PROPERTY_FILTER,
]);
const PARAMETER_SCOPES = new Map<bigint, readonly bigint[]>([
  [
    parameter.AUTHORIZATION_TOKEN,
    [
      controlType.PUBLISH,
      controlType.SUBSCRIBE,
      controlType.FETCH,
      controlType.REQUEST_UPDATE,
      controlType.PUBLISH_NAMESPACE,
      controlType.TRACK_STATUS,
      controlType.SUBSCRIBE_NAMESPACE,
      controlType.SUBSCRIBE_TRACKS,
    ],
  ],
  [
    parameter.OBJECT_DELIVERY_TIMEOUT,
    [
      controlType.PUBLISH,
      controlType.SUBSCRIBE,
      controlType.REQUEST_UPDATE,
      controlType.SUBSCRIBE_TRACKS,
    ],
  ],
  [
    parameter.SUBGROUP_DELIVERY_TIMEOUT,
    [
      controlType.PUBLISH,
      controlType.SUBSCRIBE,
      controlType.REQUEST_UPDATE,
      controlType.SUBSCRIBE_TRACKS,
    ],
  ],
  [
    parameter.PAUSED,
    [
      controlType.PUBLISH,
      controlType.SUBSCRIBE,
      controlType.REQUEST_UPDATE,
      controlType.SUBSCRIBE_TRACKS,
      controlType.PUBLISH_STATE_NOTIFY,
    ],
  ],
  [parameter.RENDEZVOUS_TIMEOUT, [controlType.SUBSCRIBE]],
  [parameter.EXPIRES, [controlType.PUBLISH, controlType.SUBSCRIBE_OK, controlType.REQUEST_OK]],
  [
    parameter.LARGEST_OBJECT,
    [
      controlType.PUBLISH,
      controlType.SUBSCRIBE_OK,
      controlType.REQUEST_OK,
      controlType.PUBLISH_STATE_NOTIFY,
    ],
  ],
  [parameter.FILL_TIMEOUT, [controlType.FETCH]],
  [
    parameter.SUBSCRIBER_PRIORITY,
    [
      controlType.PUBLISH,
      controlType.SUBSCRIBE,
      controlType.FETCH,
      controlType.REQUEST_UPDATE,
      controlType.SUBSCRIBE_TRACKS,
    ],
  ],
  [
    parameter.LOCATION_FILTER,
    [
      controlType.PUBLISH,
      controlType.SUBSCRIBE,
      controlType.FETCH,
      controlType.REQUEST_UPDATE,
      controlType.SUBSCRIBE_TRACKS,
      controlType.PUBLISH_STATE_NOTIFY,
    ],
  ],
  [
    parameter.GROUP_ORDER,
    [controlType.PUBLISH, controlType.SUBSCRIBE, controlType.FETCH, controlType.SUBSCRIBE_TRACKS],
  ],
  [
    parameter.FILL_PARAMETERS,
    [
      controlType.PUBLISH,
      controlType.SUBSCRIBE,
      controlType.REQUEST_UPDATE,
      controlType.SUBSCRIBE_TRACKS,
    ],
  ],
  [
    parameter.SUBGROUP_FILTER,
    [
      controlType.SUBSCRIBE,
      controlType.FETCH,
      controlType.REQUEST_UPDATE,
      controlType.SUBSCRIBE_TRACKS,
    ],
  ],
  [
    parameter.OBJECTID_FILTER,
    [
      controlType.SUBSCRIBE,
      controlType.FETCH,
      controlType.REQUEST_UPDATE,
      controlType.SUBSCRIBE_TRACKS,
    ],
  ],
  [
    parameter.PRIORITY_FILTER,
    [
      controlType.SUBSCRIBE,
      controlType.FETCH,
      controlType.REQUEST_UPDATE,
      controlType.SUBSCRIBE_TRACKS,
    ],
  ],
  [
    parameter.OBJECT_PROPERTY_FILTER,
    [
      controlType.SUBSCRIBE,
      controlType.FETCH,
      controlType.REQUEST_UPDATE,
      controlType.SUBSCRIBE_TRACKS,
    ],
  ],
  [
    parameter.TRACK_PROPERTY_FILTER,
    [controlType.FETCH, controlType.REQUEST_UPDATE, controlType.SUBSCRIBE_TRACKS],
  ],
  [
    parameter.NEW_GROUP_REQUEST,
    [controlType.SUBSCRIBE, controlType.REQUEST_UPDATE, controlType.SUBSCRIBE_TRACKS],
  ],
  [parameter.TRACK_NAMESPACE_PREFIX, [controlType.REQUEST_UPDATE]],
  [
    parameter.INCLUDE_PROPERTIES,
    [
      controlType.SUBSCRIBE,
      controlType.FETCH,
      controlType.TRACK_STATUS,
      controlType.SUBSCRIBE_TRACKS,
    ],
  ],
  [parameter.SUBSCRIBE_TRACKS_ID, [controlType.PUBLISH]],
]);
function parameterScope(type: bigint, message: bigint): boolean {
  if (message === FILL_SCOPE) return FILL_PARAMS.has(type);
  return PARAMETER_SCOPES.get(type)?.includes(message) ?? false;
}
function validateFilter(filter: LocationFilter) {
  if (filter.kind === "group-range" || filter.kind === "absolute-range") {
    u64(filter.start.groupId + filter.endGroupDelta);
  }
}
function writeFilter(w: Writer, f: LocationFilter) {
  validateFilter(f);
  switch (f.kind) {
    case "none":
      w.vi(locationFilterType.NO_LOCATION_FILTER);
      break;
    case "relative-start":
      w.vi(locationFilterType.RELATIVE_START);
      w.vi(f.groups);
      break;
    case "absolute-start":
      w.vi(locationFilterType.ABSOLUTE_START);
      w.location(f.start);
      break;
    case "group-range":
      w.vi(locationFilterType.GROUP_RANGE);
      w.location(f.start);
      w.vi(f.endGroupDelta);
      break;
    case "absolute-range":
      w.vi(locationFilterType.ABSOLUTE_RANGE);
      w.location(f.start);
      w.vi(f.endGroupDelta);
      w.vi(f.endObject);
      break;
    case "next-object":
      w.vi(locationFilterType.NEXT_OBJECT);
      break;
    default:
      fail("invalid location filter");
  }
}
function parseFilter(r: Reader): LocationFilter {
  switch (r.vi()) {
    case locationFilterType.NO_LOCATION_FILTER:
      return { kind: "none" };
    case locationFilterType.RELATIVE_START:
      return { kind: "relative-start", groups: r.vi() };
    case locationFilterType.ABSOLUTE_START:
      return { kind: "absolute-start", start: r.location() };
    case locationFilterType.GROUP_RANGE:
      return { kind: "group-range", start: r.location(), endGroupDelta: r.vi() };
    case locationFilterType.ABSOLUTE_RANGE:
      return {
        kind: "absolute-range",
        start: r.location(),
        endGroupDelta: r.vi(),
        endObject: r.vi(),
      };
    case locationFilterType.NEXT_OBJECT:
      return { kind: "next-object" };
    default:
      return fail("invalid location filter type");
  }
}
function writeParameters(w: Writer, parameters: readonly Parameter[], message: bigint) {
  w.vi(BigInt(parameters.length));
  let previous = 0n;
  for (let i = 0; i < parameters.length; i++) {
    const p = parameters[i];
    u64(p.type);
    if (!parameterScope(p.type, message)) fail("unknown or out of scope parameter");
    if (p.type < previous || (i > 0 && p.type === previous && !BLOB_PARAMS.has(p.type)))
      fail("unordered or duplicate parameter");
    w.vi(p.type - previous);
    previous = p.type;
    if (VARINT_PARAMS.has(p.type)) {
      if (typeof p.value !== "bigint") fail("invalid varint parameter");
      w.vi(p.value);
    } else if (BYTE_PARAMS.has(p.type)) {
      if (typeof p.value !== "number") fail("invalid uint8 parameter");
      if (
        ((p.type === parameter.PAUSED || p.type === parameter.INCLUDE_PROPERTIES) && p.value > 1) ||
        (p.type === parameter.GROUP_ORDER &&
          p.value !== groupOrder.ASCENDING &&
          p.value !== groupOrder.DESCENDING)
      )
        fail("invalid parameter value");
      w.u8(p.value);
    } else if (BLOB_PARAMS.has(p.type)) {
      if (!(p.value instanceof Uint8Array)) fail("invalid blob parameter");
      w.blob(p.value);
    } else if (p.type === parameter.LARGEST_OBJECT) {
      if (typeof p.value !== "object" || !("groupId" in p.value))
        fail("invalid location parameter");
      w.location(p.value);
    } else if (p.type === parameter.LOCATION_FILTER) {
      if (typeof p.value !== "object" || !("kind" in p.value)) fail("invalid filter parameter");
      writeFilter(w, p.value);
    } else if (p.type === parameter.FILL_PARAMETERS) {
      if (!Array.isArray(p.value)) fail("invalid fill parameters");
      writeParameters(w, p.value, FILL_SCOPE);
    } else if (p.type === parameter.TRACK_NAMESPACE_PREFIX) {
      if (!Array.isArray(p.value)) fail("invalid namespace parameter");
      writeNamespace(w, p.value as unknown as Namespace);
    } else fail("unknown message parameter");
  }
}
function parseParameters(r: Reader, message: bigint): Parameter[] {
  const count = size(r.vi(), 65535),
    parameters: Parameter[] = [];
  let previous = 0n;
  for (let i = 0; i < count; i++) {
    const type = u64(previous + r.vi());
    if (i > 0 && type === previous && !BLOB_PARAMS.has(type)) fail("duplicate parameter");
    previous = type;
    if (!parameterScope(type, message)) fail("unknown or out of scope parameter");
    let value: Parameter["value"];
    if (VARINT_PARAMS.has(type)) value = r.vi();
    else if (BYTE_PARAMS.has(type)) {
      value = r.u8();
      if (
        ((type === parameter.PAUSED || type === parameter.INCLUDE_PROPERTIES) && value > 1) ||
        (type === parameter.GROUP_ORDER &&
          value !== groupOrder.ASCENDING &&
          value !== groupOrder.DESCENDING)
      )
        fail("invalid parameter value");
    } else if (BLOB_PARAMS.has(type)) value = r.blob();
    else if (type === parameter.LARGEST_OBJECT) value = r.location();
    else if (type === parameter.LOCATION_FILTER) {
      value = parseFilter(r);
      validateFilter(value);
    } else if (type === parameter.FILL_PARAMETERS) value = parseParameters(r, FILL_SCOPE);
    else if (type === parameter.TRACK_NAMESPACE_PREFIX) value = parseNamespace(r);
    else fail("unknown message parameter");
    parameters.push({ type, value });
  }
  return parameters;
}
export type StandardControl =
  | { kind: "setup"; options: Property[] }
  | { kind: "subscribe"; requestId: bigint; track: FullTrackName; parameters: Parameter[] }
  | {
      kind: "publish";
      requestId: bigint;
      track: FullTrackName;
      trackAlias: bigint;
      parameters: Parameter[];
      properties: Property[];
    }
  | { kind: "subscribe-ok"; trackAlias: bigint; parameters: Parameter[]; properties: Property[] }
  | {
      kind: "fetch";
      requestId: bigint;
      parameters: Parameter[];
      fetch: { track: FullTrackName; filter?: LocationFilter };
    }
  | { kind: "request-update"; requestId: bigint; parameters: Parameter[] }
  | { kind: "publish-state-notify"; parameters: Parameter[] }
  | { kind: "request-ok"; parameters: Parameter[]; properties?: Property[] }
  | { kind: "publish-done"; statusCode: bigint; streamCount: bigint; reason: string }
  | {
      kind: "request-error";
      errorCode: bigint;
      retryInterval: bigint;
      reason: string;
      details?: Property[];
    };
function writeReason(w: Writer, reason: string) {
  const bytes = new TextEncoder().encode(reason);
  if (bytes.length > wireLimits.MAX_REASON_PHRASE_BYTES) fail("reason exceeds 1024 bytes");
  w.blob(bytes);
}
function readUtf8(bytes: Uint8Array): string {
  try {
    return new TextDecoder("utf-8", { fatal: true }).decode(bytes);
  } catch {
    return fail("invalid UTF-8");
  }
}
const UNIQUE_SETUP_OPTIONS = new Set<bigint>([
  setupOption.PATH,
  setupOption.MAX_AUTH_TOKEN_CACHE_SIZE,
  setupOption.AUTHORITY,
  setupOption.MAX_FILTER_RANGES,
  setupOption.MOQT_IMPLEMENTATION,
  setupOption.MAX_REQUEST_UPDATES,
  setupOption.MAX_CONTROL_MESSAGE_SIZE,
]);
// This implementation uses WebTransport; PATH and AUTHORITY belong to native QUIC.
function validateSetup(options: Property[]) {
  const seen = new Set<bigint>();
  for (const option of options) {
    if (UNIQUE_SETUP_OPTIONS.has(option.type)) {
      if (seen.has(option.type)) fail("duplicate setup option");
      seen.add(option.type);
    }
    if (option.type === setupOption.PATH || option.type === setupOption.AUTHORITY)
      fail("PATH/AUTHORITY forbidden with WebTransport");
    if (option.type === setupOption.MAX_CONTROL_MESSAGE_SIZE) {
      if (!(option.value instanceof Uint8Array)) fail("invalid MAX_CONTROL_MESSAGE_SIZE");
      complete(option.value, (r) => {
        if (r.vi() < BigInt(wireLimits.MIN_CONTROL_MESSAGE_SIZE_LIMIT))
          fail("MAX_CONTROL_MESSAGE_SIZE below 65535");
      });
    }
  }
}
function validateErrorDetails(code: bigint, details: Property[]) {
  if (code !== requestError.REDIRECT) return;
  const redirects = details.filter((p) => p.type === errorDetail.REDIRECT);
  if (redirects.length !== 1 || !(redirects[0].value instanceof Uint8Array))
    fail("redirect requires exactly one target");
  complete(redirects[0].value, (r) => {
    r.blob();
    const namespace = parseNamespace(r),
      track = r.blob();
    if (
      namespace.reduce((n, field) => n + field.length, 0) + track.length >
      wireLimits.MAX_FULL_TRACK_NAME_BYTES
    )
      fail("redirect name too long");
  });
}
export function encodeStandardControl(message: StandardControl): Uint8Array {
  const w = new Writer();
  let type: bigint;
  switch (message.kind) {
    case "setup":
      type = ControlType.Setup;
      validateSetup(message.options);
      w.bytes(encodeProperties(message.options));
      break;
    case "subscribe":
      type = ControlType.Subscribe;
      w.vi(message.requestId);
      writeTrack(w, message.track);
      writeParameters(w, message.parameters, type);
      break;
    case "publish":
      type = ControlType.Publish;
      w.vi(message.requestId);
      writeTrack(w, message.track);
      w.vi(message.trackAlias);
      writeParameters(w, message.parameters, type);
      w.bytes(encodeProperties(message.properties));
      break;
    case "subscribe-ok":
      type = ControlType.SubscribeOk;
      w.vi(message.trackAlias);
      writeParameters(w, message.parameters, type);
      w.bytes(encodeProperties(message.properties));
      break;
    case "fetch": {
      type = ControlType.Fetch;
      w.vi(message.requestId);
      writeTrack(w, message.fetch.track);
      const parameters = [...message.parameters];
      if (message.fetch.filter) {
        if (parameters.some((p) => p.type === parameter.LOCATION_FILTER))
          fail("duplicate location filter");
        parameters.push({ type: parameter.LOCATION_FILTER, value: message.fetch.filter });
        parameters.sort((a, b) => (a.type < b.type ? -1 : 1));
      }
      writeParameters(w, parameters, type);
      break;
    }
    case "request-update":
      type = controlType.REQUEST_UPDATE;
      w.vi(message.requestId);
      writeParameters(w, message.parameters, type);
      break;
    case "publish-state-notify":
      type = controlType.PUBLISH_STATE_NOTIFY;
      writeParameters(w, message.parameters, type);
      break;
    case "request-ok":
      type = ControlType.RequestOk;
      writeParameters(w, message.parameters, type);
      w.bytes(encodeProperties(message.properties ?? []));
      break;
    case "publish-done":
      type = ControlType.PublishDone;
      w.vi(message.statusCode);
      w.vi(message.streamCount);
      writeReason(w, message.reason);
      break;
    case "request-error":
      type = ControlType.RequestError;
      w.vi(message.errorCode);
      w.vi(message.retryInterval);
      writeReason(w, message.reason);
      validateErrorDetails(message.errorCode, message.details ?? []);
      w.bytes(encodeProperties(message.details ?? []));
      break;
  }
  return encodeControlFrame({ type, payload: w.finish() });
}
export function decodeStandardControl(frame: ControlFrame): StandardControl {
  return complete(frame.payload, (r) => {
    const remainingProperties = () => decodeProperties(r.take(frame.payload.length - r.offset));
    switch (frame.type) {
      case ControlType.Setup: {
        const options = remainingProperties();
        validateSetup(options);
        return { kind: "setup", options };
      }
      case ControlType.Subscribe:
        return {
          kind: "subscribe",
          requestId: r.vi(),
          track: parseTrack(r),
          parameters: parseParameters(r, frame.type),
        };
      case ControlType.Publish:
        return {
          kind: "publish",
          requestId: r.vi(),
          track: parseTrack(r),
          trackAlias: r.vi(),
          parameters: parseParameters(r, frame.type),
          properties: remainingProperties(),
        };
      case ControlType.SubscribeOk:
        return {
          kind: "subscribe-ok",
          trackAlias: r.vi(),
          parameters: parseParameters(r, frame.type),
          properties: remainingProperties(),
        };
      case ControlType.Fetch: {
        const requestId = r.vi(),
          track = parseTrack(r),
          parameters = parseParameters(r, frame.type);
        return { kind: "fetch", requestId, fetch: { track }, parameters };
      }
      case controlType.REQUEST_UPDATE:
        return {
          kind: "request-update",
          requestId: r.vi(),
          parameters: parseParameters(r, frame.type),
        };
      case controlType.PUBLISH_STATE_NOTIFY:
        return { kind: "publish-state-notify", parameters: parseParameters(r, frame.type) };
      case ControlType.RequestOk:
        return {
          kind: "request-ok",
          parameters: parseParameters(r, frame.type),
          properties: remainingProperties(),
        };
      case ControlType.PublishDone:
        return {
          kind: "publish-done",
          statusCode: r.vi(),
          streamCount: r.vi(),
          reason: readUtf8(r.blob(wireLimits.MAX_REASON_PHRASE_BYTES)),
        };
      case ControlType.RequestError: {
        const errorCode = r.vi(),
          retryInterval = r.vi(),
          reason = readUtf8(r.blob(wireLimits.MAX_REASON_PHRASE_BYTES));
        const details = remainingProperties();
        validateErrorDetails(errorCode, details);
        return {
          kind: "request-error",
          errorCode,
          retryInterval,
          reason,
          details,
        };
      }
      default:
        return fail("unsupported control message type");
    }
  });
}
