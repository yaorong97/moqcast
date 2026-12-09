/** Pure, opaque draft-ietf-moq-transport-23 codec.
 * Normative source: https://www.ietf.org/archive/id/draft-ietf-moq-transport-23.txt
 * §§1.4, 2.4–2.5, 10, 11.2–11.4. No endpoint or media-payload interpretation.
 */
export const DRAFT23 = "draft-ietf-moq-transport-23";
export const MAX_U64 = (1n << 64n) - 1n;
export type Namespace = readonly Uint8Array[];
export type FullTrackName = { namespace: Namespace; name: Uint8Array };
export type Location = { groupId: bigint; objectId: bigint };
export type Property = { type: bigint; value: bigint | Uint8Array };
export type ObjectStatus = 0 | 3 | 4;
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
    namespace.length > 32 ||
    namespace.some((c) => !c.length) ||
    namespace.reduce((n, c) => n + c.length, 0) > 4096
  )
    fail("invalid namespace");
}
function writeNamespace(w: Writer, namespace: Namespace) {
  validateNamespace(namespace);
  w.vi(BigInt(namespace.length));
  for (const c of namespace) w.blob(c);
}
function parseNamespace(r: Reader): Uint8Array[] {
  const count = size(r.vi(), 32);
  const namespace: Uint8Array[] = [];
  let total = 0;
  for (let i = 0; i < count; i++) {
    const c = r.blob(4096 - total);
    if (!c.length) fail("empty namespace component");
    total += c.length;
    namespace.push(c);
  }
  return namespace;
}
function writeTrack(w: Writer, track: FullTrackName) {
  if (!track.name.length) fail("empty track name");
  if (track.namespace.reduce((n, c) => n + c.length, 0) + track.name.length > 4096)
    fail("full track name too long");
  writeNamespace(w, track.namespace);
  w.blob(track.name);
}
function parseTrack(r: Reader): FullTrackName {
  const namespace = parseNamespace(r);
  const name = r.blob(4096 - namespace.reduce((n, c) => n + c.length, 0));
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
      if (!(p.value instanceof Uint8Array) || p.value.length > 65535) fail("invalid byte property");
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
      properties.push({ type, value: type & 1n ? r.blob(65535) : r.vi() });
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
  if (value !== 0n && value !== 3n && value !== 4n) fail("invalid object status");
  return Number(value) as ObjectStatus;
}
function validateObject(object: Pick<OpaqueObject, "status" | "payload" | "properties">) {
  status(BigInt(object.status));
  if (object.status && (object.payload.length || object.properties.length))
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
function subgroupType(h: SubgroupHeader): number {
  return (
    0x10 |
    (h.properties ? 1 : 0) |
    (h.subgroupMode === "explicit" ? 4 : h.subgroupMode === "first-object" ? 2 : 0) |
    (h.endOfGroup ? 8 : 0) |
    (h.priority === undefined ? 0x20 : 0) |
    (h.firstObject ? 0x40 : 0)
  );
}
export function encodeSubgroupHeader(h: SubgroupHeader): Uint8Array {
  const w = new Writer();
  w.vi(BigInt(subgroupType(h)));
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
  const t = size(r.vi(), 127);
  if (!(t & 0x10) || (t & 6) === 6) fail("invalid subgroup type");
  const trackAlias = r.vi(),
    groupId = r.vi();
  const subgroupMode = (t & 6) === 4 ? "explicit" : (t & 6) === 2 ? "first-object" : "zero";
  const subgroupId = subgroupMode === "explicit" ? r.vi() : undefined;
  const priority = t & 0x20 ? undefined : r.u8();
  return {
    trackAlias,
    groupId,
    subgroupMode,
    subgroupId,
    priority,
    properties: !!(t & 1),
    endOfGroup: !!(t & 8),
    firstObject: !!(t & 0x40),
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
    this.terminal = object.status !== 0;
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
    readonly defaultPriority = 128,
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
    const objectStatus = payload.length ? 0 : status(r.vi());
    const object: OpaqueObject = {
      groupId: this.header.groupId,
      objectId,
      subgroupId: this.subgroupId ?? objectId,
      priority: this.header.priority ?? this.defaultPriority,
      properties,
      status: objectStatus,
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
      this.terminal = event.object.status !== 0;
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
  if (!object.statusOnly && object.status !== 0) fail("status requires STATUS flag");
  if (object.statusOnly && object.payload.length) fail("status datagram has payload");
  const t =
    (object.properties.length ? 1 : 0) |
    (object.endOfGroup ? 2 : 0) |
    (object.zeroObjectId ? 4 : 0) |
    (object.defaultPriority ? 8 : 0) |
    (object.statusOnly ? 0x20 : 0);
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
export function decodeDatagram(bytes: Uint8Array, defaultPriority = 128): Datagram {
  byte(defaultPriority);
  return complete(bytes, (r) => {
    const t = size(r.vi(), 47);
    if (t & 0x10 || (t & 0x22) === 0x22) fail("invalid datagram type");
    const trackAlias = r.vi(),
      groupId = r.vi(),
      objectId = t & 4 ? 0n : r.vi(),
      priority = t & 8 ? defaultPriority : r.u8();
    const properties = t & 1 ? parseObjectProperties(r) : [];
    if (t & 1 && !properties.length) fail("empty datagram properties");
    const objectStatus = t & 0x20 ? status(r.vi()) : 0;
    const payload = t & 0x20 ? new Uint8Array(0) : r.take(bytes.length - r.offset);
    const object: Datagram = {
      trackAlias,
      groupId,
      objectId,
      priority,
      properties,
      status: objectStatus,
      payload,
      endOfGroup: !!(t & 2),
      defaultPriority: !!(t & 8),
      zeroObjectId: !!(t & 4),
      statusOnly: !!(t & 0x20),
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
  return concatBytes(encodeVarint(5n), encodeVarint(requestId));
}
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
      if (r.vi() !== 5n) fail("invalid FETCH_HEADER");
      return { kind: "header", requestId: r.vi() };
    }
    const flags = r.vi();
    if (flags === 0x80n || flags === 0x81n) {
      if (!this.location) fail("end without prior object");
      return { kind: flags === 0x80n ? "end-group" : "end-track" };
    }
    if ([0x8cn, 0x10cn, 0x20cn, 0x40cn].includes(flags)) {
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
            flags === 0x8cn
              ? "nonexistent"
              : flags === 0x10cn
                ? "unknown"
                : flags === 0x20cn
                  ? "timed-out"
                  : "gone",
        },
      };
    }
    if (flags >= 128n) fail("invalid fetch flags");
    const f = Number(flags),
      mode = f & 3;
    if (!this.location && (f & 12) !== 12)
      fail("first fetch record needs absolute group and object IDs");
    let groupId = this.location?.groupId ?? 0n;
    if (f & 8) {
      const delta = r.vi();
      groupId = !this.location
        ? delta
        : u64(this.order === "ascending" ? groupId + delta + 1n : groupId - delta - 1n);
    }
    let subgroupId: bigint | undefined;
    if (!(f & 0x40)) {
      if (mode === 0) subgroupId = 0n;
      else if (mode === 3) subgroupId = r.vi();
      else {
        if (this.subgroupId === undefined) fail("missing prior subgroup ID");
        subgroupId = u64(this.subgroupId + (mode === 2 ? 1n : 0n));
      }
    }
    const objectId =
      f & 4
        ? u64((f & 8 ? 0n : this.location!.objectId + 2n) + r.vi())
        : u64(this.location!.objectId + 1n);
    const priority = f & 0x10 ? r.u8() : this.priority;
    if (priority === undefined) fail("missing prior priority");
    const properties = f & 0x20 ? parseObjectProperties(r) : [];
    return {
      kind: "object",
      object: { groupId, objectId, subgroupId, priority, properties, status: 0, payload: r.blob() },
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
        ? 0x8cn
        : range.kind === "unknown"
          ? 0x10cn
          : range.kind === "timed-out"
            ? 0x20cn
            : 0x40cn,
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
    return encodeVarint(endOfTrack ? 0x81n : 0x80n);
  }
  encodeObject(object: OpaqueObject): Uint8Array {
    validateObject(object);
    if (object.status !== 0) fail("FETCH cannot carry status");
    u64(object.groupId);
    u64(object.objectId);
    byte(object.priority);
    const changedGroup = !this.location || object.groupId !== this.location.groupId;
    const explicitObject = changedGroup || object.objectId !== this.location!.objectId + 1n;
    let mode = 0;
    if (object.subgroupId !== undefined && object.subgroupId !== 0n)
      mode =
        this.subgroupId === object.subgroupId
          ? 1
          : this.subgroupId !== undefined && this.subgroupId + 1n === object.subgroupId
            ? 2
            : 3;
    const flags =
      mode |
      (explicitObject ? 4 : 0) |
      (changedGroup ? 8 : 0) |
      (this.priority !== object.priority ? 0x10 : 0) |
      (object.properties.length ? 0x20 : 0) |
      (object.subgroupId === undefined ? 0x40 : 0);
    const w = new Writer();
    w.vi(BigInt(flags));
    if (changedGroup)
      w.vi(
        !this.location
          ? object.groupId
          : this.order === "ascending"
            ? object.groupId - this.location.groupId - 1n
            : this.location.groupId - object.groupId - 1n,
      );
    if (mode === 3) w.vi(object.subgroupId!);
    if (explicitObject)
      w.vi(changedGroup ? object.objectId : object.objectId - this.location!.objectId - 2n);
    if (flags & 0x10) w.u8(object.priority);
    if (flags & 0x20) writeObjectProperties(w, object.properties);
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
  Setup: 0x2f00n,
  Subscribe: 3n,
  SubscribeOk: 4n,
  Publish: 0x1dn,
  PublishDone: 11n,
  Fetch: 0x16n,
  RequestOk: 7n,
  RequestError: 5n,
} as const;
const CONTROL_TYPES = new Set([
  0x2f00n,
  0x10n,
  3n,
  4n,
  0x1dn,
  11n,
  0x16n,
  0x22n,
  13n,
  6n,
  0x50n,
  0x51n,
  8n,
  14n,
  15n,
  2n,
  7n,
  5n,
]);
export function encodeControlFrame(frame: ControlFrame): Uint8Array {
  if (!CONTROL_TYPES.has(frame.type)) fail("unknown control type");
  if (frame.payload.length > 65535) fail("control payload exceeds MAX_CONTROL_MESSAGE_SIZE");
  return concatBytes(
    encodeVarint(frame.type),
    encodeVarint(BigInt(frame.payload.length)),
    frame.payload,
  );
}
function parseControlFrame(r: Reader): ControlFrame {
  const type = r.vi();
  if (!CONTROL_TYPES.has(type)) fail("unknown control type");
  const length = size(r.vi(), Math.min(65535, r.maxBlobBytes));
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
const VARINT_PARAMS = new Set([2n, 4n, 6n, 8n, 10n, 50n, 54n]);
const BYTE_PARAMS = new Set([17n, 32n, 34n, 53n]);
function parameterScope(type: bigint, message: bigint): boolean {
  if (message === -1n) return [10n, 32n, 33n, 34n, 37n, 38n, 39n, 40n].includes(type);
  switch (type) {
    case 3n:
      return [29n, 3n, 22n, 2n, 6n, 13n, 80n, 81n].includes(message);
    case 2n:
    case 6n:
      return [29n, 3n, 2n, 81n].includes(message);
    case 17n:
      return [29n, 3n, 2n, 81n, 34n].includes(message);
    case 4n:
      return message === 3n;
    case 8n:
      return [29n, 4n, 7n].includes(message);
    case 9n:
      return [29n, 4n, 7n, 34n].includes(message);
    case 10n:
      return message === 22n;
    case 32n:
      return [29n, 3n, 22n, 2n, 81n].includes(message);
    case 33n:
      return [29n, 3n, 22n, 2n, 81n, 34n].includes(message);
    case 34n:
      return [29n, 3n, 22n, 81n].includes(message);
    case 35n:
      return [29n, 3n, 2n, 81n].includes(message);
    case 37n:
    case 38n:
    case 39n:
    case 40n:
      return [3n, 22n, 2n, 81n].includes(message);
    case 41n:
      return [22n, 2n, 81n].includes(message);
    case 50n:
      return [3n, 2n, 81n].includes(message);
    case 52n:
      return message === 2n;
    case 53n:
      return [3n, 22n, 13n, 81n].includes(message);
    case 54n:
      return message === 29n;
    default:
      return false;
  }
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
      w.vi(0n);
      break;
    case "relative-start":
      w.vi(1n);
      w.vi(f.groups);
      break;
    case "absolute-start":
      w.vi(2n);
      w.location(f.start);
      break;
    case "group-range":
      w.vi(3n);
      w.location(f.start);
      w.vi(f.endGroupDelta);
      break;
    case "absolute-range":
      w.vi(4n);
      w.location(f.start);
      w.vi(f.endGroupDelta);
      w.vi(f.endObject);
      break;
    case "next-object":
      w.vi(5n);
      break;
    default:
      fail("invalid location filter");
  }
}
function parseFilter(r: Reader): LocationFilter {
  switch (r.vi()) {
    case 0n:
      return { kind: "none" };
    case 1n:
      return { kind: "relative-start", groups: r.vi() };
    case 2n:
      return { kind: "absolute-start", start: r.location() };
    case 3n:
      return { kind: "group-range", start: r.location(), endGroupDelta: r.vi() };
    case 4n:
      return {
        kind: "absolute-range",
        start: r.location(),
        endGroupDelta: r.vi(),
        endObject: r.vi(),
      };
    case 5n:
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
    if (
      p.type < previous ||
      (i > 0 && p.type === previous && ![3n, 37n, 38n, 39n, 40n, 41n].includes(p.type))
    )
      fail("unordered or duplicate parameter");
    w.vi(p.type - previous);
    previous = p.type;
    if (VARINT_PARAMS.has(p.type)) {
      if (typeof p.value !== "bigint") fail("invalid varint parameter");
      w.vi(p.value);
    } else if (BYTE_PARAMS.has(p.type)) {
      if (typeof p.value !== "number") fail("invalid uint8 parameter");
      if (
        ([17n, 53n].includes(p.type) && p.value > 1) ||
        (p.type === 34n && p.value !== 1 && p.value !== 2)
      )
        fail("invalid parameter value");
      w.u8(p.value);
    } else if ([3n, 37n, 38n, 39n, 40n, 41n].includes(p.type)) {
      if (!(p.value instanceof Uint8Array)) fail("invalid blob parameter");
      w.blob(p.value);
    } else if (p.type === 9n) {
      if (typeof p.value !== "object" || !("groupId" in p.value))
        fail("invalid location parameter");
      w.location(p.value);
    } else if (p.type === 33n) {
      if (typeof p.value !== "object" || !("kind" in p.value)) fail("invalid filter parameter");
      writeFilter(w, p.value);
    } else if (p.type === 35n) {
      if (!Array.isArray(p.value)) fail("invalid fill parameters");
      writeParameters(w, p.value, -1n);
    } else if (p.type === 52n) {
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
    if (i > 0 && type === previous && ![3n, 37n, 38n, 39n, 40n, 41n].includes(type))
      fail("duplicate parameter");
    previous = type;
    if (!parameterScope(type, message)) fail("unknown or out of scope parameter");
    let value: Parameter["value"];
    if (VARINT_PARAMS.has(type)) value = r.vi();
    else if (BYTE_PARAMS.has(type)) {
      value = r.u8();
      if (([17n, 53n].includes(type) && value > 1) || (type === 34n && value !== 1 && value !== 2))
        fail("invalid parameter value");
    } else if ([3n, 37n, 38n, 39n, 40n, 41n].includes(type)) value = r.blob();
    else if (type === 9n) value = r.location();
    else if (type === 33n) {
      value = parseFilter(r);
      validateFilter(value);
    } else if (type === 35n) value = parseParameters(r, -1n);
    else if (type === 52n) value = parseNamespace(r);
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
  if (bytes.length > 1024) fail("reason exceeds 1024 bytes");
  w.blob(bytes);
}
function readUtf8(bytes: Uint8Array): string {
  try {
    return new TextDecoder("utf-8", { fatal: true }).decode(bytes);
  } catch {
    return fail("invalid UTF-8");
  }
}
// This implementation uses WebTransport; PATH and AUTHORITY belong to native QUIC.
function validateSetup(options: Property[]) {
  const seen = new Set<bigint>();
  for (const option of options) {
    if ([1n, 4n, 5n, 6n, 7n, 8n, 9n].includes(option.type)) {
      if (seen.has(option.type)) fail("duplicate setup option");
      seen.add(option.type);
    }
    if (option.type === 1n || option.type === 5n)
      fail("PATH/AUTHORITY forbidden with WebTransport");
    if (option.type === 9n) {
      if (!(option.value instanceof Uint8Array)) fail("invalid MAX_CONTROL_MESSAGE_SIZE");
      complete(option.value, (r) => {
        if (r.vi() < 65535n) fail("MAX_CONTROL_MESSAGE_SIZE below 65535");
      });
    }
  }
}
function validateErrorDetails(code: bigint, details: Property[]) {
  if (code !== 0x34n) return;
  const redirects = details.filter((p) => p.type === 1n);
  if (redirects.length !== 1 || !(redirects[0].value instanceof Uint8Array))
    fail("redirect requires exactly one target");
  complete(redirects[0].value, (r) => {
    r.blob();
    const namespace = parseNamespace(r),
      track = r.blob();
    if (namespace.reduce((n, field) => n + field.length, 0) + track.length > 4096)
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
        if (parameters.some((p) => p.type === 33n)) fail("duplicate location filter");
        parameters.push({ type: 33n, value: message.fetch.filter });
        parameters.sort((a, b) => (a.type < b.type ? -1 : 1));
      }
      writeParameters(w, parameters, type);
      break;
    }
    case "request-update":
      type = 2n;
      w.vi(message.requestId);
      writeParameters(w, message.parameters, type);
      break;
    case "publish-state-notify":
      type = 34n;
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
      case 2n:
        return {
          kind: "request-update",
          requestId: r.vi(),
          parameters: parseParameters(r, frame.type),
        };
      case 34n:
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
          reason: readUtf8(r.blob(1024)),
        };
      case ControlType.RequestError: {
        const errorCode = r.vi(),
          retryInterval = r.vi(),
          reason = readUtf8(r.blob(1024));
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
