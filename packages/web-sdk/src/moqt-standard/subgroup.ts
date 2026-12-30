/** MOQT draft-23 subgroup stream framing (§11.4.2). */
import { objectStatus, priority, subgroupType } from "../generated/moqt-constants";
import {
  byte,
  complete,
  fail,
  Incremental,
  type OpaqueObject,
  parseObjectProperties,
  type Reader,
  size,
  status,
  u64,
  validateObject,
  writeObjectProperties,
  Writer,
} from "./wire";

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
