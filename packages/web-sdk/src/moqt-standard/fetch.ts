/** MOQT draft-23 FETCH stream framing (§11.4.3). */
import { fetchFlags, objectStatus, streamType } from "../generated/moqt-constants";
import {
  byte,
  concatBytes,
  encodeVarint,
  fail,
  Incremental,
  type Location,
  MAX_U64,
  type OpaqueObject,
  parseObjectProperties,
  type Reader,
  u64,
  validateObject,
  writeObjectProperties,
  Writer,
} from "./wire";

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
