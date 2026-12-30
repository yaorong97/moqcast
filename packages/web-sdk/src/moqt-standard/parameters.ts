/** MOQT draft-23 message parameters and location filters (§9.2). */
import {
  controlType,
  groupOrder,
  locationFilterType,
  parameter,
} from "../generated/moqt-constants";
import {
  fail,
  type Location,
  type Namespace,
  parseNamespace,
  type Reader,
  size,
  u64,
  writeNamespace,
  type Writer,
} from "./wire";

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

export function writeParameters(w: Writer, parameters: readonly Parameter[], message: bigint) {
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

export function parseParameters(r: Reader, message: bigint): Parameter[] {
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
