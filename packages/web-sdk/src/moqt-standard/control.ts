/** MOQT draft-23 control framing, request IDs, and standard control messages (§§9–10). */
import {
  controlType,
  errorDetail,
  parameter,
  requestError,
  setupOption,
  wireLimits,
} from "../generated/moqt-constants";
import {
  type LocationFilter,
  type Parameter,
  parseParameters,
  writeParameters,
} from "./parameters";
import {
  complete,
  concatBytes,
  decodeProperties,
  encodeProperties,
  encodeVarint,
  fail,
  type FullTrackName,
  Incremental,
  parseNamespace,
  parseTrack,
  type Property,
  type Reader,
  size,
  u64,
  Writer,
  writeTrack,
} from "./wire";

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
