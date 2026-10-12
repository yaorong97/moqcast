import { type EncodedObjectHeader, type DecodedMoqtObject } from "./moqt";

export type PublishSource = "camera" | "screen";

export type {
  SessionRole,
  Namespace,
  SessionResponse,
  CongestionPolicy,
  TrackCatalogEntry,
  SignalingEvent,
  PublisherTelemetryReport,
  CreateSessionRequest,
  ClientSignalingEvent,
} from "./protocol/types";
import type { SignalingEvent } from "./protocol/types";

/** Explicit wire profile; signaling's draft/application version never selects it. */
export type BrowserTransportProfile = "standard";

export type BrowserMediaConnectionOptions = {
  /** Kept for source compatibility; the wire profile is always MOQT draft-18. */
  transportProfile?: BrowserTransportProfile;
};

export type BrowserClientConfig = BrowserMediaConnectionOptions & {
  signalingBaseUrl: string;
  signalingWsUrl: string;
};

export type BrowserClientErrorCode =
  "configuration" | "network" | "http" | "protocol" | "closed";

export type SignalingEventHandler = (
  event: SignalingEvent,
  raw: string,
) => void;

export type BrowserMediaRole = "publisher" | "subscriber";

export type BrowserMediaControl = {
  writer: WritableStreamDefaultWriter<Uint8Array>;
  reader: ReadableStreamDefaultReader<Uint8Array>;
};

export type BrowserMediaObject = {
  header: EncodedObjectHeader;
  payload: Uint8Array;
};

export type BrowserPublisherOptions = {
  videoDeltaTransportMode?: "stream_first" | "datagram_first";
  writeTimeoutMs?: number;
  onSend?: (result: BrowserSendResult) => void;
};

export type BrowserSendResult = {
  transport: "datagram" | "stream";
  fallbackToStream: boolean;
  wireBytes: number;
};

export type BrowserSubscriberOptions = {
  /** Pure draft-18 delivery; no opaque interpretation. */
  onOpaqueObject?: (
    object: import("./moqt-standard").OpaqueObject & {
      trackAlias: bigint;
      fetchRequestId?: bigint;
    },
  ) => void;
  onObject?: (object: DecodedMoqtObject) => void;
  onError?: (error: unknown) => void;
};

export type BrowserSubscriberState = "idle" | "subscribed" | "closed";
