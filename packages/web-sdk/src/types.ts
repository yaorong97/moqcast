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

export type BrowserClientConfig = {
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
  /** Maximum time live datagrams may wait inside the browser, in milliseconds. */
  datagramMaxAgeMs?: number;
  videoDeltaTransportMode?: "stream_first" | "datagram_first";
  writeTimeoutMs?: number;
  /** Live senders may advance after writing FIN, while delivery is tracked in the background. */
  reliableCompletion?: "acknowledged" | "written";
  onReliableError?: (track: string, error: unknown) => void;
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
