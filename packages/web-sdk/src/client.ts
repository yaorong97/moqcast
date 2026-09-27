import {
  decodeMoqtFetchObjectPrefix,
  decodeMoqtObjectDatagram,
  decodeMoqtSubgroupPrefix,
  encodeMoqtObjectDatagram,
  encodeMoqtSubgroup,
  encodeRequest,
  initializeMoqtSession,
  makeMediaTransportOptions,
  readMoqtControlMessage,
  readSubscribeOk,
  requestJoiningFetch,
  readVarint,
  writeVarint,
  type DecodedMoqtObject,
  type EncodedObjectHeader,
} from "./moqt";
import {
  MOQ_FETCH_HEADER,
  MOQ_PUBLISH,
  MOQ_PUBLISH_DONE,
  MOQ_REQUEST_ERROR,
  MOQ_REQUEST_OK,
  MOQ_SUBSCRIBE,
} from "./media-protocol";
import {
  GENERATED_CONGESTION_POLICY,
  PROTOCOL_SCHEMA_VERSION,
} from "./generated/defaults";
import {
  validateCreateSessionResponse,
  validateServerSignalingMessage,
} from "./generated/validators.js";

export type PublishSource = "camera" | "screen";

export type SessionRole = "publisher" | "subscriber";

export type Namespace = {
  tenant_id: string;
  room_id: string;
  publisher_id: string;
};

export type SessionResponse = {
  schema_version: number;
  session_id: string;
  endpoint: string;
  namespace: Namespace;
  token: string;
  signaling_ticket: string;
  media_certificate_hash?: number[];
  congestion_policy: {
    write_sample_window: number;
    max_pending_objects: number;
    guarded_write_p95_ms: number;
    congested_write_p95_ms: number;
    severe_write_p95_ms: number;
    guarded_rtt_ms: number;
    congested_rtt_ms: number;
    severe_rtt_ms: number;
    guarded_loss_per_mille: number;
    congested_loss_per_mille: number;
    severe_loss_per_mille: number;
    severe_pto_count: number;
    guarded_queue_delay_ms: number;
    congested_queue_delay_ms: number;
    severe_queue_delay_ms: number;
    rate_congested_pto_count: number;
    rate_severe_pto_count: number;
    send_rate_safety_margin_per_mille: number;
    guarded_pending_objects: number;
    congested_pending_objects: number;
    severe_pending_objects: number;
    guarded_pending_limit: number;
    congested_pending_limit: number;
    severe_pending_limit: number;
    guarded_object_age_ms: number;
    congested_object_age_ms: number;
    severe_object_age_ms: number;
    normal_delta_max_age_ms: number;
    guarded_delta_max_age_ms: number;
    congested_delta_max_age_ms: number;
    severe_delta_max_age_ms: number;
    guarded_video_profile_downshift_steps: number;
    congested_video_profile_downshift_steps: number;
    severe_video_profile_downshift_steps: number;
    guarded_video_fps_scale_per_mille: number;
    congested_video_fps_scale_per_mille: number;
    severe_video_fps_scale_per_mille: number;
    guarded_video_bitrate_scale_per_mille: number;
    congested_video_bitrate_scale_per_mille: number;
    severe_video_bitrate_scale_per_mille: number;
    promote_hold_ms: number;
    recovery_hold_ms: number;
    profile_min_switch_interval_ms: number;
    profile_downgrade_hold_ms: number;
    profile_upgrade_hold_ms: number;
  };
  selected: {
    transport: string;
    moq_draft: string;
    object_format: string;
    media_protocol?: "moqt";
    video_codec?: string;
    audio_codec?: string;
    allowed_video_profiles: Array<{
      codec: string;
      width: number;
      height: number;
      fps: number;
      bitrate_bps: number;
    }>;
  };
};

export type CongestionPolicy = NonNullable<
  SessionResponse["congestion_policy"]
>;

// Generated from the Rust default; kept as a client-facing named export.
export const DEFAULT_CONGESTION_POLICY: CongestionPolicy =
  GENERATED_CONGESTION_POLICY;

export type TrackCatalogEntry = {
  namespace: Namespace;
  track: string;
  kind: "video" | "audio" | "data";
  codec: string;
  width?: number;
  height?: number;
  fps?: number;
  bitrate_bps?: number;
};

export type SignalingEvent<CongestionState extends string = string> =
  | {
      type: "room.snapshot";
      revision: number;
      tracks: TrackCatalogEntry[];
    }
  | {
      type: "track.published";
      revision: number;
      track: TrackCatalogEntry;
    }
  | {
      type: "track.unpublished";
      revision: number;
      track: TrackCatalogEntry;
    }
  | {
      type: "session.closed";
      session_id: string;
      role: SessionRole;
    }
  | {
      type: "video.keyframe.request";
      track: string;
      publisher_id?: string;
      reason: string;
      requested_by?: string;
    }
  | {
      type: "subscriber.qoe.report";
      session_id?: string;
      publisher_id?: string;
      track: string;
      first_frame_ms?: number;
      receive_kbps: number;
      decode_fps: number;
      paint_fps: number;
      latency_ms?: number;
      receive_latency_ms?: number;
      receive_to_decode_ms?: number;
      decode_latency_ms?: number;
      paint_latency_ms?: number;
      decode_to_paint_ms?: number;
      audio_playout_queue_ms?: number;
      audio_playout_latency_ms?: number;
      av_sync_skew_ms?: number;
      av_sync_corrections?: number;
      audio_jitter_underflow_frames?: number;
      audio_jitter_dropped_frames?: number;
      video_decode_gap_count?: number;
      video_decode_max_gap_ms?: number;
      decode_errors: number;
      waiting_for_keyframe: boolean;
      relay_track_dropped_delta?: number;
      relay_track_slow_subscribers?: number;
      relay_subscriber_queued_objects?: number;
      relay_subscriber_queued_bytes?: number;
      relay_subscriber_slow_strikes?: number;
    }
  | {
      type: "publisher.adaptation.request";
      publisher_id: string;
      track: string;
      target_state: CongestionState;
      source?: string;
      reason: string;
      sample_count: number;
      bad_sample_count: number;
      severe_sample_count: number;
      max_score?: number;
      avg_score?: number;
    };

export type PublisherTelemetryReport = {
  type: "publisher.telemetry.report";
  session_id?: string;
  publisher_id?: string;
  track: string;
  video_delta_transport_mode: string;
  congestion_state: string;
  first_frame_ms?: number;
  congestion_state_since_ms?: number;
  congestion_transition_count?: number;
  congestion_candidate_state?: string;
  congestion_candidate_age_ms?: number;
  last_congestion_transition_from?: string;
  last_congestion_transition_to?: string;
  last_congestion_transition_dwell_ms?: number;
  video_profile: string;
  profile_age_ms?: number;
  profile_transition_count?: number;
  last_profile_transition_from?: string;
  last_profile_transition_to?: string;
  last_profile_transition_reason?: string;
  last_profile_transition_dwell_ms?: number;
  healthy_recovery_score?: number;
  healthy_recovery_age_ms?: number;
  profile_window_dropped_objects?: number;
  profile_window_playback_gaps?: number;
  profile_window_remote_adaptations?: number;
  send_kbps: number;
  pending_objects: number;
  pending_bytes: number;
  max_pending_objects: number;
  last_write_ms?: number;
  write_p50_ms: number;
  write_p95_ms: number;
  max_write_ms: number;
  last_object_age_ms?: number;
  max_object_age_ms: number;
  dropped_objects: number;
  dropped_video_delta_objects: number;
  decoder_queue_drops: number;
  keyframe_requests_sent: number;
  drop_reason_writer_missing: number;
  drop_reason_pending_limit: number;
  drop_reason_object_age: number;
  drop_reason_writer_slow: number;
  drop_reason_severe_congestion: number;
  drop_reason_dependency: number;
  drop_reason_encoder_queue: number;
  drop_reason_decoder_queue: number;
  datagram_preferred_objects: number;
  datagram_fallback_objects: number;
  datagram_fallback_ratio?: number;
  stream_sent_objects: number;
  qoe_reports_sent: number;
  qoe_reports_received: number;
  qoe_adaptation_requests_received: number;
  browser_rtt_ms?: number;
  browser_downlink_mbps?: number;
  media_transport_rtt_ms?: number;
  media_transport_smoothed_rtt_ms?: number;
  media_transport_min_rtt_ms?: number;
  media_transport_estimated_send_rate_kbps?: number;
  media_transport_datagrams_sent?: number;
  media_transport_datagrams_received?: number;
  media_transport_bytes_sent?: number;
  media_transport_bytes_received?: number;
  media_transport_packets_lost?: number;
  media_transport_packets_sent_delta?: number;
  media_transport_packets_lost_delta?: number;
  media_transport_loss_per_mille?: number;
  media_transport_pto_count_delta?: number;
  relay_track_dropped_delta?: number;
  relay_track_slow_subscribers?: number;
  relay_subscriber_queued_objects?: number;
  relay_subscriber_queued_bytes?: number;
  relay_subscriber_slow_strikes?: number;
  remote_congestion_state?: string;
  remote_congestion_source?: string;
  remote_congestion_reason?: string;
};

export type CreateSessionRequest = {
  role: SessionRole;
  tenant_id: string;
  room_id: string;
  user_id: string;
  target_publisher_id?: string;
  capabilities: {
    transports: string[];
    moq_draft: string;
    object_formats: string[];
    media_protocols: string[];
    video_codecs: Array<{
      codec: string;
      width: number;
      height: number;
      fps: number;
      bitrate_bps: number;
    }>;
    audio_codecs: Array<{
      codec: string;
      sample_rate: number;
      channels: number;
    }>;
    tracks: string[];
  };
};

export type BrowserClientConfig = {
  signalingBaseUrl: string;
  signalingWsUrl: string;
};

export type BrowserClientErrorCode =
  "configuration" | "network" | "http" | "protocol" | "closed";

/** Stable error surface for embedders; callers do not need to parse strings. */
export class MoqCastClientError extends Error {
  readonly code: BrowserClientErrorCode;
  readonly status?: number;
  readonly cause?: unknown;

  constructor(
    code: BrowserClientErrorCode,
    message: string,
    options: { status?: number; cause?: unknown } = {},
  ) {
    super(message);
    this.name = "MoqCastClientError";
    this.code = code;
    this.status = options.status;
    this.cause = options.cause;
  }
}

export function trimTrailingSlash(value: string) {
  return value.replace(/\/+$/, "");
}

export function firstConfiguredValue(...values: Array<string | undefined>) {
  for (const value of values) {
    if (value?.trim()) {
      return value.trim();
    }
  }
  throw new MoqCastClientError("configuration", "missing runtime config value");
}

export function signalingWebSocketUrl(baseUrl: string) {
  const url = new URL("/v1/ws", baseUrl);
  url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
  return url.toString();
}

export function signalingWebSocketSessionUrl(
  baseUrl: string,
  session?: Pick<SessionResponse, "session_id" | "signaling_ticket">,
) {
  const url = new URL(baseUrl);
  if (session?.session_id) {
    url.searchParams.set("session_id", session.session_id);
  }
  if (session?.signaling_ticket) {
    url.searchParams.set("ticket", session.signaling_ticket);
  }
  return url.toString();
}

export function isPublishSource(value: unknown): value is PublishSource {
  return value === "camera" || value === "screen";
}

export function signalingFetchFailureHint(
  url: string,
  pageLocation: Location = window.location,
) {
  const target = new URL(url, pageLocation.href);
  const hints = [`当前页面 Origin=${pageLocation.origin}`];
  if (pageLocation.protocol === "https:" && target.protocol === "http:") {
    hints.push("HTTPS 页面不能请求 HTTP 信令地址，请改用 HTTPS/WSS 信令入口");
  }
  hints.push("请确认信令服务已启动，并且 CORS 允许当前页面 Origin");
  return hints.join("；");
}

export async function fetchSignaling(
  url: string,
  init: RequestInit,
  label: string,
) {
  try {
    return await fetch(url, init);
  } catch (error) {
    throw new MoqCastClientError(
      "network",
      `${label} 连接失败：${String(error)}；URL=${url}；${signalingFetchFailureHint(url)}`,
      { cause: error },
    );
  }
}

export type SignalingEventHandler = (
  event: SignalingEvent,
  raw: string,
) => void;

/** A small, lifecycle-aware WebSocket wrapper suitable for UI components. */
export class BrowserSignalingConnection {
  private readonly eventHandlers = new Set<SignalingEventHandler>();
  private readonly closeHandlers = new Set<(event: CloseEvent) => void>();
  private readonly errorHandlers = new Set<(event: Event) => void>();
  private settled = false;

  readonly ready: Promise<void>;

  constructor(
    readonly socket: WebSocket,
    readonly session: SessionResponse,
  ) {
    this.ready = new Promise<void>((resolve, reject) => {
      socket.addEventListener("open", () => {
        this.settled = true;
        resolve();
      });
      socket.addEventListener("error", (event) => {
        if (!this.settled) {
          this.settled = true;
          reject(
            new MoqCastClientError("network", "信令 WebSocket 连接失败", {
              cause: event,
            }),
          );
        }
        for (const handler of this.errorHandlers) handler(event);
      });
      socket.addEventListener("message", (event) => {
        if (typeof event.data !== "string") return;
        try {
          const raw = JSON.parse(event.data) as unknown;
          if (!validateServerSignalingMessage(raw)) {
            throw new Error("missing event type");
          }
          const message = raw as {
            schema_version: number;
            type: string;
            payload: Record<string, unknown>;
          };
          const payload =
            message.payload && typeof message.payload === "object"
              ? message.payload
              : {};
          for (const handler of this.eventHandlers)
            handler(
              { type: message.type, ...payload } as SignalingEvent,
              event.data,
            );
        } catch (error) {
          for (const handler of this.errorHandlers) {
            handler(
              new ErrorEvent("error", {
                error: new MoqCastClientError("protocol", "无效的信令事件", {
                  cause: error,
                }),
              }),
            );
          }
        }
      });
      socket.addEventListener("close", (event) => {
        if (!this.settled) {
          this.settled = true;
          reject(
            new MoqCastClientError(
              "closed",
              `信令 WebSocket 在连接建立前关闭（code=${event.code}）`,
            ),
          );
        }
        for (const handler of this.closeHandlers) handler(event);
      });
    });
  }

  onEvent(handler: SignalingEventHandler) {
    this.eventHandlers.add(handler);
    return () => this.eventHandlers.delete(handler);
  }

  onClose(handler: (event: CloseEvent) => void) {
    this.closeHandlers.add(handler);
    return () => this.closeHandlers.delete(handler);
  }

  onError(handler: (event: Event) => void) {
    this.errorHandlers.add(handler);
    return () => this.errorHandlers.delete(handler);
  }

  send(event: unknown) {
    if (this.socket.readyState !== WebSocket.OPEN) {
      throw new MoqCastClientError("closed", "信令 WebSocket 尚未连接");
    }
    const record =
      event && typeof event === "object"
        ? (event as Record<string, unknown>)
        : {};
    const { type, ...payload } = record;
    this.socket.send(
      JSON.stringify({
        schema_version: PROTOCOL_SCHEMA_VERSION,
        type,
        payload,
      }),
    );
  }

  close(code?: number, reason?: string) {
    this.socket.close(code, reason);
  }
}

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
  onObject?: (object: DecodedMoqtObject) => void;
  onError?: (error: unknown) => void;
};

export type BrowserSubscriberState = "idle" | "subscribed" | "closed";

async function mediaDeadline<T>(
  operation: Promise<T>,
  cancel: () => void,
  timeoutMs = 5000,
): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      operation,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => {
          reject(new MoqCastClientError("network", "media request timed out"));
          try {
            cancel();
          } catch {
            /* Cleanup must not prevent timeout rejection. */
          }
        }, timeoutMs);
      }),
    ]);
  } finally {
    if (timer !== undefined) clearTimeout(timer);
  }
}

function nextRequestId(value: number) {
  if (!Number.isSafeInteger(value) || value > Number.MAX_SAFE_INTEGER - 2) {
    throw new MoqCastClientError("protocol", "MOQT request ID exhausted");
  }
  return value;
}

/** MOQT publisher API: track announcement, object transport and graceful finish. */
export class BrowserPublisher {
  private readonly aliases = new Map<string, number>();
  private readonly publishRequests = new Map<
    string,
    WritableStreamDefaultWriter<Uint8Array>
  >();
  private readonly subgroupWriters = new Map<
    string,
    WritableStreamDefaultWriter<Uint8Array>
  >();
  private readonly retiringSubgroupWriters = new Set<
    WritableStreamDefaultWriter<Uint8Array>
  >();
  private readonly subgroupTracks = new Set<string>();
  private datagramWriter?: WritableStreamDefaultWriter<Uint8Array>;
  private pendingDatagrams = 0;
  private requestId = 0;
  private closed = false;

  constructor(
    readonly connection: BrowserMediaConnection,
    readonly options: BrowserPublisherOptions = {},
  ) {}

  get publishedTracks() {
    return [...this.aliases.keys()];
  }

  async publishTrack(track: string) {
    if (this.closed) throw new MoqCastClientError("closed", "publisher 已关闭");
    const existing = this.aliases.get(track);
    if (existing !== undefined) return existing;
    const alias = this.aliases.size;
    const request = await this.connection.transport.createBidirectionalStream();
    const writer = request.writable.getWriter();
    await writer.write(
      encodeRequest(
        MOQ_PUBLISH,
        nextRequestId(this.requestId),
        this.connection.session.namespace,
        track,
        alias,
      ),
    );
    this.requestId += 2;
    const response = await readMoqtControlMessage(request.readable);
    if (response[0] === undefined)
      throw new MoqCastClientError("protocol", "MOQT PUBLISH 响应为空");
    const responseType = readVarint(response, 0).value;
    if (responseType === BigInt(MOQ_REQUEST_ERROR))
      throw new MoqCastClientError("protocol", "MOQT PUBLISH 被 Relay 拒绝");
    if (responseType !== BigInt(MOQ_REQUEST_OK))
      throw new MoqCastClientError("protocol", "Relay 未返回 MOQT PUBLISH_OK");
    this.aliases.set(track, alias);
    this.publishRequests.set(track, writer);
    return alias;
  }

  async send(object: BrowserMediaObject) {
    if (this.closed) throw new MoqCastClientError("closed", "publisher 已关闭");
    const alias = await this.publishTrack(object.header.track);
    const sendHeader = {
      ...object.header,
      sendTimestampUs: BigInt(Date.now()) * 1000n,
    };
    const datagramFirst =
      this.options.videoDeltaTransportMode === "datagram_first";
    const useDatagram =
      sendHeader.payloadKind === "encoded_audio_batch" ||
      (datagramFirst && sendHeader.priority === "video_delta");
    if (
      useDatagram &&
      encodeMoqtObjectDatagram(sendHeader, alias, object.payload).byteLength <=
        this.connection.transport.datagrams.maxDatagramSize
    ) {
      const writer = (this.datagramWriter ??=
        this.connection.transport.datagrams.writable.getWriter());
      const frame = encodeMoqtObjectDatagram(sendHeader, alias, object.payload);
      // A single writer serializes concurrent audio/video datagrams. Each lane
      // remains bounded by the sender; a video stream write cannot hold this lock.
      await this.writeDatagram(writer, frame);
      const result = {
        transport: "datagram" as const,
        fallbackToStream: false,
        wireBytes: frame.byteLength,
      };
      this.options.onSend?.(result);
      return result;
    }
    let writer = this.subgroupWriters.get(object.header.track);
    if (!writer) {
      writer = (
        await this.connection.transport.createUnidirectionalStream()
      ).getWriter();
      this.subgroupWriters.set(object.header.track, writer);
      this.subgroupTracks.add(object.header.track);
    }
    const frame = encodeMoqtSubgroup(sendHeader, alias, object.payload);
    await this.writeReliableFrame(object.header.track, writer, frame);
    const result = {
      transport: "stream" as const,
      fallbackToStream: useDatagram,
      wireBytes: frame.byteLength,
    };
    this.options.onSend?.(result);
    return result;
  }

  private async writeDatagram(
    writer: WritableStreamDefaultWriter<Uint8Array>,
    frame: Uint8Array,
  ) {
    if (this.pendingDatagrams >= 2)
      throw new MoqCastClientError("network", "datagram queue is full");
    this.pendingDatagrams++;
    const write = writer.write(frame);
    void write.then(
      () => {
        this.pendingDatagrams--;
      },
      () => {
        this.pendingDatagrams--;
      },
    );
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      await Promise.race([
        write,
        new Promise<never>((_, reject) => {
          timer = setTimeout(
            () =>
              reject(
                new MoqCastClientError("network", "datagram writer stalled"),
              ),
            this.options.writeTimeoutMs ?? 250,
          );
        }),
      ]);
    } finally {
      if (timer !== undefined) clearTimeout(timer);
    }
  }

  resetReliableTrackWriter(track: string, reason: string) {
    const writer = this.subgroupWriters.get(track);
    if (!writer) return;
    this.subgroupWriters.delete(track);
    void writer.abort(reason).catch(() => undefined);
  }

  resetRetiringReliableTrackWriters(reason: string) {
    const writers = [...this.retiringSubgroupWriters];
    this.retiringSubgroupWriters.clear();
    writers.forEach((writer) => {
      void writer.abort(reason).catch(() => undefined);
    });
  }

  finishReliableTrackWriter(track: string) {
    const writer = this.subgroupWriters.get(track);
    if (!writer) return;
    this.subgroupWriters.delete(track);
    this.retiringSubgroupWriters.add(writer);
    void writer
      .close()
      .catch(() => undefined)
      .finally(() => this.retiringSubgroupWriters.delete(writer));
  }

  private async writeReliableFrame(
    track: string,
    writer: WritableStreamDefaultWriter<Uint8Array>,
    frame: Uint8Array,
  ) {
    const timeoutMs = this.options.writeTimeoutMs;
    let timeoutId: number | undefined;
    try {
      if (timeoutMs === undefined) {
        await writer.write(frame);
        return;
      }
      await new Promise<void>((resolve, reject) => {
        timeoutId = window.setTimeout(
          () =>
            reject(
              new MoqCastClientError(
                "network",
                `reliable media write exceeded ${timeoutMs}ms`,
              ),
            ),
          timeoutMs,
        );
        writer.write(frame).then(resolve, reject);
      });
    } catch (error) {
      if (this.subgroupWriters.get(track) === writer) {
        this.subgroupWriters.delete(track);
      }
      void writer
        .abort("reliable media write exceeded live latency budget")
        .catch(() => undefined);
      throw error;
    } finally {
      if (timeoutId !== undefined) {
        window.clearTimeout(timeoutId);
      }
    }
  }

  async close() {
    if (this.closed) return;
    this.closed = true;
    void this.datagramWriter?.abort("publisher closed").catch(() => undefined);
    await Promise.allSettled(
      [
        ...this.subgroupWriters.values(),
        ...this.retiringSubgroupWriters.values(),
      ].map((writer) => writer.close()),
    );
    this.subgroupWriters.clear();
    this.retiringSubgroupWriters.clear();
    const reason = new TextEncoder().encode("publisher finished");
    await Promise.allSettled(
      [...this.publishRequests.entries()].map(async ([track, writer]) => {
        const body: number[] = [];
        writeVarint(2n, body);
        writeVarint(this.subgroupTracks.has(track) ? 1n : 0n, body);
        writeVarint(BigInt(reason.byteLength), body);
        body.push(...reason);
        await writer.write(
          new Uint8Array([
            MOQ_PUBLISH_DONE,
            body.length >> 8,
            body.length & 0xff,
            ...body,
          ]),
        );
        await writer.close();
      }),
    );
    this.connection.close();
  }
}

/** MOQT subscriber API with a single object callback for stream/datagram delivery. */
export class BrowserSubscriber {
  private requestId = 0;
  private alias?: number;
  private stopped = false;
  private subscribedTrack?: string;
  private readonly onObject?: (object: DecodedMoqtObject) => void;
  private readonly onError?: (error: unknown) => void;

  constructor(
    readonly connection: BrowserMediaConnection,
    options: BrowserSubscriberOptions = {},
  ) {
    this.onObject = options.onObject;
    this.onError = options.onError;
  }

  subscribeTrack(track: string) {
    return mediaDeadline(this.subscribeTrackRequest(track), () =>
      this.connection.close(),
    );
  }

  private async subscribeTrackRequest(track: string) {
    if (this.stopped)
      throw new MoqCastClientError("closed", "subscriber 已关闭");
    const subscribeRequestId = nextRequestId(this.requestId);
    const request = await this.connection.transport.createBidirectionalStream();
    const writer = request.writable.getWriter();
    await writer.write(
      encodeRequest(
        MOQ_SUBSCRIBE,
        subscribeRequestId,
        this.connection.session.namespace,
        track,
      ),
    );
    this.requestId += 2;
    await writer.close();
    this.alias = await readSubscribeOk(request.readable);
    this.subscribedTrack = track;
    this.startReaders();
    return this.alias;
  }

  get subscribeRequestId() {
    return this.requestId - 2;
  }

  get track() {
    return this.subscribedTrack;
  }

  get state(): BrowserSubscriberState {
    return this.stopped
      ? "closed"
      : this.alias === undefined
        ? "idle"
        : "subscribed";
  }

  async fetchJoining(joiningRequestId = this.subscribeRequestId) {
    if (joiningRequestId < 0) {
      throw new MoqCastClientError(
        "protocol",
        "缺少有效的 SUBSCRIBE request ID",
      );
    }
    await requestJoiningFetch(
      this.connection.transport,
      nextRequestId(this.requestId),
      joiningRequestId,
    );
    this.requestId += 2;
  }

  private startReaders() {
    const transport = this.connection.transport;
    const datagrams = transport.datagrams.readable.getReader();
    void (async () => {
      try {
        while (!this.stopped) {
          const { done, value } = await datagrams.read();
          if (done) break;
          const object = decodeMoqtObjectDatagram(new Uint8Array(value));
          if (object.trackAlias === this.alias) this.onObject?.(object);
        }
      } catch (error) {
        this.onError?.(error);
      } finally {
        datagrams.releaseLock();
      }
    })();
    const streams = transport.incomingUnidirectionalStreams.getReader();
    void (async () => {
      try {
        while (!this.stopped) {
          const { done, value } = await streams.read();
          if (done) break;
          void this.readStream(value).catch((error: unknown) => {
            // Relay cancels obsolete GOPs with 0x4d43. Some browser/relay
            // combinations expose that reset as code 0 instead. Both terminate
            // only this stream; sequence-gap recovery protects the decoder.
            const reset = error as {
              source?: string;
              streamErrorCode?: number;
            } | null;
            if (
              reset?.source === "stream" &&
              (reset.streamErrorCode === 0x4d43 || reset.streamErrorCode === 0)
            )
              return;
            if (!this.stopped) this.onError?.(error);
          });
        }
      } catch (error) {
        this.onError?.(error);
      } finally {
        streams.releaseLock();
      }
    })();
  }

  private async readStream(stream: ReadableStream<Uint8Array>) {
    const reader = stream.getReader();
    let buffer = new Uint8Array(0);
    let fetchHeaderConsumed = false;
    try {
      while (!this.stopped) {
        const { done, value } = await reader.read();
        if (done) break;
        const next = new Uint8Array(buffer.byteLength + value.byteLength);
        next.set(buffer);
        next.set(value, buffer.byteLength);
        buffer = next;
        if (
          !fetchHeaderConsumed &&
          buffer.byteLength &&
          buffer[0] === MOQ_FETCH_HEADER
        ) {
          try {
            const header = readVarint(buffer, 0);
            const request = readVarint(buffer, header.offset);
            buffer = buffer.slice(request.offset);
            fetchHeaderConsumed = true;
          } catch {
            continue;
          }
        }
        while (buffer.byteLength) {
          let decoded;
          try {
            decoded = fetchHeaderConsumed
              ? decodeMoqtFetchObjectPrefix(buffer)
              : decodeMoqtSubgroupPrefix(buffer);
            buffer = buffer.slice(decoded.consumed);
          } catch {
            break;
          }
          if (
            decoded.object.trackAlias === undefined ||
            decoded.object.trackAlias === this.alias
          ) {
            this.onObject?.(decoded.object);
          }
        }
      }
    } finally {
      reader.releaseLock();
    }
  }

  close() {
    this.stopped = true;
    this.connection.close();
  }
}

/** Owns one WebTransport + MOQT control session for an embeddable client. */
export class BrowserMediaConnection {
  readonly transport: WebTransport;
  readonly ready: Promise<BrowserMediaControl>;
  /** Sanitized endpoint suitable for diagnostics; it deliberately excludes the session token. */
  readonly endpoint: string;
  private control?: BrowserMediaControl;
  private closed = false;

  constructor(
    readonly session: SessionResponse,
    readonly role: BrowserMediaRole,
  ) {
    if (!("WebTransport" in window)) {
      throw new MoqCastClientError(
        "configuration",
        "当前浏览器缺少 WebTransport",
      );
    }
    const endpoint = new URL(session.endpoint);
    endpoint.searchParams.set("token", session.token);
    if (role === "subscriber") endpoint.searchParams.set("role", "subscriber");
    this.endpoint = `${endpoint.origin}${endpoint.pathname}`;
    this.transport = new WebTransport(
      endpoint.toString(),
      makeMediaTransportOptions(session),
    );
    this.ready = this.connect();
    void this.transport.closed.then(
      () => {
        this.closed = true;
      },
      () => {
        this.closed = true;
      },
    );
  }

  private async connect() {
    try {
      await this.transport.ready;
      this.control = await initializeMoqtSession(this.transport);
      return this.control;
    } catch (error) {
      this.transport.close();
      if (error instanceof MoqCastClientError) throw error;
      const detail =
        error instanceof Error && error.message ? `：${error.message}` : "";
      throw new MoqCastClientError(
        "network",
        `建立媒体 WebTransport/MOQT 连接失败（${this.endpoint}）${detail}`,
        {
          cause: error,
        },
      );
    }
  }

  get controlStreams() {
    return this.control;
  }

  get isClosed() {
    return this.closed;
  }

  close() {
    if (this.closed) return;
    this.closed = true;
    this.control?.reader.releaseLock();
    this.control?.writer.releaseLock();
    this.transport.close();
  }
}

/** Session handle exposed to embeddable Web Client components. */
export class MoqCastBrowserSession {
  private signaling?: BrowserSignalingConnection;
  private media?: BrowserMediaConnection;
  private readonly independentMedia = new Set<BrowserMediaConnection>();
  private closed = false;

  constructor(
    readonly client: MoqCastBrowserClient,
    readonly role: SessionRole,
    readonly session: SessionResponse,
  ) {}

  connectSignaling() {
    if (this.closed) {
      return Promise.reject(new MoqCastClientError("closed", "session 已关闭"));
    }
    if (!this.signaling) {
      this.signaling = new BrowserSignalingConnection(
        this.client.connectSignalingSocket(this.session),
        this.session,
      );
    }
    return this.signaling.ready.then(() => this.signaling!);
  }

  get signalingConnection() {
    return this.signaling;
  }

  connectMedia(role: BrowserMediaRole = this.role) {
    if (this.closed) {
      return Promise.reject(new MoqCastClientError("closed", "session 已关闭"));
    }
    if (!this.media || this.media.role !== role || this.media.isClosed) {
      this.media?.close();
      this.media = new BrowserMediaConnection(this.session, role);
    }
    return this.media.ready.then(() => this.media!);
  }

  async openPublisher(options: BrowserPublisherOptions = {}) {
    const connection = await this.connectMedia("publisher");
    return new BrowserPublisher(connection, options);
  }

  async openSubscriber(options: BrowserSubscriberOptions = {}) {
    const connection = await this.connectMedia("subscriber");
    return new BrowserSubscriber(connection, options);
  }

  /** One-track relay sessions need a separate media connection for paired audio. */
  async openIndependentSubscriber(options: BrowserSubscriberOptions = {}) {
    if (this.closed) throw new MoqCastClientError("closed", "session 已关闭");
    const connection = new BrowserMediaConnection(this.session, "subscriber");
    this.independentMedia.add(connection);
    void connection.transport.closed.then(
      () => this.independentMedia.delete(connection),
      () => this.independentMedia.delete(connection),
    );
    try {
      await mediaDeadline(connection.ready, () => connection.close());
      if (this.closed) throw new MoqCastClientError("closed", "session 已关闭");
      return new BrowserSubscriber(connection, options);
    } catch (error) {
      connection.close();
      this.independentMedia.delete(connection);
      throw error;
    }
  }

  get mediaConnection() {
    return this.media;
  }

  async close() {
    if (this.closed) return;
    this.closed = true;
    this.media?.close();
    this.independentMedia.forEach((connection) => connection.close());
    this.independentMedia.clear();
    this.signaling?.close(1000, "client closed");
    return this.client.closeSession(this.session);
  }
}

export class MoqCastBrowserClient {
  constructor(private readonly config: BrowserClientConfig) {
    try {
      const signaling = new URL(config.signalingBaseUrl);
      const websocket = new URL(config.signalingWsUrl);
      if (!/^https?:$/.test(signaling.protocol))
        throw new Error("signalingBaseUrl must use http(s)");
      if (!/^wss?:$/.test(websocket.protocol))
        throw new Error("signalingWsUrl must use ws(s)");
    } catch (error) {
      throw new MoqCastClientError("configuration", "无效的信令地址配置", {
        cause: error,
      });
    }
  }

  async openSession(request: CreateSessionRequest) {
    const session = await this.createSession(request);
    return new MoqCastBrowserSession(this, request.role, session);
  }

  async createSession(request: CreateSessionRequest) {
    const sessionUrl = `${this.config.signalingBaseUrl}/v1/session`;
    const response = await fetchSignaling(
      sessionUrl,
      {
        method: "POST",
        headers: {
          "content-type": "application/json",
        },
        body: JSON.stringify({
          schema_version: PROTOCOL_SCHEMA_VERSION,
          ...request,
        }),
      },
      "创建信令 session",
    );

    if (!response.ok) {
      const detail = await response.text().catch(() => "");
      throw new MoqCastClientError(
        "http",
        `session request failed: ${response.status}${detail ? ` ${detail}` : ""}`,
        { status: response.status },
      );
    }
    try {
      const raw = (await response.json()) as unknown;
      if (!validateCreateSessionResponse(raw)) {
        throw new MoqCastClientError("protocol", "不支持的 session 协议版本");
      }
      const session = raw as SessionResponse;
      return session;
    } catch (error) {
      throw new MoqCastClientError(
        "protocol",
        "信令 session 响应不是有效 JSON",
        {
          cause: error,
        },
      );
    }
  }

  async closeSession(session: SessionResponse) {
    const response = await fetchSignaling(
      `${this.config.signalingBaseUrl}/v1/session/${session.session_id}`,
      {
        method: "DELETE",
        headers: {
          authorization: `Bearer ${session.token}`,
        },
      },
      "关闭信令 session",
    );
    if (!response.ok && response.status !== 404) {
      throw new MoqCastClientError(
        "http",
        `关闭信令 session 失败：${response.status}`,
        { status: response.status },
      );
    }
    return response;
  }

  connectSignalingSocket(session: SessionResponse) {
    return new WebSocket(
      signalingWebSocketSessionUrl(this.config.signalingWsUrl, session),
    );
  }

  sendSignalingEvent(socket: WebSocket | undefined, event: unknown) {
    if (!socket || socket.readyState !== WebSocket.OPEN) {
      return false;
    }
    const record =
      event && typeof event === "object"
        ? (event as Record<string, unknown>)
        : {};
    const { type, ...payload } = record;
    socket.send(
      JSON.stringify({
        schema_version: PROTOCOL_SCHEMA_VERSION,
        type,
        payload,
      }),
    );
    return true;
  }
}
