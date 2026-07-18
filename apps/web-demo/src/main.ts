import "./styles.css";

type ClientState =
  | "idle"
  | "signaling"
  | "connecting_media"
  | "publishing"
  | "subscribing"
  | "reconnecting"
  | "failed"
  | "closed";

type SessionResponse = {
  session_id: string;
  endpoint: string;
  namespace: {
    tenant_id: string;
    room_id: string;
    publisher_id: string;
  };
  token: string;
  media_certificate_hash?: number[];
  selected: {
    transport: string;
    moq_draft: string;
    object_format: string;
    video_codec?: string;
    audio_codec?: string;
  };
};

type TrackCatalogEntry = {
  namespace: {
    tenant_id: string;
    room_id: string;
    publisher_id: string;
  };
  track: string;
  kind: "video" | "audio" | "data";
  codec: string;
  width?: number;
  height?: number;
  fps?: number;
  bitrate_bps?: number;
};

type SignalingEvent =
  | {
      type: "room.snapshot";
      tracks: TrackCatalogEntry[];
    }
  | {
      type: "track.published";
      track: TrackCatalogEntry;
    };

type EncodedObjectHeader = {
  track: string;
  groupId: bigint;
  objectId: bigint;
  sequence: bigint;
  timestampUs: bigint;
  durationUs?: bigint;
  priority: ObjectPriority;
  payloadKind: PayloadKind;
};

type ObjectPriority = "audio" | "video_keyframe" | "video_delta" | "metadata";
type PayloadKind = "encoded_video_chunk" | "encoded_audio_batch" | "metadata_json";

type RelayStatsResponse = {
  publisher_connections: number;
  subscriber_connections: number;
  active_publishers: number;
  active_subscribers: number;
  ingested_objects: number;
  ingested_bytes: number;
  fanout_objects: number;
  fanout_bytes: number;
  replay_objects: number;
  replay_bytes: number;
  dropped_subscribers: number;
  replay_groups: Array<{
    namespace: string;
    track: string;
    group_id: number;
    objects: number;
    payload_bytes: number;
  }>;
};

const state: {
  clientState: ClientState;
  localStream?: MediaStream;
  session?: SessionResponse;
  socket?: WebSocket;
  videoEncoder?: VideoEncoder;
  videoDecoder?: VideoDecoder;
  videoTrackProcessor?: MediaStreamTrackProcessor<VideoFrame>;
  videoFrameReader?: ReadableStreamDefaultReader<VideoFrame>;
  mediaTransport?: WebTransport;
  mediaWriter?: WritableStreamDefaultWriter<Uint8Array>;
  receivedObjects: number;
  receivedBytes: number;
  receiveBufferedBytes: number;
  decodedFrames: number;
  paintedFrames: number;
  decodeErrors: number;
  lastLatencyMs?: number;
  waitingForKeyframe: boolean;
  subscribeStartedAt?: number;
  firstFrameMs?: number;
  lastReceivedTrack?: string;
  encodedVideoObjects: number;
  encodedVideoBytes: number;
  sentObjects: number;
  sentBytes: number;
  droppedObjects: number;
  pendingObjects: number;
  lastEncodedObjectBytes?: number;
  metricsSample: MetricsSample;
  derived: DerivedMetrics;
  logs: string[];
  availableTracks: TrackCatalogEntry[];
  selectedTrack: string;
  relayStats?: RelayStatsResponse;
  relayStatsError?: string;
} = {
  clientState: "idle",
  encodedVideoObjects: 0,
  encodedVideoBytes: 0,
  sentObjects: 0,
  sentBytes: 0,
  receivedObjects: 0,
  receivedBytes: 0,
  receiveBufferedBytes: 0,
  decodedFrames: 0,
  paintedFrames: 0,
  decodeErrors: 0,
  waitingForKeyframe: true,
  droppedObjects: 0,
  pendingObjects: 0,
  metricsSample: makeMetricsSample(),
  derived: {
    encodeFps: 0,
    sendKbps: 0,
    receiveKbps: 0,
    decodeFps: 0,
    paintFps: 0,
  },
  logs: [],
  availableTracks: [],
  selectedTrack: "camera/main/video",
};

type MetricsSample = {
  at: number;
  encodedVideoObjects: number;
  sentBytes: number;
  receivedBytes: number;
  decodedFrames: number;
  paintedFrames: number;
};

type DerivedMetrics = {
  encodeFps: number;
  sendKbps: number;
  receiveKbps: number;
  decodeFps: number;
  paintFps: number;
};

let hasRenderedShell = false;
let metricsRenderPending = false;
let latestRemoteFrame: VideoFrame | undefined;
let paintScheduled = false;
const SIGNALING_BASE_URL = "http://127.0.0.1:8080";
const SIGNALING_WS_URL = "ws://127.0.0.1:8080/v1/ws";
const RELAY_STATS_URL = "http://127.0.0.1:4444/stats";
const KEYFRAME_INTERVAL_MS = 2000;
const MAX_PENDING_OBJECTS = 90;
const VIDEO_CODEC = "vp8";
const VIDEO_WIDTH = 1280;
const VIDEO_HEIGHT = 720;

function wallClockTimestampUs() {
  return Math.round((performance.timeOrigin + performance.now()) * 1000);
}

function log(message: string) {
  state.logs.unshift(`[${new Date().toLocaleTimeString()}] ${message}`);
  state.logs = state.logs.slice(0, 80);
  render();
}

function makeMetricsSample(): MetricsSample {
  return {
    at: performance.now(),
    encodedVideoObjects: 0,
    sentBytes: 0,
    receivedBytes: 0,
    decodedFrames: 0,
    paintedFrames: 0,
  };
}

function resetReceiveMetrics() {
  state.receivedObjects = 0;
  state.receivedBytes = 0;
  state.receiveBufferedBytes = 0;
  state.decodedFrames = 0;
  state.paintedFrames = 0;
  state.decodeErrors = 0;
  state.waitingForKeyframe = true;
  state.firstFrameMs = undefined;
  state.lastLatencyMs = undefined;
  state.lastReceivedTrack = undefined;
  latestRemoteFrame?.close();
  latestRemoteFrame = undefined;
  const canvas = document.querySelector<HTMLCanvasElement>("#remoteCanvas");
  const context = canvas?.getContext("2d");
  if (canvas && context) {
    context.clearRect(0, 0, canvas.width, canvas.height);
  }
}

function updateDerivedMetrics() {
  const now = performance.now();
  const elapsedSeconds = (now - state.metricsSample.at) / 1000;
  if (elapsedSeconds < 1) {
    return;
  }

  state.derived = {
    encodeFps: (state.encodedVideoObjects - state.metricsSample.encodedVideoObjects) / elapsedSeconds,
    sendKbps: ((state.sentBytes - state.metricsSample.sentBytes) * 8) / elapsedSeconds / 1000,
    receiveKbps: ((state.receivedBytes - state.metricsSample.receivedBytes) * 8) / elapsedSeconds / 1000,
    decodeFps: (state.decodedFrames - state.metricsSample.decodedFrames) / elapsedSeconds,
    paintFps: (state.paintedFrames - state.metricsSample.paintedFrames) / elapsedSeconds,
  };
  state.metricsSample = {
    at: now,
    encodedVideoObjects: state.encodedVideoObjects,
    sentBytes: state.sentBytes,
    receivedBytes: state.receivedBytes,
    decodedFrames: state.decodedFrames,
    paintedFrames: state.paintedFrames,
  };
}

async function fetchRelayStats() {
  try {
    const response = await fetch(RELAY_STATS_URL, { cache: "no-store" });
    if (!response.ok) {
      throw new Error(`stats request failed: ${response.status}`);
    }
    state.relayStats = (await response.json()) as RelayStatsResponse;
    state.relayStatsError = undefined;
  } catch (error) {
    state.relayStatsError = String(error);
  }
  updateRelayStats();
}

function currentUserId() {
  let userId = localStorage.getItem("moqcast.userId");
  if (!userId) {
    userId = `web_${crypto.randomUUID().slice(0, 8)}`;
    localStorage.setItem("moqcast.userId", userId);
  }
  return userId;
}

async function startPreview() {
  state.clientState = "signaling";
  render();

  state.localStream = await navigator.mediaDevices.getUserMedia({
    video: {
      width: { ideal: 1280 },
      height: { ideal: 720 },
      frameRate: { ideal: 30, max: 30 },
    },
    audio: {
      channelCount: { ideal: 2 },
      sampleRate: { ideal: 48000 },
      echoCancellation: true,
      noiseSuppression: true,
    },
  });

  state.clientState = "idle";
  log("已获取本地摄像头和麦克风。");
}

async function createSession(role: "publisher" | "subscriber") {
  state.clientState = "signaling";
  render();

  const response = await fetch(`${SIGNALING_BASE_URL}/v1/session`, {
    method: "POST",
    headers: {
      "content-type": "application/json",
    },
    body: JSON.stringify({
      role,
      tenant_id: "demo",
      room_id: "live_123",
      user_id: currentUserId(),
      capabilities: {
        transports: ["webtransport"],
        moq_draft: "draft-18",
        object_formats: ["encoded-frame"],
        video_codecs: [
          {
            codec: VIDEO_CODEC,
            width: VIDEO_WIDTH,
            height: VIDEO_HEIGHT,
            fps: 30,
            bitrate_bps: 1500000,
          },
        ],
        audio_codecs: [
          {
            codec: "opus",
            sample_rate: 48000,
            channels: 2,
          },
        ],
        tracks:
          role === "publisher"
            ? ["camera/main/video", "microphone/main/audio"]
            : [],
      },
    }),
  });

  if (!response.ok) {
    throw new Error(`session request failed: ${response.status}`);
  }

  state.session = (await response.json()) as SessionResponse;
  log(
    `信令 session 创建成功：${state.session.session_id}，媒体端点 ${state.session.endpoint}`,
  );

  connectSignalingSocket();
  return state.session;
}

function connectSignalingSocket() {
  state.socket?.close();
  const socket = new WebSocket(SIGNALING_WS_URL);
  state.socket = socket;

  socket.addEventListener("open", () => {
    log("WebSocket 信令已连接。");
  });
  socket.addEventListener("message", (event) => {
    log(`信令事件：${event.data}`);
    handleSignalingEvent(event.data);
  });
  socket.addEventListener("close", () => {
    log("WebSocket 信令已关闭。");
  });
  socket.addEventListener("error", () => {
    log("WebSocket 信令出错。");
  });
}

function handleSignalingEvent(data: string) {
  try {
    const event = JSON.parse(data) as SignalingEvent;
    if (event.type === "room.snapshot") {
      state.availableTracks = event.tracks.filter((track) => track.kind === "video");
      if (state.availableTracks[0]) {
        state.selectedTrack = state.availableTracks[0].track;
      }
      render();
      return;
    }
    if (event.type === "track.published" && event.track.kind === "video") {
      const exists = state.availableTracks.some((track) => track.track === event.track.track);
      if (!exists) {
        state.availableTracks = [...state.availableTracks, event.track];
      }
      state.selectedTrack = event.track.track;
      render();
    }
  } catch {
    // Echoed dev messages may not be signaling JSON.
  }
}

function priorityToWire(priority: ObjectPriority) {
  switch (priority) {
    case "audio":
      return 1;
    case "video_keyframe":
      return 2;
    case "video_delta":
      return 3;
    case "metadata":
      return 4;
  }
}

function wireToPriority(value: number): ObjectPriority {
  switch (value) {
    case 1:
      return "audio";
    case 2:
      return "video_keyframe";
    case 3:
      return "video_delta";
    case 4:
      return "metadata";
    default:
      throw new Error(`unknown priority ${value}`);
  }
}

function wireToPayloadKind(value: number): PayloadKind {
  switch (value) {
    case 1:
      return "encoded_video_chunk";
    case 2:
      return "encoded_audio_batch";
    case 3:
      return "metadata_json";
    default:
      throw new Error(`unknown payload kind ${value}`);
  }
}

function payloadKindToWire(payloadKind: PayloadKind) {
  switch (payloadKind) {
    case "encoded_video_chunk":
      return 1;
    case "encoded_audio_batch":
      return 2;
    case "metadata_json":
      return 3;
  }
}

function encodeMoqcastObject(header: EncodedObjectHeader, payload: Uint8Array) {
  const trackBytes = new TextEncoder().encode(header.track);
  if (trackBytes.byteLength > 0xffff) {
    throw new Error("track name too long");
  }

  const fixedHeaderLength = 56;
  const buffer = new ArrayBuffer(fixedHeaderLength + trackBytes.byteLength + payload.byteLength);
  const view = new DataView(buffer);
  let offset = 0;

  view.setUint8(offset++, 0x4d);
  view.setUint8(offset++, 0x51);
  view.setUint8(offset++, 0x43);
  view.setUint8(offset++, 0x31);
  view.setUint8(offset++, priorityToWire(header.priority));
  view.setUint8(offset++, payloadKindToWire(header.payloadKind));
  view.setUint16(offset, trackBytes.byteLength, false);
  offset += 2;
  view.setBigUint64(offset, header.groupId, false);
  offset += 8;
  view.setBigUint64(offset, header.objectId, false);
  offset += 8;
  view.setBigUint64(offset, header.sequence, false);
  offset += 8;
  view.setBigUint64(offset, header.timestampUs, false);
  offset += 8;
  view.setBigUint64(offset, header.durationUs ?? BigInt("18446744073709551615"), false);
  offset += 8;
  view.setUint32(offset, payload.byteLength, false);
  offset += 4;
  view.setUint32(offset, 0, false);
  offset += 4;

  new Uint8Array(buffer, offset, trackBytes.byteLength).set(trackBytes);
  offset += trackBytes.byteLength;
  new Uint8Array(buffer, offset, payload.byteLength).set(payload);
  return new Uint8Array(buffer);
}

function encodeStreamFrame(object: Uint8Array) {
  const frame = new Uint8Array(4 + object.byteLength);
  const view = new DataView(frame.buffer);
  view.setUint32(0, object.byteLength, false);
  frame.set(object, 4);
  return frame;
}

function decodeMoqcastObjectHeader(object: Uint8Array) {
  const view = new DataView(object.buffer, object.byteOffset, object.byteLength);
  if (
    view.getUint8(0) !== 0x4d ||
    view.getUint8(1) !== 0x51 ||
    view.getUint8(2) !== 0x43 ||
    view.getUint8(3) !== 0x31
  ) {
    throw new Error("invalid MQC1 object");
  }

  const priority = wireToPriority(view.getUint8(4));
  const payloadKind = wireToPayloadKind(view.getUint8(5));
  const trackLen = view.getUint16(6, false);
  const sequence = Number(view.getBigUint64(24, false));
  const timestampUs = Number(view.getBigUint64(32, false));
  const durationRaw = view.getBigUint64(40, false);
  const payloadLen = view.getUint32(48, false);
  const fixedHeaderLength = 56;
  const expectedLength = fixedHeaderLength + trackLen + payloadLen;
  if (object.byteLength !== expectedLength) {
    throw new Error(`object length mismatch: expected ${expectedLength}, got ${object.byteLength}`);
  }

  const track = new TextDecoder().decode(
    object.slice(fixedHeaderLength, fixedHeaderLength + trackLen),
  );
  const payload = object.slice(fixedHeaderLength + trackLen);
  return {
    track,
    priority,
    payloadKind,
    sequence,
    timestampUs,
    durationUs:
      durationRaw === BigInt("18446744073709551615") ? undefined : Number(durationRaw),
    payloadLen,
    payload,
  };
}

function makeMediaTransportOptions() {
  const options: WebTransportOptions = {
    allowPooling: false,
    congestionControl: "low-latency",
  };
  if (state.session?.media_certificate_hash?.length) {
    options.serverCertificateHashes = [
      {
        algorithm: "sha-256",
        value: new Uint8Array(state.session.media_certificate_hash),
      },
    ];
  }
  return options;
}

async function connectPublisherTransport() {
  const session = state.session;
  if (!session) {
    throw new Error("missing session");
  }
  const endpoint = session.endpoint;
  if (!endpoint) {
    throw new Error("missing media endpoint");
  }
  if (!("WebTransport" in window)) {
    throw new Error("当前浏览器缺少 WebTransport");
  }

  state.mediaWriter?.releaseLock();
  state.mediaTransport?.close();

  const transport = new WebTransport(
    `${endpoint}?token=${encodeURIComponent(session.token)}`,
    makeMediaTransportOptions(),
  );
  state.mediaTransport = transport;
  await transport.ready;
  const stream = await transport.createUnidirectionalStream();
  state.mediaWriter = stream.getWriter();
  log("WebTransport 已连接，并创建发布单向 stream。");

  transport.closed
    .then(() => handleTransportClosed(transport, "WebTransport 已关闭。"))
    .catch((error) => handleTransportClosed(transport, `WebTransport 异常关闭：${String(error)}`));
}

async function connectSubscriberTransport() {
  const session = state.session;
  if (!session) {
    throw new Error("missing session");
  }
  const endpoint = session.endpoint;
  if (!endpoint) {
    throw new Error("missing media endpoint");
  }
  if (!("WebTransport" in window)) {
    throw new Error("当前浏览器缺少 WebTransport");
  }

  state.mediaTransport?.close();
  const joiner = endpoint.includes("?") ? "&" : "?";
  const transport = new WebTransport(
    `${endpoint}${joiner}role=subscriber&track=${encodeURIComponent(state.selectedTrack)}&token=${encodeURIComponent(session.token)}`,
    makeMediaTransportOptions(),
  );
  state.mediaTransport = transport;
  await transport.ready;
  log("WebTransport 观看连接已建立，等待 Relay 下发 stream。");

  void readIncomingStreams(transport).catch((error) => {
    log(`观看接收循环退出：${String(error)}`);
  });
  transport.closed
    .then(() => handleTransportClosed(transport, "观看 WebTransport 已关闭。"))
    .catch((error) =>
      handleTransportClosed(transport, `观看 WebTransport 异常关闭：${String(error)}`),
    );
}

function handleTransportClosed(transport: WebTransport, message: string) {
  log(message);
  if (state.mediaTransport !== transport) {
    return;
  }
  state.mediaTransport = undefined;
  state.mediaWriter = undefined;
  if (state.clientState === "publishing" || state.clientState === "subscribing") {
    state.clientState = "closed";
    render();
  }
}

async function readIncomingStreams(transport: WebTransport) {
  const incoming = transport.incomingUnidirectionalStreams.getReader();
  while (state.clientState === "subscribing" || state.clientState === "connecting_media") {
    const { done, value } = await incoming.read();
    if (done) break;
    log("收到 Relay 下发的 unidirectional stream。");
    void readObjectStream(value).catch((error) => log(`观看 stream 读取失败：${String(error)}`));
  }
  incoming.releaseLock();
}

async function readObjectStream(stream: ReadableStream<Uint8Array>) {
  const reader = stream.getReader();
  let buffer: Uint8Array<ArrayBufferLike> = new Uint8Array(0);

  while (state.clientState === "subscribing" || state.clientState === "connecting_media") {
    const { done, value } = await reader.read();
    if (done) break;
    buffer = appendBytes(buffer, new Uint8Array(value));
    state.receiveBufferedBytes = buffer.byteLength;

    while (buffer.byteLength >= 4) {
      const view = new DataView(buffer.buffer, buffer.byteOffset, buffer.byteLength);
      const objectLen = view.getUint32(0, false);
      if (buffer.byteLength < 4 + objectLen) {
        break;
      }

      const object = new Uint8Array(buffer.slice(4, 4 + objectLen));
      const header = decodeMoqcastObjectHeader(object);
      state.receivedObjects += 1;
      state.receivedBytes += object.byteLength;
      state.lastReceivedTrack = header.track;
      state.lastLatencyMs = Math.max(0, Math.round(performance.now() + performance.timeOrigin - header.timestampUs / 1000));
      decodeVideoObject(header);
      buffer = buffer.slice(4 + objectLen);
      state.receiveBufferedBytes = buffer.byteLength;
    }
    scheduleMetricsRender();
  }
  reader.releaseLock();
}

function ensureVideoDecoder() {
  if (state.videoDecoder) {
    return state.videoDecoder;
  }
  if (!("VideoDecoder" in window)) {
    throw new Error("当前浏览器缺少 VideoDecoder");
  }

  const decoder = new VideoDecoder({
    output: (frame) => {
      latestRemoteFrame?.close();
      latestRemoteFrame = frame;
      state.decodedFrames += 1;
      if (state.firstFrameMs === undefined && state.subscribeStartedAt !== undefined) {
        state.firstFrameMs = Math.round(performance.now() - state.subscribeStartedAt);
      }
      scheduleRemotePaint();
      scheduleMetricsRender();
    },
    error: (error) => {
      state.decodeErrors += 1;
      state.waitingForKeyframe = true;
      try {
        state.videoDecoder?.close();
      } catch {
        // Decoder may already be closed by the browser after an error.
      }
      state.videoDecoder = undefined;
      log(`VideoDecoder 错误：${error.message}`);
    },
  });

  decoder.configure({
    codec: VIDEO_CODEC,
    codedWidth: VIDEO_WIDTH,
    codedHeight: VIDEO_HEIGHT,
    optimizeForLatency: true,
  });
  state.videoDecoder = decoder;
  return decoder;
}

function scheduleRemotePaint() {
  if (paintScheduled) {
    return;
  }
  paintScheduled = true;
  requestAnimationFrame(() => {
    paintScheduled = false;
    paintRemoteFrame();
  });
}

function paintRemoteFrame() {
  const frame = latestRemoteFrame;
  const canvas = document.querySelector<HTMLCanvasElement>("#remoteCanvas");
  const context = canvas?.getContext("2d");
  if (!frame || !canvas || !context) {
    return;
  }

  const displayWidth = frame.displayWidth || VIDEO_WIDTH;
  const displayHeight = frame.displayHeight || VIDEO_HEIGHT;
  if (canvas.width !== displayWidth || canvas.height !== displayHeight) {
    canvas.width = displayWidth;
    canvas.height = displayHeight;
  }

  context.drawImage(frame, 0, 0, canvas.width, canvas.height);
  state.paintedFrames += 1;
  scheduleMetricsRender();
}

function decodeVideoObject(object: ReturnType<typeof decodeMoqcastObjectHeader>) {
  if (object.payloadKind !== "encoded_video_chunk") {
    return;
  }
  if (object.priority === "video_keyframe") {
    state.waitingForKeyframe = false;
  }
  if (state.waitingForKeyframe) {
    return;
  }

  try {
    const decoder = ensureVideoDecoder();
    decoder.decode(
      new EncodedVideoChunk({
        type: object.priority === "video_keyframe" ? "key" : "delta",
        timestamp: object.sequence * (object.durationUs ?? 33333),
        duration: object.durationUs,
        data: object.payload,
      }),
    );
  } catch (error) {
    state.decodeErrors += 1;
    state.waitingForKeyframe = true;
    log(`视频 object 解码失败：${String(error)}`);
  }
}

function appendBytes(left: Uint8Array, right: Uint8Array<ArrayBufferLike>): Uint8Array {
  if (left.byteLength === 0) {
    return new Uint8Array(right);
  }
  const output = new Uint8Array(left.byteLength + right.byteLength);
  output.set(left, 0);
  output.set(right, left.byteLength);
  return output;
}

async function stopMediaPipeline(stopTracks: boolean) {
  state.clientState = "closed";

  try {
    await state.videoFrameReader?.cancel();
  } catch {
    // Reader may already be closed by the track processor.
  }
  state.videoFrameReader = undefined;
  state.videoTrackProcessor = undefined;

  try {
    await state.videoEncoder?.flush();
  } catch {
    // Realtime encoders often reject flush while being closed.
  }
  try {
    state.videoEncoder?.close();
  } catch {
    // Encoder may already be closed.
  }
  state.videoEncoder = undefined;

  try {
    state.videoDecoder?.close();
  } catch {
    // Decoder may already be closed.
  }
  state.videoDecoder = undefined;

  try {
    await state.mediaWriter?.close();
  } catch {
    // Closing an errored writer can reject.
  }
  try {
    state.mediaWriter?.releaseLock();
  } catch {
    // Writer may already be released.
  }
  state.mediaWriter = undefined;
  state.mediaTransport?.close({ closeCode: 0, reason: "client stop" });
  state.mediaTransport = undefined;

  state.socket?.close();
  state.socket = undefined;

  if (stopTracks) {
    state.localStream?.getTracks().forEach((track) => track.stop());
    state.localStream = undefined;
    const preview = document.querySelector<HTMLVideoElement>("#localPreview");
    if (preview) {
      preview.srcObject = null;
    }
  }

  latestRemoteFrame?.close();
  latestRemoteFrame = undefined;
  state.pendingObjects = 0;
  state.receiveBufferedBytes = 0;
  state.waitingForKeyframe = true;
  log(stopTracks ? "已停止发布/观看并释放设备。" : "已停止发布/观看。");
  state.clientState = stopTracks ? "idle" : "closed";
  render();
}

async function sendObject(object: Uint8Array) {
  const writer = state.mediaWriter;
  if (!writer) {
    return;
  }
  if (state.pendingObjects >= MAX_PENDING_OBJECTS) {
    state.droppedObjects += 1;
    return;
  }

  state.pendingObjects += 1;
  const frame = encodeStreamFrame(object);
  try {
    await writer.write(frame);
    state.sentObjects += 1;
    state.sentBytes += frame.byteLength;
  } catch (error) {
    state.mediaWriter = undefined;
    try {
      writer.releaseLock();
    } catch {
      // The writer may already be released or errored.
    }
    log(`媒体 object 发送失败：${String(error)}`);
  } finally {
    state.pendingObjects -= 1;
    scheduleMetricsRender();
  }
}

async function startVideoEncoder() {
  const videoTrack = state.localStream?.getVideoTracks()[0];
  if (!videoTrack) {
    throw new Error("missing local video track");
  }
  if (!("VideoEncoder" in window) || !("MediaStreamTrackProcessor" in window)) {
    throw new Error("当前浏览器缺少 WebCodecs 或 MediaStreamTrackProcessor");
  }

  state.videoEncoder?.close();
  const processor = new MediaStreamTrackProcessor<VideoFrame>({ track: videoTrack });
  state.videoTrackProcessor = processor;

  let groupId = 0n;
  let objectId = 0n;
  let sequence = 0n;
  let lastKeyframeAt = 0;

  const encoder = new VideoEncoder({
    output: (chunk) => {
      const payload = new Uint8Array(chunk.byteLength);
      chunk.copyTo(payload);

      if (chunk.type === "key") {
        groupId += 1n;
        objectId = 0n;
      }

      const object = encodeMoqcastObject(
        {
          track: "camera/main/video",
          groupId,
          objectId,
          sequence,
          timestampUs: BigInt(wallClockTimestampUs()),
          durationUs: chunk.duration === null ? undefined : BigInt(chunk.duration),
          priority: chunk.type === "key" ? "video_keyframe" : "video_delta",
          payloadKind: "encoded_video_chunk",
        },
        payload,
      );

      objectId += 1n;
      sequence += 1n;
      state.encodedVideoObjects += 1;
      state.encodedVideoBytes += object.byteLength;
      state.lastEncodedObjectBytes = object.byteLength;
      void sendObject(object);
      scheduleMetricsRender();
    },
    error: (error) => {
      log(`VideoEncoder 错误：${error.message}`);
    },
  });

  encoder.configure({
    codec: VIDEO_CODEC,
    width: VIDEO_WIDTH,
    height: VIDEO_HEIGHT,
    bitrate: 1_500_000,
    framerate: 30,
    latencyMode: "realtime",
  });
  state.videoEncoder = encoder;

  const reader = processor.readable.getReader();
  state.videoFrameReader = reader;
  const pump = async () => {
    while (state.clientState === "publishing") {
      const { done, value } = await reader.read();
      if (done) break;
      const now = performance.now();
      const shouldKeyframe = now - lastKeyframeAt >= KEYFRAME_INTERVAL_MS;
      encoder.encode(value, { keyFrame: shouldKeyframe });
      if (shouldKeyframe) {
        lastKeyframeAt = now;
      }
      value.close();
    }
    if (state.videoFrameReader === reader) {
      state.videoFrameReader = undefined;
    }
    reader.releaseLock();
  };
  void pump().catch((error) => log(`视频编码循环退出：${String(error)}`));
  log("WebCodecs 视频编码已启动，当前先编码并打包为 MoqCast object。");
}

async function publish() {
  try {
    if (state.clientState === "publishing" || state.clientState === "subscribing") {
      await stopMediaPipeline(false);
    }
    if (!state.localStream) {
      await startPreview();
    }

    await createSession("publisher");
    state.clientState = "connecting_media";
    await connectPublisherTransport();
    state.clientState = "publishing";
    await startVideoEncoder();
    log("开始编码并通过 WebTransport 发送 MoqCast object。");
    render();
  } catch (error) {
    state.clientState = "failed";
    log(`发布启动失败：${String(error)}`);
    render();
    throw error;
  }
}

async function subscribe() {
  try {
    if (state.clientState === "publishing" || state.clientState === "subscribing") {
      await stopMediaPipeline(false);
    }
    resetReceiveMetrics();
    await createSession("subscriber");
    state.clientState = "connecting_media";
    state.subscribeStartedAt = performance.now();
    state.firstFrameMs = undefined;
    state.waitingForKeyframe = true;
    await connectSubscriberTransport();
    state.clientState = "subscribing";
    log("开始通过 WebTransport 接收 Relay 下发的 MoqCast object。");
    render();
  } catch (error) {
    state.clientState = "failed";
    log(`观看启动失败：${String(error)}`);
    render();
    throw error;
  }
}

function render() {
  const app = document.querySelector<HTMLDivElement>("#app");
  if (!app) return;

  if (!hasRenderedShell) {
    app.innerHTML = `
    <section class="shell">
      <header>
        <div>
          <p class="eyebrow">MoqCast Web MVP</p>
          <h1>Media over QUIC 发布与观看 Demo</h1>
        </div>
        <span id="clientStatus" class="status"></span>
      </header>

      <section class="stage">
        <div class="video-pane">
          <span>本地预览</span>
          <video id="localPreview" autoplay playsinline muted></video>
        </div>
        <div class="video-pane">
          <span>远端观看</span>
          <canvas id="remoteCanvas" width="${VIDEO_WIDTH}" height="${VIDEO_HEIGHT}" aria-label="远端视频画面"></canvas>
        </div>
        <aside>
          <button id="preview">预览设备</button>
          <button id="publish">开始发布</button>
          <button id="subscribe">开始观看</button>
          <button id="stop">停止媒体</button>
          <button id="release">释放设备</button>
          <label class="field">
            <span>观看 Track</span>
            <select id="trackSelect"></select>
          </label>
          <dl>
            <div><dt>目标</dt><dd>Chrome-first, 720p/30fps</dd></div>
            <div><dt>媒体</dt><dd>WebTransport + WebCodecs + MOQT</dd></div>
            <div><dt>对象</dt><dd>encoded frame per object</dd></div>
            <div><dt>信令</dt><dd id="sessionId">未连接</dd></div>
            <div><dt>Track Catalog</dt><dd id="trackCatalog">等待发布</dd></div>
          </dl>
        </aside>
      </section>

      <section class="metrics">
        <div><span>首帧</span><strong id="firstFrameMs">-- ms</strong></div>
        <div><span>估算延迟</span><strong id="latencyMs">-- ms</strong></div>
        <div><span>编码 FPS</span><strong id="encodeFps">0.0</strong></div>
        <div><span>绘制 FPS</span><strong id="paintFps">0.0</strong></div>
        <div><span>发送码率</span><strong id="sendKbps">0 kbps</strong></div>
        <div><span>接收码率</span><strong id="receiveKbps">0 kbps</strong></div>
        <div><span>视频对象</span><strong id="encodedVideoObjects">0</strong></div>
        <div><span>发送对象</span><strong id="sentObjects">0</strong></div>
        <div><span>发送字节</span><strong id="sentBytes">0 KB</strong></div>
        <div><span>接收对象</span><strong id="receivedObjects">0</strong></div>
        <div><span>接收字节</span><strong id="receivedBytes">0 KB</strong></div>
        <div><span>接收缓冲</span><strong id="receiveBufferedBytes">0 B</strong></div>
        <div><span>最近 Track</span><strong id="lastReceivedTrack">--</strong></div>
        <div><span>解码帧</span><strong id="decodedFrames">0</strong></div>
        <div><span>解码 FPS</span><strong id="decodeFps">0.0</strong></div>
        <div><span>绘制帧</span><strong id="paintedFrames">0</strong></div>
        <div><span>解码错误</span><strong id="decodeErrors">0</strong></div>
        <div><span>待发送</span><strong id="pendingObjects">0</strong></div>
        <div><span>丢弃对象</span><strong id="droppedObjects">0</strong></div>
      </section>

      <section class="relay-panel">
        <div class="relay-heading">
          <h2>Relay Stats</h2>
          <span id="relayStatsStatus">等待统计</span>
        </div>
        <div class="relay-grid">
          <div><span>活跃发布者</span><strong id="relayActivePublishers">0</strong></div>
          <div><span>活跃观看者</span><strong id="relayActiveSubscribers">0</strong></div>
          <div><span>Ingest 对象</span><strong id="relayIngestedObjects">0</strong></div>
          <div><span>Ingest 字节</span><strong id="relayIngestedBytes">0 KB</strong></div>
          <div><span>Fanout 对象</span><strong id="relayFanoutObjects">0</strong></div>
          <div><span>Fanout 字节</span><strong id="relayFanoutBytes">0 KB</strong></div>
          <div><span>Replay 对象</span><strong id="relayReplayObjects">0</strong></div>
          <div><span>Replay 缓存</span><strong id="relayReplayGroups">0 groups</strong></div>
          <div><span>断开的观看者</span><strong id="relayDroppedSubscribers">0</strong></div>
        </div>
      </section>

      <section id="logs" class="logs"></section>
    </section>
  `;
    hasRenderedShell = true;

    document.querySelector("#preview")?.addEventListener("click", () => {
      startPreview().catch((error) => log(`设备预览失败：${String(error)}`));
    });
    document.querySelector("#publish")?.addEventListener("click", () => {
      publish().catch((error) => log(`发布失败：${String(error)}`));
    });
    document.querySelector("#subscribe")?.addEventListener("click", () => {
      subscribe().catch((error) => log(`观看失败：${String(error)}`));
    });
    document.querySelector("#stop")?.addEventListener("click", () => {
      stopMediaPipeline(false).catch((error) => log(`停止失败：${String(error)}`));
    });
    document.querySelector("#release")?.addEventListener("click", () => {
      stopMediaPipeline(true).catch((error) => log(`释放设备失败：${String(error)}`));
    });
    document.querySelector("#trackSelect")?.addEventListener("change", (event) => {
      const select = event.currentTarget as HTMLSelectElement;
      state.selectedTrack = select.value;
      log(`已选择观看 Track：${state.selectedTrack}`);
      render();
    });
  }

  const preview = document.querySelector<HTMLVideoElement>("#localPreview");
  if (preview && state.localStream && preview.srcObject !== state.localStream) {
    preview.srcObject = state.localStream;
  }

  updateText("#clientStatus", state.clientState);
  updateText("#sessionId", state.session?.session_id ?? "未连接");
  updateText("#trackCatalog", trackCatalogText());
  updateTrackSelect();
  updateButtonState();
  updateMetrics();
  updateRelayStats();
  const logs = document.querySelector<HTMLElement>("#logs");
  if (logs) {
    logs.innerHTML =
      state.logs.map((item) => `<p>${escapeHtml(item)}</p>`).join("") || "<p>等待操作...</p>";
  }
}

function updateButtonState() {
  const busy = state.clientState === "signaling" || state.clientState === "connecting_media";
  const active = state.clientState === "publishing" || state.clientState === "subscribing";
  setButtonDisabled("#preview", busy || active);
  setButtonDisabled("#publish", busy || state.clientState === "publishing");
  setButtonDisabled("#subscribe", busy || state.clientState === "subscribing");
  setButtonDisabled("#stop", !active);
  setButtonDisabled("#release", busy);
}

function updateTrackSelect() {
  const select = document.querySelector<HTMLSelectElement>("#trackSelect");
  if (!select) {
    return;
  }
  const tracks = state.availableTracks.length
    ? state.availableTracks
    : [
        {
          namespace: { tenant_id: "demo", room_id: "live_123", publisher_id: "web_publisher" },
          track: state.selectedTrack,
          kind: "video" as const,
          codec: VIDEO_CODEC,
        },
      ];
  const nextHtml = tracks
    .map(
      (track) =>
        `<option value="${escapeHtml(track.track)}">${escapeHtml(track.track)} (${escapeHtml(track.codec)})</option>`,
    )
    .join("");
  if (select.innerHTML !== nextHtml) {
    select.innerHTML = nextHtml;
  }
  if (select.value !== state.selectedTrack) {
    select.value = state.selectedTrack;
  }
}

function trackCatalogText() {
  if (!state.availableTracks.length) {
    return "等待发布";
  }
  return `${state.availableTracks.length} 个可观看 track`;
}

function setButtonDisabled(selector: string, disabled: boolean) {
  const button = document.querySelector<HTMLButtonElement>(selector);
  if (button) {
    button.disabled = disabled;
  }
}

function scheduleMetricsRender() {
  if (metricsRenderPending) {
    return;
  }
  metricsRenderPending = true;
  window.setTimeout(() => {
    metricsRenderPending = false;
    updateMetrics();
  }, 250);
}

function updateMetrics() {
  updateDerivedMetrics();
  updateText("#encodedVideoObjects", String(state.encodedVideoObjects));
  updateText("#sentObjects", String(state.sentObjects));
  updateText("#sentBytes", `${Math.round(state.sentBytes / 1024)} KB`);
  updateText("#receivedObjects", String(state.receivedObjects));
  updateText("#receivedBytes", `${Math.round(state.receivedBytes / 1024)} KB`);
  updateText("#receiveBufferedBytes", `${state.receiveBufferedBytes} B`);
  updateText("#lastReceivedTrack", state.lastReceivedTrack ?? "--");
  updateText("#decodedFrames", String(state.decodedFrames));
  updateText("#paintedFrames", String(state.paintedFrames));
  updateText("#decodeErrors", String(state.decodeErrors));
  updateText("#firstFrameMs", state.firstFrameMs === undefined ? "-- ms" : `${state.firstFrameMs} ms`);
  updateText("#latencyMs", state.lastLatencyMs === undefined ? "-- ms" : `${state.lastLatencyMs} ms`);
  updateText("#encodeFps", state.derived.encodeFps.toFixed(1));
  updateText("#decodeFps", state.derived.decodeFps.toFixed(1));
  updateText("#paintFps", state.derived.paintFps.toFixed(1));
  updateText("#sendKbps", `${formatMetric(state.derived.sendKbps)} kbps`);
  updateText("#receiveKbps", `${formatMetric(state.derived.receiveKbps)} kbps`);
  updateText("#pendingObjects", String(state.pendingObjects));
  updateText("#droppedObjects", String(state.droppedObjects));
}

function updateRelayStats() {
  const stats = state.relayStats;
  if (!stats) {
    updateText("#relayStatsStatus", state.relayStatsError ? "统计不可用" : "等待统计");
    return;
  }

  updateText("#relayStatsStatus", "已连接");
  updateText("#relayActivePublishers", String(stats.active_publishers));
  updateText("#relayActiveSubscribers", String(stats.active_subscribers));
  updateText("#relayIngestedObjects", String(stats.ingested_objects));
  updateText("#relayIngestedBytes", formatBytes(stats.ingested_bytes));
  updateText("#relayFanoutObjects", String(stats.fanout_objects));
  updateText("#relayFanoutBytes", formatBytes(stats.fanout_bytes));
  updateText("#relayReplayObjects", String(stats.replay_objects));
  updateText("#relayReplayGroups", replayGroupText(stats));
  updateText("#relayDroppedSubscribers", String(stats.dropped_subscribers));
}

function updateText(selector: string, value: string) {
  const element = document.querySelector<HTMLElement>(selector);
  if (element && element.textContent !== value) {
    element.textContent = value;
  }
}

function formatMetric(value: number) {
  if (!Number.isFinite(value)) {
    return "0";
  }
  if (value >= 100) {
    return value.toFixed(0);
  }
  return value.toFixed(1);
}

function formatBytes(value: number) {
  if (value >= 1024 * 1024) {
    return `${(value / 1024 / 1024).toFixed(1)} MB`;
  }
  return `${Math.round(value / 1024)} KB`;
}

function replayGroupText(stats: RelayStatsResponse) {
  const objects = stats.replay_groups.reduce((sum, group) => sum + group.objects, 0);
  const bytes = stats.replay_groups.reduce((sum, group) => sum + group.payload_bytes, 0);
  return `${stats.replay_groups.length} groups / ${objects} objects / ${formatBytes(bytes)}`;
}

function escapeHtml(value: string) {
  return value
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#039;");
}

render();
void fetchRelayStats();
window.setInterval(() => {
  void fetchRelayStats();
}, 1000);
