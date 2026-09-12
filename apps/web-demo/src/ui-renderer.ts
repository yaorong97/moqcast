import type {
  BrowserConnectionInfo,
  RelayStatsResponse,
  TrackCatalogEntry,
  WebTransportStatsSnapshot,
} from "@moqcast/web-sdk";
import {
  connectionNamespace,
  type ConnectionConfig,
} from "./client-config";
import { formatLogEntry, type ClientLogEntry } from "./client-logs";
import {
  VIDEO_CODEC,
  VIDEO_HEIGHT,
  VIDEO_WIDTH,
  type VideoDeltaTransportMode,
  type VideoProfile,
} from "./video-profiles";
import { escapeHtml, formatBytes, formatMetric, formatOptionalNumber } from "./display-format";
import type { ClientState } from "./client-state";
import type { DerivedMetrics, MetricsSample } from "./metrics";
import type { CongestionState, DropReason } from "./publisher-send-controller";

type NetworkProbeSnapshot = {
  at: number;
  signalingHealthMs?: number;
  browser?: BrowserConnectionInfo;
};

export type UiRenderState = {
  clientState: ClientState;
  sessionRole?: "publisher" | "subscriber";
  localStream?: MediaStream;
  session?: { session_id: string };
  audioContext?: { sampleRate: number };
  audioJitterState: "initializing" | "active" | "fallback" | "unsupported";
  audioJitterStats: {
    queuedFrames: number;
    renderedFrames: number;
    underflowFrames: number;
    droppedFrames: number;
  };
  audioContextState: AudioContextState | "none";
  activeAudioSources: { size: number };
  mediaTransportStats?: WebTransportStatsSnapshot;
  networkProbe?: NetworkProbeSnapshot;
  receivedObjects: number;
  receivedBytes: number;
  receiveBufferedBytes: number;
  decodedFrames: number;
  paintedFrames: number;
  decodeErrors: number;
  audioDecodeErrors: number;
  firstFrameMs?: number;
  lastLatencyMs?: number;
  lastDecodeLatencyMs?: number;
  lastPaintLatencyMs?: number;
  avSyncSkewMs?: number;
  avSyncCorrections: number;
  encodedVideoObjects: number;
  encodedAudioObjects: number;
  encodedAudioBytes: number;
  receivedAudioObjects: number;
  receivedAudioBytes: number;
  decodedAudioFrames: number;
  playedAudioFrames: number;
  lastAudioConfig?: string;
  sentObjects: number;
  sentBytes: number;
  droppedObjects: number;
  droppedVideoDeltaObjects: number;
  dropReasons: Record<DropReason, number>;
  pendingObjects: number;
  pendingBytes: number;
  maxPendingObjects: number;
  lastWriteMs?: number;
  writeP50Ms: number;
  writeP95Ms: number;
  maxWriteMs: number;
  congestionState: CongestionState;
  congestionStateSince: number;
  congestionCandidateState?: CongestionState;
  videoProfile: string;
  videoProfileSince: number;
  videoDeltaTransportMode: VideoDeltaTransportMode;
  datagramPreferredObjects: number;
  datagramFallbackObjects: number;
  streamSentObjects: number;
  lastObjectAgeMs?: number;
  maxObjectAgeMs: number;
  keyframeRequestsSent: number;
  keyframeRequestsReceived: number;
  qoeReportsSent: number;
  qoeReportsReceived: number;
  qoeAdaptationRequestsReceived: number;
  remoteCongestionState?: CongestionState;
  remoteCongestionReason?: string;
  remoteCongestionSource?: string;
  metricsSample: MetricsSample;
  derived: DerivedMetrics;
  logs: ClientLogEntry[];
  availableTracks: TrackCatalogEntry[];
  selectedTrack: string;
  selectedTrackPublisherId?: string;
  relayStats?: RelayStatsResponse;
  relayStatsError?: string;
  lastReceivedTrack?: string;
};

type UiRendererOptions = {
  state: () => UiRenderState;
  config: () => ConnectionConfig;
  currentVideoProfile: () => VideoProfile;
  congestionLabel: (value: CongestionState) => string;
  transportModeLabel: (value: VideoDeltaTransportMode) => string;
  saveConnectionConfig: () => void;
  updateDerivedMetrics: () => void;
  startPreview: () => Promise<void>;
  publish: () => Promise<void>;
  subscribe: () => Promise<void>;
  stopMediaPipeline: (releaseDevices: boolean) => Promise<void>;
  releaseLocalStream: () => void;
  updatePublishSource: (source: ConnectionConfig["publishSource"]) => void;
  clearLogs: () => void;
  exportLogs: () => void;
  log: (message: string) => void;
  isIdleForDeviceRelease: () => boolean;
};

export class UiRenderer {
  private hasRenderedShell = false;
  private metricsRenderPending = false;

  constructor(private readonly options: UiRendererOptions) {}

  render() {
    const app = document.querySelector<HTMLDivElement>("#app");
    if (!app) return;

    if (!this.hasRenderedShell) {
      app.innerHTML = this.shellHtml();
      this.hasRenderedShell = true;
      this.bindEvents();
    }

    const state = this.options.state();
    const preview = document.querySelector<HTMLVideoElement>("#localPreview");
    if (preview && state.localStream && preview.srcObject !== state.localStream) {
      preview.srcObject = state.localStream;
    }

    this.updateText("#clientStatus", state.clientState);
    this.updateText("#sessionId", state.session?.session_id ?? "未连接");
    this.updateText(
      "#videoProfileSummary",
      `${this.options.transportModeLabel(state.videoDeltaTransportMode)}, ${this.options.currentVideoProfile().label}`,
    );
    this.updateText("#trackCatalog", this.trackCatalogText());
    this.updateText("#watchTrackLabel", state.selectedTrack);
    this.updateTrackSelect();
    this.updateConnectionConfigForm();
    this.updateButtonState();
    this.updateMetrics();
    this.updateRelayStats();
    this.updateLogs();
  }

  scheduleMetricsRender() {
    if (this.metricsRenderPending) {
      return;
    }
    this.metricsRenderPending = true;
    window.setTimeout(() => {
      this.metricsRenderPending = false;
      this.updateMetrics();
    }, 250);
  }

  updateMetrics() {
    this.options.updateDerivedMetrics();
    const state = this.options.state();
    this.updateText("#signalHealthMs", formatOptionalNumber(state.networkProbe?.signalingHealthMs, " ms"));
    this.updateText("#browserNetworkType", state.networkProbe?.browser?.effectiveType ?? "--");
    this.updateText("#browserNetworkRtt", formatOptionalNumber(state.networkProbe?.browser?.rttMs, " ms"));
    this.updateText(
      "#browserNetworkDownlink",
      state.networkProbe?.browser?.downlinkMbps === undefined
        ? "-- Mbps"
        : `${state.networkProbe.browser.downlinkMbps.toFixed(1)} Mbps`,
    );
    this.updateText(
      "#browserNetworkSaveData",
      state.networkProbe?.browser?.saveData === undefined ? "--" : String(state.networkProbe.browser.saveData),
    );
    this.updateText("#mediaTransportRtt", formatOptionalNumber(state.mediaTransportStats?.rttMs, " ms"));
    this.updateText("#mediaTransportSmoothedRtt", formatOptionalNumber(state.mediaTransportStats?.smoothedRttMs, " ms"));
    this.updateText("#mediaTransportMinRtt", formatOptionalNumber(state.mediaTransportStats?.minRttMs, " ms"));
    this.updateText(
      "#mediaTransportSendRate",
      state.mediaTransportStats?.estimatedSendRateKbps === undefined
        ? "-- kbps"
        : `${state.mediaTransportStats.estimatedSendRateKbps.toFixed(1)} kbps`,
    );
    this.updateText(
      "#mediaTransportDatagrams",
      `${state.mediaTransportStats?.datagramsSent ?? "--"} / ${state.mediaTransportStats?.datagramsReceived ?? "--"}`,
    );
    this.updateText(
      "#mediaTransportLoss",
      state.mediaTransportStats?.packetsLost === undefined ? "--" : `${state.mediaTransportStats.packetsLost} packets`,
    );
    this.updateText("#encodedVideoObjects", String(state.encodedVideoObjects));
    this.updateText("#encodedAudioObjects", String(state.encodedAudioObjects));
    this.updateText("#sentObjects", String(state.sentObjects));
    this.updateText("#sentBytes", `${Math.round(state.sentBytes / 1024)} KB`);
    this.updateText("#receivedObjects", String(state.receivedObjects));
    this.updateText("#receivedBytes", `${Math.round(state.receivedBytes / 1024)} KB`);
    this.updateText("#receiveBufferedBytes", `${state.receiveBufferedBytes} B`);
    this.updateText("#lastReceivedTrack", state.lastReceivedTrack ?? "--");
    this.updateText("#decodedFrames", String(state.decodedFrames));
    this.updateText("#paintedFrames", String(state.paintedFrames));
    this.updateText("#decodeErrors", String(state.decodeErrors));
    this.updateText("#receivedAudioObjects", String(state.receivedAudioObjects));
    this.updateText("#receivedAudioBytes", formatBytes(state.receivedAudioBytes));
    this.updateText("#decodedAudioFrames", String(state.decodedAudioFrames));
    this.updateText("#playedAudioFrames", String(state.playedAudioFrames));
    this.updateText("#audioContextState", state.audioContextState);
    this.updateText("#lastAudioConfig", state.lastAudioConfig ?? "--");
    const audioQueueMs = state.audioContext
      ? Math.round((state.audioJitterStats.queuedFrames / state.audioContext.sampleRate) * 1000)
      : 0;
    this.updateText(
      "#activeAudioSources",
      state.audioJitterState === "active" ? `${audioQueueMs} ms` : String(state.activeAudioSources.size),
    );
    this.updateText("#audioJitterState", state.audioJitterState);
    this.updateText("#audioJitterQueue", `${audioQueueMs} ms`);
    this.updateText("#audioJitterUnderflows", String(state.audioJitterStats.underflowFrames));
    this.updateText("#audioJitterDropped", String(state.audioJitterStats.droppedFrames));
    this.updateText("#audioDecodeErrors", String(state.audioDecodeErrors));
    this.updateText("#firstFrameMs", state.firstFrameMs === undefined ? "-- ms" : `${state.firstFrameMs} ms`);
    this.updateText("#latencyMs", state.lastLatencyMs === undefined ? "-- ms" : `${state.lastLatencyMs} ms`);
    this.updateText("#decodeLatencyMs", state.lastDecodeLatencyMs === undefined ? "-- ms" : `${state.lastDecodeLatencyMs} ms`);
    this.updateText("#paintLatencyMs", state.lastPaintLatencyMs === undefined ? "-- ms" : `${state.lastPaintLatencyMs} ms`);
    this.updateText("#avSyncSkewMs", state.avSyncSkewMs === undefined ? "-- ms" : `${Math.round(state.avSyncSkewMs)} ms`);
    this.updateText("#avSyncCorrections", String(state.avSyncCorrections));
    this.updateText("#videoProfile", this.options.currentVideoProfile().label);
    this.updateText("#videoProfileAge", `${((performance.now() - state.videoProfileSince) / 1000).toFixed(1)}s`);
    this.updateText("#videoDeltaTransportModeMetric", this.options.transportModeLabel(state.videoDeltaTransportMode));
    this.updateText("#datagramPreferredObjects", String(state.datagramPreferredObjects));
    this.updateText("#datagramFallbackObjects", String(state.datagramFallbackObjects));
    this.updateText("#streamSentObjects", String(state.streamSentObjects));
    this.updateText("#encodeFps", state.derived.encodeFps.toFixed(1));
    this.updateText("#decodeFps", state.derived.decodeFps.toFixed(1));
    this.updateText("#paintFps", state.derived.paintFps.toFixed(1));
    this.updateText("#sendKbps", `${formatMetric(state.derived.sendKbps)} kbps`);
    this.updateText("#receiveKbps", `${formatMetric(state.derived.receiveKbps)} kbps`);
    this.updateText("#pendingObjects", String(state.pendingObjects));
    this.updateText("#pendingBytes", formatBytes(state.pendingBytes));
    this.updateText("#maxPendingObjects", String(state.maxPendingObjects));
    this.updateText("#lastWriteMs", state.lastWriteMs === undefined ? "-- ms" : `${state.lastWriteMs.toFixed(1)} ms`);
    this.updateText("#writeP50Ms", `${state.writeP50Ms.toFixed(1)} ms`);
    this.updateText("#writeP95Ms", `${state.writeP95Ms.toFixed(1)} ms`);
    this.updateText("#maxWriteMs", `${state.maxWriteMs.toFixed(1)} ms`);
    this.updateText("#lastObjectAgeMs", state.lastObjectAgeMs === undefined ? "-- ms" : `${state.lastObjectAgeMs.toFixed(1)} ms`);
    this.updateText("#maxObjectAgeMs", `${state.maxObjectAgeMs.toFixed(1)} ms`);
    this.updateText("#congestionState", this.options.congestionLabel(state.congestionState));
    this.updateText(
      "#congestionCandidateState",
      state.congestionCandidateState ? this.options.congestionLabel(state.congestionCandidateState) : "--",
    );
    this.updateText("#congestionStateAge", `${((performance.now() - state.congestionStateSince) / 1000).toFixed(1)}s`);
    this.updateText("#droppedObjects", String(state.droppedObjects));
    this.updateText("#droppedVideoDeltaObjects", String(state.droppedVideoDeltaObjects));
    this.updateText("#dropReasons", this.dropReasonText());
    this.updateText("#keyframeRequestsSent", String(state.keyframeRequestsSent));
    this.updateText("#keyframeRequestsReceived", String(state.keyframeRequestsReceived));
    this.updateText("#qoeReportsSent", String(state.qoeReportsSent));
    this.updateText("#qoeReportsReceived", String(state.qoeReportsReceived));
    this.updateText("#qoeAdaptationRequestsReceived", String(state.qoeAdaptationRequestsReceived));
    this.updateText(
      "#remoteCongestion",
      state.remoteCongestionState
        ? `${this.options.congestionLabel(state.remoteCongestionState)} / ${state.remoteCongestionSource ?? "--"} / ${state.remoteCongestionReason ?? "--"}`
        : "--",
    );
  }

  updateRelayStats() {
    const state = this.options.state();
    const stats = state.relayStats;
    if (!stats) {
      this.updateText(
        "#relayStatsStatus",
        this.options.config().relayStatsUrl ? (state.relayStatsError ? "统计不可用" : "等待统计") : "未配置",
      );
      return;
    }

    this.updateText("#relayStatsStatus", "已连接");
    this.updateText("#relayActivePublishers", String(stats.active_publishers));
    this.updateText("#relayActiveSubscribers", String(stats.active_subscribers));
    this.updateText("#relayIngestedObjects", String(stats.ingested_objects));
    this.updateText("#relayIngestedBytes", formatBytes(stats.ingested_bytes));
    this.updateText("#relayFanoutObjects", String(stats.fanout_objects));
    this.updateText("#relayFanoutBytes", formatBytes(stats.fanout_bytes));
    this.updateText("#relayReplayObjects", String(stats.replay_objects));
    this.updateText("#relayReplayGroups", this.replayGroupText(stats));
    this.updateText("#relayDroppedSubscribers", String(stats.dropped_subscribers));
    this.updateText("#relayQueuedFanoutObjects", String(stats.queued_fanout_objects ?? 0));
    this.updateText("#relayQueueDroppedDelta", String(stats.subscriber_queue_dropped_delta ?? 0));
    this.updateText("#relayQueueDroppedNonDelta", String(stats.subscriber_queue_dropped_non_delta ?? 0));
    this.updateText("#relaySlowSubscribers", String(stats.slow_subscribers ?? 0));
    this.updateText("#relaySlowSubscriberDisconnects", String(stats.slow_subscriber_disconnects ?? 0));
    this.updateText(
      "#relayDatagramIngest",
      `${stats.ingested_datagram_objects ?? 0} / ${formatBytes(stats.ingested_datagram_bytes ?? 0)}`,
    );
    this.updateText("#relayDatagramFanout", String(stats.fanout_datagram_objects ?? 0));
    this.updateText("#relayDatagramFailures", String(stats.fanout_datagram_send_failures ?? 0));
    this.updateText("#relayStreamFanout", String(stats.fanout_stream_objects ?? 0));
    this.updateHtml("#relayTrackStats", this.relayTrackStatsHtml(stats));
    this.updateHtml("#relaySubscriberStats", this.relaySubscriberStatsHtml(stats));
  }

  private shellHtml() {
    const state = this.options.state();
    return `
    <section class="shell">
      <header>
        <div>
          <p class="eyebrow">MoqCast Web MVP</p>
          <h1>Media over QUIC 发布与观看 Demo</h1>
        </div>
        <span id="clientStatus" class="status"></span>
      </header>

      <section class="stage">
        <div class="remote-pane video-pane">
          <div class="pane-heading"><span>远端观看</span><span id="watchTrackLabel">${escapeHtml(state.selectedTrack)}</span></div>
          <canvas id="remoteCanvas" width="${VIDEO_WIDTH}" height="${VIDEO_HEIGHT}" aria-label="远端视频画面"></canvas>
          <div class="local-preview video-pane">
            <span>本地预览</span>
            <video id="localPreview" autoplay playsinline muted></video>
          </div>
        </div>
        <aside class="control-panel">
          <label class="field">
            <span>发布源</span>
            <select id="publishSource">
              <option value="camera">摄像头</option>
              <option value="screen">共享屏幕</option>
            </select>
          </label>
          <div class="controls">
            <button id="preview">预览设备</button>
            <button id="publish">开始发布</button>
            <button id="subscribe">开始观看</button>
            <button id="stop">停止媒体</button>
            <button id="release">释放设备</button>
          </div>
          <label class="field">
            <span>观看 Track</span>
            <select id="trackSelect"></select>
          </label>
          <dl>
            <div><dt>目标</dt><dd id="videoProfileSummary">${this.options.transportModeLabel(state.videoDeltaTransportMode)}, ${this.options.currentVideoProfile().label}</dd></div>
            <div><dt>媒体</dt><dd>WebTransport + WebCodecs + MOQT</dd></div>
            <div><dt>对象</dt><dd>encoded frame per object</dd></div>
            <div><dt>信令</dt><dd id="sessionId">未连接</dd></div>
            <div><dt>Track Catalog</dt><dd id="trackCatalog">等待发布</dd></div>
          </dl>
        </aside>
      </section>

      <section class="config-panel">
        <div class="panel-heading">
          <div><h2>推流 / 拉流配置</h2><p>修改后保存；正在进行的会话需停止后重新发起。</p></div>
          <button id="saveConfig" type="button">保存配置</button>
        </div>
        <div class="config-grid">
          <label class="field"><span>信令 HTTP 地址</span><input id="signalingBaseUrl" type="url" required></label>
          <label class="field"><span>信令 WebSocket 地址</span><input id="signalingWsUrl" type="url" required></label>
          <label class="field"><span>Relay Stats 地址（本地可选）</span><input id="relayStatsUrl" type="url"></label>
          <label class="field"><span>租户 ID</span><input id="tenantId" type="text" required></label>
          <label class="field"><span>房间 ID</span><input id="roomId" type="text" required></label>
          <label class="field"><span>发布者 ID</span><input id="userId" type="text" required></label>
          <label class="field"><span>拉流目标发布者 ID</span><input id="targetPublisherId" type="text" required></label>
          <label class="field">
            <span>视频 Delta 传输</span>
            <select id="videoDeltaTransportMode">
              <option value="stream_first">Stream-first</option>
              <option value="datagram_first">Datagram-first 实验</option>
            </select>
          </label>
          <label class="field"><span>视频分辨率宽度</span><input id="videoWidth" type="number" min="160" max="3840" step="2" required></label>
          <label class="field"><span>视频分辨率高度</span><input id="videoHeight" type="number" min="120" max="2160" step="2" required></label>
          <label class="field"><span>视频帧率</span><input id="videoFps" type="number" min="1" max="60" step="1" required></label>
          <label class="field"><span>视频码率 (kbps)</span><input id="videoBitrateKbps" type="number" min="100" max="20000" step="50" required></label>
        </div>
      </section>

      <details class="advanced-options">
        <summary>高级选项 <span>统计信息、Relay 状态与运行日志</span></summary>
        <div class="advanced-content">
      <section class="metrics">
        <div><span>信令 RTT</span><strong id="signalHealthMs">-- ms</strong></div>
        <div><span>浏览器网络</span><strong id="browserNetworkType">--</strong></div>
        <div><span>浏览器 RTT</span><strong id="browserNetworkRtt">-- ms</strong></div>
        <div><span>浏览器下行</span><strong id="browserNetworkDownlink">-- Mbps</strong></div>
        <div><span>Save-Data</span><strong id="browserNetworkSaveData">--</strong></div>
        <div><span>WT RTT</span><strong id="mediaTransportRtt">-- ms</strong></div>
        <div><span>WT 平滑 RTT</span><strong id="mediaTransportSmoothedRtt">-- ms</strong></div>
        <div><span>WT 最小 RTT</span><strong id="mediaTransportMinRtt">-- ms</strong></div>
        <div><span>WT 估算发送</span><strong id="mediaTransportSendRate">-- kbps</strong></div>
        <div><span>WT Datagram</span><strong id="mediaTransportDatagrams">-- / --</strong></div>
        <div><span>WT 丢包</span><strong id="mediaTransportLoss">--</strong></div>
      </section>
      <section class="metrics">
        <div><span>首帧</span><strong id="firstFrameMs">-- ms</strong></div>
        <div><span>接收延迟</span><strong id="latencyMs">-- ms</strong></div>
        <div><span>解码延迟</span><strong id="decodeLatencyMs">-- ms</strong></div>
        <div><span>绘制延迟</span><strong id="paintLatencyMs">-- ms</strong></div>
        <div><span>A/V 偏差</span><strong id="avSyncSkewMs">-- ms</strong></div>
        <div><span>A/V 恢复提示</span><strong id="avSyncCorrections">0</strong></div>
        <div><span>视频 Profile</span><strong id="videoProfile">p720_mid</strong></div>
        <div><span>Profile 持续</span><strong id="videoProfileAge">0s</strong></div>
        <div><span>Delta 传输</span><strong id="videoDeltaTransportModeMetric">Stream-first</strong></div>
        <div><span>Datagram 首选</span><strong id="datagramPreferredObjects">0</strong></div>
        <div><span>Datagram 回退</span><strong id="datagramFallbackObjects">0</strong></div>
        <div><span>Stream 发送</span><strong id="streamSentObjects">0</strong></div>
        <div><span>编码 FPS</span><strong id="encodeFps">0.0</strong></div>
        <div><span>绘制 FPS</span><strong id="paintFps">0.0</strong></div>
        <div><span>发送码率</span><strong id="sendKbps">0 kbps</strong></div>
        <div><span>接收码率</span><strong id="receiveKbps">0 kbps</strong></div>
        <div><span>视频对象</span><strong id="encodedVideoObjects">0</strong></div>
        <div><span>音频对象</span><strong id="encodedAudioObjects">0</strong></div>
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
        <div><span>收到音频</span><strong id="receivedAudioObjects">0</strong></div>
        <div><span>音频字节</span><strong id="receivedAudioBytes">0 KB</strong></div>
        <div><span>音频解码</span><strong id="decodedAudioFrames">0</strong></div>
        <div><span>音频播放</span><strong id="playedAudioFrames">0</strong></div>
        <div><span>音频输出</span><strong id="audioContextState">none</strong></div>
        <div><span>音频配置</span><strong id="lastAudioConfig">--</strong></div>
        <div><span>播放队列</span><strong id="activeAudioSources">0</strong></div>
        <div><span>Jitter Buffer</span><strong id="audioJitterState">unsupported</strong></div>
        <div><span>Jitter 队列</span><strong id="audioJitterQueue">0 ms</strong></div>
        <div><span>Jitter 欠载</span><strong id="audioJitterUnderflows">0</strong></div>
        <div><span>Jitter 丢帧</span><strong id="audioJitterDropped">0</strong></div>
        <div><span>音频错误</span><strong id="audioDecodeErrors">0</strong></div>
        <div><span>待发送</span><strong id="pendingObjects">0</strong></div>
        <div><span>待发送字节</span><strong id="pendingBytes">0 KB</strong></div>
        <div><span>最高待发送</span><strong id="maxPendingObjects">0</strong></div>
        <div><span>写入耗时</span><strong id="lastWriteMs">-- ms</strong></div>
        <div><span>写入 P50</span><strong id="writeP50Ms">0 ms</strong></div>
        <div><span>写入 P95</span><strong id="writeP95Ms">0 ms</strong></div>
        <div><span>最高写入</span><strong id="maxWriteMs">0 ms</strong></div>
        <div><span>Object Age</span><strong id="lastObjectAgeMs">-- ms</strong></div>
        <div><span>最高 Age</span><strong id="maxObjectAgeMs">0 ms</strong></div>
        <div><span>拥塞状态</span><strong id="congestionState">Normal</strong></div>
        <div><span>候选状态</span><strong id="congestionCandidateState">--</strong></div>
        <div><span>状态持续</span><strong id="congestionStateAge">0s</strong></div>
        <div><span>丢弃对象</span><strong id="droppedObjects">0</strong></div>
        <div><span>丢弃 Delta</span><strong id="droppedVideoDeltaObjects">0</strong></div>
        <div><span>丢弃原因</span><strong id="dropReasons">--</strong></div>
        <div><span>关键帧请求</span><strong id="keyframeRequestsSent">0</strong></div>
        <div><span>收到请求</span><strong id="keyframeRequestsReceived">0</strong></div>
        <div><span>QoE 上报</span><strong id="qoeReportsSent">0</strong></div>
        <div><span>QoE 接收</span><strong id="qoeReportsReceived">0</strong></div>
        <div><span>QoE 建议</span><strong id="qoeAdaptationRequestsReceived">0</strong></div>
        <div><span>远端压力</span><strong id="remoteCongestion">--</strong></div>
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
          <div><span>Fanout 入队</span><strong id="relayQueuedFanoutObjects">0</strong></div>
          <div><span>队列丢 Delta</span><strong id="relayQueueDroppedDelta">0</strong></div>
          <div><span>队列丢关键</span><strong id="relayQueueDroppedNonDelta">0</strong></div>
          <div><span>慢观看者</span><strong id="relaySlowSubscribers">0</strong></div>
          <div><span>慢观看断开</span><strong id="relaySlowSubscriberDisconnects">0</strong></div>
          <div><span>Datagram 上行</span><strong id="relayDatagramIngest">0</strong></div>
          <div><span>Datagram 下发</span><strong id="relayDatagramFanout">0</strong></div>
          <div><span>Datagram 失败</span><strong id="relayDatagramFailures">0</strong></div>
          <div><span>Stream 下发</span><strong id="relayStreamFanout">0</strong></div>
        </div>
        <div class="relay-details">
          <div>
            <h3>Track 明细</h3>
            <div id="relayTrackStats" class="detail-list">等待 track</div>
          </div>
          <div>
            <h3>Subscriber 明细</h3>
            <div id="relaySubscriberStats" class="detail-list">等待 subscriber</div>
          </div>
        </div>
      </section>

      <section class="logs-panel">
        <div class="logs-heading">
          <h2>运行日志</h2>
          <div class="logs-actions">
            <button id="exportLogs" type="button">下载</button>
            <button id="clearLogs" type="button">清空</button>
          </div>
        </div>
        <div class="logs-summary"><strong id="logCount">0</strong><span>条日志已保存在浏览器</span></div>
        <div id="recentEvents" class="recent-events" role="log" aria-live="polite"></div>
      </section>
        </div>
      </details>
    </section>
  `;
  }

  private bindEvents() {
    document.querySelector("#preview")?.addEventListener("click", () => {
      this.options.startPreview().catch((error) => this.options.log(`设备预览失败：${String(error)}`));
    });
    document.querySelector("#publish")?.addEventListener("click", () => {
      this.options.publish().catch((error) => this.options.log(`发布失败：${String(error)}`));
    });
    document.querySelector("#subscribe")?.addEventListener("click", () => {
      this.options.subscribe().catch((error) => this.options.log(`观看失败：${String(error)}`));
    });
    document.querySelector("#stop")?.addEventListener("click", () => {
      this.options.stopMediaPipeline(false).catch((error) => this.options.log(`停止失败：${String(error)}`));
    });
    document.querySelector("#release")?.addEventListener("click", () => {
      this.options.stopMediaPipeline(true).catch((error) => this.options.log(`释放设备失败：${String(error)}`));
    });
    document.querySelector("#trackSelect")?.addEventListener("change", (event) => {
      const select = event.currentTarget as HTMLSelectElement;
      const state = this.options.state();
      const option = select.selectedOptions[0];
      state.selectedTrack = option?.dataset.track ?? select.value;
      state.selectedTrackPublisherId = option?.dataset.publisherId;
      this.options.log(`已选择观看 Track：${state.selectedTrack} (${state.selectedTrackPublisherId ?? "未知发布者"})`);
      this.render();
    });
    document.querySelector("#publishSource")?.addEventListener("change", (event) => {
      const select = event.currentTarget as HTMLSelectElement;
      const value = select.value;
      const config = this.options.config();
      if ((value !== "camera" && value !== "screen") || config.publishSource === value) {
        return;
      }
      this.options.updatePublishSource(value);
      if (this.options.state().localStream && this.options.isIdleForDeviceRelease()) {
        this.options.releaseLocalStream();
      }
      this.options.log(`发布源已切换为：${value === "screen" ? "共享屏幕" : "摄像头"}。`);
      this.render();
    });
    document.querySelector("#videoDeltaTransportMode")?.addEventListener("change", () => {
      if (this.options.state().clientState === "publishing") {
        this.options.log("视频 Delta 传输配置已修改；当前发布会话不会热切换，停止后重新发布生效。");
      }
    });
    document.querySelector("#saveConfig")?.addEventListener("click", () => this.options.saveConnectionConfig());
    document.querySelector("#clearLogs")?.addEventListener("click", () => {
      this.options.clearLogs();
    });
    document.querySelector("#exportLogs")?.addEventListener("click", () => this.options.exportLogs());
  }

  private updateButtonState() {
    const state = this.options.state();
    const busy = state.clientState === "signaling" || state.clientState === "connecting_media";
    const active = state.clientState === "publishing" || state.clientState === "subscribing";
    this.setButtonDisabled("#preview", busy || active);
    this.setButtonDisabled("#publish", busy || state.clientState === "publishing");
    this.setButtonDisabled("#subscribe", busy || state.clientState === "subscribing");
    this.setButtonDisabled("#stop", !active);
    this.setButtonDisabled("#release", busy);
  }

  private updateTrackSelect() {
    const select = document.querySelector<HTMLSelectElement>("#trackSelect");
    if (!select) {
      return;
    }
    const state = this.options.state();
    const config = this.options.config();
    const tracks = state.availableTracks.length
      ? state.availableTracks
      : [
          {
            namespace: { ...connectionNamespace(config), publisher_id: config.targetPublisherId },
            track: state.selectedTrack,
            kind: "video" as const,
            codec: VIDEO_CODEC,
          },
        ];
    const nextHtml = tracks
      .map(
        (track) =>
          `<option value="${escapeHtml(JSON.stringify([track.namespace.publisher_id, track.track]))}" data-track="${escapeHtml(track.track)}" data-publisher-id="${escapeHtml(track.namespace.publisher_id)}">${escapeHtml(track.track)} (${escapeHtml(track.namespace.publisher_id)} / ${escapeHtml(track.codec)})</option>`,
      )
      .join("");
    if (select.innerHTML !== nextHtml) {
      select.innerHTML = nextHtml;
    }
    const selectedOption = Array.from(select.options).find(
      (option) =>
        option.dataset.track === state.selectedTrack &&
        option.dataset.publisherId === (state.selectedTrackPublisherId ?? config.targetPublisherId),
    );
    if (selectedOption && select.value !== selectedOption.value) {
      select.value = selectedOption.value;
    }
  }

  private updateConnectionConfigForm() {
    const config = this.options.config();
    const values: Array<[string, string]> = [
      ["#signalingBaseUrl", config.signalingBaseUrl],
      ["#signalingWsUrl", config.signalingWsUrl],
      ["#relayStatsUrl", config.relayStatsUrl],
      ["#tenantId", config.tenantId],
      ["#roomId", config.roomId],
      ["#userId", config.userId],
      ["#targetPublisherId", config.targetPublisherId],
      ["#publishSource", config.publishSource],
      ["#videoDeltaTransportMode", config.videoDeltaTransportMode],
      ["#videoWidth", String(config.videoWidth)],
      ["#videoHeight", String(config.videoHeight)],
      ["#videoFps", String(config.videoFps)],
      ["#videoBitrateKbps", String(config.videoBitrateKbps)],
    ];
    for (const [selector, value] of values) {
      const input = document.querySelector<HTMLInputElement | HTMLSelectElement>(selector);
      if (input && document.activeElement !== input && input.value !== value) {
        input.value = value;
      }
    }
  }

  private updateLogs() {
    const state = this.options.state();
    this.updateText("#logCount", String(state.logs.length));
    const recentEvents = document.querySelector<HTMLElement>("#recentEvents");
    if (recentEvents) {
      const entries = state.logs.filter((entry) => entry.level !== "debug").slice(0, 5);
      recentEvents.innerHTML = entries.map((item) => `<p>${escapeHtml(formatLogEntry(item))}</p>`).join("") || "<p>等待事件...</p>";
    }
  }

  private trackCatalogText() {
    const state = this.options.state();
    if (!state.availableTracks.length) {
      return "等待发布";
    }
    return `${state.availableTracks.length} 个可观看 track`;
  }

  private dropReasonText() {
    const dropReasons = this.options.state().dropReasons;
    const entries = [
      ["writer", dropReasons.writer_missing],
      ["pending", dropReasons.pending_limit],
      ["age", dropReasons.object_age],
      ["slow", dropReasons.writer_slow],
      ["severe", dropReasons.severe_congestion],
      ["dependency", dropReasons.dependency],
      ["encoder", dropReasons.encoder_queue],
      ["decoder", dropReasons.decoder_queue],
    ] satisfies Array<[string, number]>;
    const activeEntries = entries.filter(([, count]) => count > 0);
    if (!activeEntries.length) {
      return "--";
    }
    return activeEntries.map(([reason, count]) => `${reason}:${count}`).join(" / ");
  }

  private replayGroupText(stats: RelayStatsResponse) {
    const objects = stats.replay_groups.reduce((sum, group) => sum + group.objects, 0);
    const bytes = stats.replay_groups.reduce((sum, group) => sum + group.payload_bytes, 0);
    return `${stats.replay_groups.length} groups / ${objects} objects / ${formatBytes(bytes)}`;
  }

  private relayTrackStatsHtml(stats: RelayStatsResponse) {
    const tracks = stats.track_stats ?? [];
    if (!tracks.length) {
      return `<p>等待 track</p>`;
    }
    return tracks
      .map(
        (track) => `
        <p>
          <strong>${escapeHtml(track.namespace)} / ${escapeHtml(track.track)}</strong>
          ingest ${track.ingested_objects} / ${formatBytes(track.ingested_bytes)}，
          fanout ${track.fanout_objects} / ${formatBytes(track.fanout_bytes)}，
          datagram ${track.ingested_datagram_objects ?? 0} -> ${track.fanout_datagram_objects ?? 0}，
          stream ${track.fanout_stream_objects ?? 0}，
          drop delta ${track.subscriber_queue_dropped_delta}，
          dgram fail ${track.fanout_datagram_send_failures ?? 0}，
          slow ${track.slow_subscribers}
        </p>
      `,
      )
      .join("");
  }

  private relaySubscriberStatsHtml(stats: RelayStatsResponse) {
    const subscribers = stats.subscriber_stats ?? [];
    if (!subscribers.length) {
      return `<p>等待 subscriber</p>`;
    }
    return subscribers
      .map(
        (subscriber) => `
        <p>
          <strong>#${subscriber.subscriber_id}</strong>
          ${escapeHtml(subscriber.namespace)} / ${escapeHtml(subscriber.track)}，
          queue ${subscriber.queued_objects} / ${formatBytes(subscriber.queued_bytes)}，
          slow strikes ${subscriber.slow_strikes}，
          drop delta ${subscriber.dropped_delta}，
          ${subscriber.connected_seconds}s
        </p>
      `,
      )
      .join("");
  }

  private updateText(selector: string, value: string) {
    const element = document.querySelector<HTMLElement>(selector);
    if (element && element.textContent !== value) {
      element.textContent = value;
    }
  }

  private updateHtml(selector: string, value: string) {
    const element = document.querySelector<HTMLElement>(selector);
    if (element && element.innerHTML !== value) {
      element.innerHTML = value;
    }
  }

  private setButtonDisabled(selector: string, disabled: boolean) {
    const button = document.querySelector<HTMLButtonElement>(selector);
    if (button) {
      button.disabled = disabled;
    }
  }
}
