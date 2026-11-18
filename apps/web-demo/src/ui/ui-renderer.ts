import type { RelayStatsResponse } from "@moqcast/web-sdk";
import { connectionNamespace, type ConnectionConfig } from "../app/client-config";
import { formatLogEntry, type ClientLogEntry } from "./client-logs";
import {
  VIDEO_CODEC,
  VIDEO_HEIGHT,
  VIDEO_WIDTH,
  type VideoDeltaTransportMode,
  type VideoProfile,
} from "../media/video-profiles";
import { escapeHtml, formatBytes, formatMetric, formatOptionalNumber } from "./display-format";
import {
  makeMetricsSample,
  type DerivedMetrics,
  type MetricsSample,
} from "../observability/metrics";
import type { ClientAppState } from "../app/client-state";
import type { CongestionState } from "../media/publisher-send-controller";

export type ClientViewState = {
  metricsSample: MetricsSample;
  derived: DerivedMetrics;
  logs: ClientLogEntry[];
};

export type UiRenderState = Pick<
  ClientAppState,
  | "session"
  | "capture"
  | "audio"
  | "transport"
  | "counters"
  | "codec"
  | "publisherSend"
  | "adaptation"
  | "telemetry"
  | "view"
  | "catalog"
  | "relayStats"
>;

export function createViewState(): ClientViewState {
  return {
    metricsSample: makeMetricsSample(),
    derived: {
      encodeFps: 0,
      sendKbps: 0,
      receiveKbps: 0,
      decodeFps: 0,
      paintFps: 0,
    },
    logs: [],
  };
}

type UiRendererOptions = {
  state: () => UiRenderState;
  localStream: () => MediaStream | undefined;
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
  selectTrack: (track: string, publisherId?: string) => void;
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
    const localStream = this.options.localStream();
    if (preview && localStream && preview.srcObject !== localStream) {
      preview.srcObject = localStream;
    }

    this.updateText("#clientStatus", state.session.clientState);
    this.updateText("#sessionId", state.session.response?.session_id ?? "未连接");
    this.updateText(
      "#videoProfileSummary",
      `${this.options.transportModeLabel(state.adaptation.video.deltaTransportMode)}, ${this.options.currentVideoProfile().label}`,
    );
    this.updateText("#trackCatalog", this.trackCatalogText());
    this.updateText("#watchTrackLabel", state.catalog.selectedTrack);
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
    this.updateText(
      "#signalHealthMs",
      formatOptionalNumber(state.transport.media.networkProbe?.signalingHealthMs, " ms"),
    );
    this.updateText(
      "#browserNetworkType",
      state.transport.media.networkProbe?.browser?.effectiveType ?? "--",
    );
    this.updateText(
      "#browserNetworkDownlink",
      state.transport.media.networkProbe?.browser?.downlinkMbps === undefined
        ? "-- Mbps"
        : `${state.transport.media.networkProbe.browser.downlinkMbps.toFixed(1)} Mbps`,
    );
    this.updateText(
      "#mediaTransportRtt",
      formatOptionalNumber(state.transport.media.stats?.rttMs, " ms"),
    );
    this.updateText("#mediaTransportStatsSupport", state.transport.media.statsSupport);
    this.updateText(
      "#mediaTransportSendRate",
      state.transport.media.stats?.estimatedSendRateKbps === undefined
        ? "-- kbps"
        : `${state.transport.media.stats.estimatedSendRateKbps.toFixed(1)} kbps`,
    );
    this.updateText(
      "#mediaTransportGoodput",
      state.transport.media.stats?.acknowledgedGoodputKbps === undefined
        ? "-- kbps"
        : `${state.transport.media.stats.acknowledgedGoodputKbps.toFixed(1)} kbps`,
    );
    this.updateText(
      "#mediaTransportQueueDelay",
      state.transport.media.stats?.queueDelayMs === undefined
        ? "-- ms"
        : `${state.transport.media.stats.queueDelayMs.toFixed(1)} ms`,
    );
    this.updateText(
      "#mediaTransportDatagrams",
      `${state.transport.media.stats?.datagramsSent ?? "--"} / ${state.transport.media.stats?.datagramsReceived ?? "--"}`,
    );
    this.updateText(
      "#mediaTransportLoss",
      state.transport.media.stats?.packetsLost === undefined
        ? "--"
        : `${state.transport.media.stats.packetsLost} packets`,
    );
    this.updateText("#sentObjects", String(state.publisherSend.sent.objects));
    this.updateText("#receivedObjects", String(state.counters.receivedObjects));
    this.updateText("#decodeErrors", String(state.codec.video.decodeErrors));
    this.updateText("#receivedAudioObjects", String(state.counters.receivedAudioObjects));
    this.updateText("#playedAudioFrames", String(state.audio.playedFrames));
    this.updateText("#audioContextState", state.audio.contextState);
    const audioQueueMs = state.audio.sampleRate
      ? Math.round((state.audio.jitterStats.queuedFrames / state.audio.sampleRate) * 1000)
      : 0;
    this.updateText("#audioJitterState", state.audio.jitterState);
    this.updateText("#audioJitterQueue", `${audioQueueMs} ms`);
    this.updateText("#audioJitterUnderflows", String(state.audio.jitterStats.underflowFrames));
    this.updateText("#audioJitterDropped", String(state.audio.jitterStats.droppedFrames));
    this.updateText("#audioDecodeErrors", String(state.codec.audio.decodeErrors));
    this.updateText(
      "#firstFrameMs",
      state.codec.video.firstFrameMs === undefined
        ? "-- ms"
        : `${state.codec.video.firstFrameMs} ms`,
    );
    this.updateText(
      "#latencyMs",
      state.codec.latency.lastMs === undefined ? "-- ms" : `${state.codec.latency.lastMs} ms`,
    );
    this.updateText(
      "#paintLatencyMs",
      state.codec.latency.lastPaintMs === undefined
        ? "-- ms"
        : `${state.codec.latency.lastPaintMs} ms`,
    );
    this.updateText(
      "#avSyncSkewMs",
      state.audio.avSyncSkewMs === undefined
        ? "-- ms"
        : `${Math.round(state.audio.avSyncSkewMs)} ms`,
    );
    this.updateText("#videoProfile", this.options.currentVideoProfile().label);
    this.updateText("#encodeFps", state.view.derived.encodeFps.toFixed(1));
    this.updateText("#paintFps", state.view.derived.paintFps.toFixed(1));
    this.updateText("#sendKbps", `${formatMetric(state.view.derived.sendKbps)} kbps`);
    this.updateText("#receiveKbps", `${formatMetric(state.view.derived.receiveKbps)} kbps`);
    this.updateText("#pendingObjects", String(state.publisherSend.pending.objects));
    this.updateText("#pendingBytes", formatBytes(state.publisherSend.pending.bytes));
    this.updateText("#writeP95Ms", `${state.publisherSend.write.p95Ms.toFixed(1)} ms`);
    this.updateText(
      "#lastObjectAgeMs",
      state.adaptation.congestion.lastObjectAgeMs === undefined
        ? "-- ms"
        : `${state.adaptation.congestion.lastObjectAgeMs.toFixed(1)} ms`,
    );
    this.updateText(
      "#congestionState",
      this.options.congestionLabel(state.adaptation.congestion.current),
    );
    this.updateText(
      "#congestionStateAge",
      `${((performance.now() - state.adaptation.congestion.since) / 1000).toFixed(1)}s`,
    );
    const rateEstimate = state.adaptation.rateControl.estimate;
    this.updateText("#rateControlModeStatus", state.adaptation.rateControl.mode);
    this.updateText(
      "#rateControlTarget",
      rateEstimate ? `${Math.round(rateEstimate.targetBitrateBps / 1_000)} kbps` : "-- kbps",
    );
    this.updateText(
      "#rateControlSignal",
      rateEstimate
        ? `${rateEstimate.state} / ${rateEstimate.confidence} / ${rateEstimate.source}`
        : "--",
    );
    this.updateText("#droppedObjects", String(state.publisherSend.drops.objects));
    this.updateText(
      "#droppedVideoDeltaObjects",
      String(state.publisherSend.drops.videoDeltaObjects),
    );
    this.updateText("#keyframeRequestsSent", String(state.telemetry.keyframe.sent));
    this.updateText(
      "#qoeAdaptationRequestsReceived",
      String(state.telemetry.qoe.adaptationRequestsReceived),
    );
    this.updateText(
      "#remoteCongestion",
      state.telemetry.remote.congestionState
        ? `${this.options.congestionLabel(state.telemetry.remote.congestionState)} / ${state.telemetry.remote.congestionSource ?? "--"} / ${state.telemetry.remote.congestionReason ?? "--"}`
        : "--",
    );
  }

  updateRelayStats() {
    const state = this.options.state();
    const stats = state.relayStats.snapshot;
    if (!stats) {
      this.updateText(
        "#relayStatsStatus",
        this.options.config().relayStatsUrl
          ? state.relayStats.error
            ? "统计不可用"
            : "等待统计"
          : "未配置",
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
    this.updateText(
      "#relayQueueDroppedNonDelta",
      String(stats.subscriber_queue_dropped_non_delta ?? 0),
    );
    this.updateText("#relaySlowSubscribers", String(stats.slow_subscribers ?? 0));
    this.updateText(
      "#relaySlowSubscriberDisconnects",
      String(stats.slow_subscriber_disconnects ?? 0),
    );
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
          <div class="pane-heading"><span>远端观看</span><span id="watchTrackLabel">${escapeHtml(state.catalog.selectedTrack)}</span></div>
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
            <div><dt>目标</dt><dd id="videoProfileSummary">${this.options.transportModeLabel(state.adaptation.video.deltaTransportMode)}, ${this.options.currentVideoProfile().label}</dd></div>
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
          <label class="field">
            <span>QUIC 媒体速率控制</span>
            <select id="rateControlMode">
              <option value="off">关闭新策略</option>
              <option value="shadow">Shadow 验证</option>
              <option value="enforced">启用控制</option>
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
      <section class="metrics-panel">
        <h3>网络</h3>
        <div class="metrics">
          <div><span>信令 RTT</span><strong id="signalHealthMs">-- ms</strong></div>
          <div><span>浏览器网络</span><strong id="browserNetworkType">--</strong></div>
          <div><span>浏览器下行</span><strong id="browserNetworkDownlink">-- Mbps</strong></div>
          <div><span>QUIC Stats</span><strong id="mediaTransportStatsSupport">unknown</strong></div>
          <div><span>WT RTT</span><strong id="mediaTransportRtt">-- ms</strong></div>
          <div><span>WT 估算发送</span><strong id="mediaTransportSendRate">-- kbps</strong></div>
          <div><span>WT ACK Goodput</span><strong id="mediaTransportGoodput">-- kbps</strong></div>
          <div><span>WT 排队延迟</span><strong id="mediaTransportQueueDelay">-- ms</strong></div>
          <div><span>WT Datagram</span><strong id="mediaTransportDatagrams">-- / --</strong></div>
          <div><span>WT 丢包</span><strong id="mediaTransportLoss">--</strong></div>
        </div>
      </section>

      <section class="metrics-panel">
        <h3>视频体验</h3>
        <div class="metrics">
          <div><span>首帧</span><strong id="firstFrameMs">-- ms</strong></div>
          <div><span>接收延迟</span><strong id="latencyMs">-- ms</strong></div>
          <div><span>绘制延迟</span><strong id="paintLatencyMs">-- ms</strong></div>
          <div><span>视频 Profile</span><strong id="videoProfile">p720_mid</strong></div>
          <div><span>编码 FPS</span><strong id="encodeFps">0.0</strong></div>
          <div><span>绘制 FPS</span><strong id="paintFps">0.0</strong></div>
          <div><span>发送码率</span><strong id="sendKbps">0 kbps</strong></div>
          <div><span>接收码率</span><strong id="receiveKbps">0 kbps</strong></div>
          <div><span>发送对象</span><strong id="sentObjects">0</strong></div>
          <div><span>接收对象</span><strong id="receivedObjects">0</strong></div>
          <div><span>解码错误</span><strong id="decodeErrors">0</strong></div>
        </div>
      </section>

      <section class="metrics-panel">
        <h3>音频</h3>
        <div class="metrics">
          <div><span>音频输出</span><strong id="audioContextState">none</strong></div>
          <div><span>Jitter Buffer</span><strong id="audioJitterState">unsupported</strong></div>
          <div><span>Jitter 队列</span><strong id="audioJitterQueue">0 ms</strong></div>
          <div><span>Jitter 欠载</span><strong id="audioJitterUnderflows">0</strong></div>
          <div><span>Jitter 丢帧</span><strong id="audioJitterDropped">0</strong></div>
          <div><span>音频错误</span><strong id="audioDecodeErrors">0</strong></div>
          <div><span>收到音频</span><strong id="receivedAudioObjects">0</strong></div>
          <div><span>音频播放</span><strong id="playedAudioFrames">0</strong></div>
          <div><span>A/V 偏差</span><strong id="avSyncSkewMs">-- ms</strong></div>
        </div>
      </section>

      <section class="metrics-panel">
        <h3>发送与拥塞</h3>
        <div class="metrics">
          <div><span>拥塞状态</span><strong id="congestionState">Normal</strong></div>
          <div><span>状态持续</span><strong id="congestionStateAge">0s</strong></div>
          <div><span>速率控制</span><strong id="rateControlModeStatus">shadow</strong></div>
          <div><span>建议码率</span><strong id="rateControlTarget">-- kbps</strong></div>
          <div><span>控制信号</span><strong id="rateControlSignal">--</strong></div>
          <div><span>待发送</span><strong id="pendingObjects">0</strong></div>
          <div><span>待发送字节</span><strong id="pendingBytes">0 KB</strong></div>
          <div><span>写入 P95</span><strong id="writeP95Ms">0 ms</strong></div>
          <div><span>Object Age</span><strong id="lastObjectAgeMs">-- ms</strong></div>
          <div><span>丢弃对象</span><strong id="droppedObjects">0</strong></div>
          <div><span>丢弃 Delta</span><strong id="droppedVideoDeltaObjects">0</strong></div>
          <div><span>关键帧请求</span><strong id="keyframeRequestsSent">0</strong></div>
          <div><span>QoE 建议</span><strong id="qoeAdaptationRequestsReceived">0</strong></div>
          <div><span>远端压力</span><strong id="remoteCongestion">--</strong></div>
        </div>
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
      this.options
        .startPreview()
        .catch((error) => this.options.log(`设备预览失败：${String(error)}`));
    });
    document.querySelector("#publish")?.addEventListener("click", () => {
      this.options.publish().catch((error) => this.options.log(`发布失败：${String(error)}`));
    });
    document.querySelector("#subscribe")?.addEventListener("click", () => {
      this.options.subscribe().catch((error) => this.options.log(`观看失败：${String(error)}`));
    });
    document.querySelector("#stop")?.addEventListener("click", () => {
      this.options
        .stopMediaPipeline(false)
        .catch((error) => this.options.log(`停止失败：${String(error)}`));
    });
    document.querySelector("#release")?.addEventListener("click", () => {
      this.options
        .stopMediaPipeline(true)
        .catch((error) => this.options.log(`释放设备失败：${String(error)}`));
    });
    document.querySelector("#trackSelect")?.addEventListener("change", (event) => {
      const select = event.currentTarget as HTMLSelectElement;
      const option = select.selectedOptions[0];
      this.options.selectTrack(option?.dataset.track ?? select.value, option?.dataset.publisherId);
    });
    document.querySelector("#publishSource")?.addEventListener("change", (event) => {
      const select = event.currentTarget as HTMLSelectElement;
      const value = select.value;
      const config = this.options.config();
      if ((value !== "camera" && value !== "screen") || config.publishSource === value) {
        return;
      }
      this.options.updatePublishSource(value);
      if (this.options.state().capture.hasLocalStream && this.options.isIdleForDeviceRelease()) {
        this.options.releaseLocalStream();
      }
      this.options.log(`发布源已切换为：${value === "screen" ? "共享屏幕" : "摄像头"}。`);
      this.render();
    });
    document.querySelector("#videoDeltaTransportMode")?.addEventListener("change", () => {
      if (this.options.state().session.clientState === "publishing") {
        this.options.log("视频 Delta 传输配置已修改；当前发布会话不会热切换，停止后重新发布生效。");
      }
    });
    document
      .querySelector("#saveConfig")
      ?.addEventListener("click", () => this.options.saveConnectionConfig());
    document.querySelector("#clearLogs")?.addEventListener("click", () => {
      this.options.clearLogs();
    });
    document
      .querySelector("#exportLogs")
      ?.addEventListener("click", () => this.options.exportLogs());
  }

  private updateButtonState() {
    const state = this.options.state();
    const busy =
      state.session.clientState === "signaling" || state.session.clientState === "connecting_media";
    const active =
      state.session.clientState === "publishing" || state.session.clientState === "subscribing";
    this.setButtonDisabled("#preview", busy || active);
    this.setButtonDisabled("#publish", busy || state.session.clientState === "publishing");
    this.setButtonDisabled("#subscribe", busy || state.session.clientState === "subscribing");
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
    const tracks = state.catalog.videoTracks.length
      ? state.catalog.videoTracks
      : [
          {
            namespace: { ...connectionNamespace(config), publisher_id: config.targetPublisherId },
            track: state.catalog.selectedTrack,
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
        option.dataset.track === state.catalog.selectedTrack &&
        option.dataset.publisherId ===
          (state.catalog.selectedTrackPublisherId ?? config.targetPublisherId),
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
      ["#rateControlMode", config.rateControlMode],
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
    this.updateText("#logCount", String(state.view.logs.length));
    const recentEvents = document.querySelector<HTMLElement>("#recentEvents");
    if (recentEvents) {
      const entries = state.view.logs.filter((entry) => entry.level !== "debug").slice(0, 5);
      recentEvents.innerHTML =
        entries.map((item) => `<p>${escapeHtml(formatLogEntry(item))}</p>`).join("") ||
        "<p>等待事件...</p>";
    }
  }

  private trackCatalogText() {
    const state = this.options.state();
    if (!state.catalog.videoTracks.length) {
      return "等待发布";
    }
    return `${state.catalog.videoTracks.length} 个可观看 track`;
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
