import { VIDEO_HEIGHT, VIDEO_WIDTH } from "../media/video-profiles";
import { escapeHtml } from "./display-format";

export function shellHtml(selectedTrack: string, profileSummary: string) {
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
          <div class="pane-heading"><span>远端观看</span><span id="watchTrackLabel">${escapeHtml(selectedTrack)}</span></div>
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
            <div><dt>目标</dt><dd id="videoProfileSummary">${escapeHtml(profileSummary)}</dd></div>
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
            <span>推流自适应</span>
            <select id="rateControlMode">
              <option value="off">关闭自动调整和速率估算</option>
              <option value="shadow">仅观测，保持编码参数</option>
              <option value="enforced">自动调整码率和画质</option>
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
          <div><span>当前慢订阅</span><strong id="relaySlowSubscribers">0</strong></div>
          <div><span>慢订阅累计断开</span><strong id="relaySlowSubscriberDisconnects">0</strong></div>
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
