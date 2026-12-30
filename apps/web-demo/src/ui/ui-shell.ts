import { VIDEO_HEIGHT, VIDEO_WIDTH } from "../media/video-profiles";
import { escapeHtml } from "./display-format";

export function shellHtml(selectedTrack: string, profileSummary: string) {
  return `
    <section class="shell">
      <header>
        <div>
          <p class="eyebrow">MoqCast Web Demo</p>
          <h1>Live streaming over QUIC</h1>
        </div>
        <span id="clientStatus" class="status"></span>
      </header>

      <section class="stage">
        <div class="remote-pane video-pane">
          <div class="pane-heading"><span>Remote video</span><span id="watchTrackLabel">${escapeHtml(selectedTrack)}</span></div>
          <canvas id="remoteCanvas" width="${VIDEO_WIDTH}" height="${VIDEO_HEIGHT}" aria-label="Remote video"></canvas>
          <div class="local-preview video-pane">
            <span>Local preview</span>
            <video id="localPreview" autoplay playsinline muted></video>
          </div>
        </div>
        <aside class="control-panel">
          <label class="field">
            <span>Source</span>
            <select id="publishSource">
              <option value="camera">Camera</option>
              <option value="screen">Screen share</option>
            </select>
          </label>
          <div class="controls">
            <button id="preview">Preview</button>
            <button id="publish">Publish</button>
            <button id="subscribe">Watch</button>
            <button id="stop">Stop</button>
            <button id="release">Release devices</button>
          </div>
          <label class="field">
            <span>Track to watch</span>
            <select id="trackSelect"></select>
          </label>
          <dl>
            <div><dt>Video settings</dt><dd id="videoProfileSummary">${escapeHtml(profileSummary)}</dd></div>
            <div><dt>Media transport</dt><dd>WebTransport + WebCodecs + MOQT</dd></div>
            <div><dt>Object format</dt><dd>One encoded frame per object</dd></div>
            <div><dt>Session ID</dt><dd id="sessionId">Not connected</dd></div>
            <div><dt>Track catalog</dt><dd id="trackCatalog">Waiting for a publisher</dd></div>
          </dl>
        </aside>
      </section>

      <section class="config-panel">
        <div class="panel-heading">
          <div><h2>Stream settings</h2><p>Save your changes and restart the stream to apply them.</p></div>
          <button id="saveConfig" type="button">Save</button>
        </div>
        <div class="config-grid">
          <label class="field"><span>Signaling HTTP URL</span><input id="signalingBaseUrl" type="url" required></label>
          <label class="field"><span>Signaling WebSocket URL</span><input id="signalingWsUrl" type="url" required></label>
          <label class="field"><span>Relay stats URL (optional, local only)</span><input id="relayStatsUrl" type="url"></label>
          <label class="field"><span>Tenant ID</span><input id="tenantId" type="text" required></label>
          <label class="field"><span>Room ID</span><input id="roomId" type="text" required></label>
          <label class="field"><span>Publisher ID</span><input id="userId" type="text" required></label>
          <label class="field"><span>Target publisher ID</span><input id="targetPublisherId" type="text" required></label>
          <label class="field">
            <span>Video delta frame delivery</span>
            <select id="videoDeltaTransportMode">
              <option value="stream_first">Stream-first</option>
              <option value="datagram_first">Datagram-first (experimental)</option>
            </select>
          </label>
          <label class="field">
            <span>Publisher rate control</span>
            <select id="rateControlMode">
              <option value="off">Off</option>
              <option value="shadow">Monitor only</option>
              <option value="enforced">Adjust bitrate and quality</option>
            </select>
          </label>
          <label class="field"><span>Video width (px)</span><input id="videoWidth" type="number" min="160" max="3840" step="2" required></label>
          <label class="field"><span>Video height (px)</span><input id="videoHeight" type="number" min="120" max="2160" step="2" required></label>
          <label class="field"><span>Frame rate (fps)</span><input id="videoFps" type="number" min="1" max="60" step="1" required></label>
          <label class="field"><span>Video bitrate (kbps)</span><input id="videoBitrateKbps" type="number" min="100" max="20000" step="50" required></label>
        </div>
      </section>

      <details class="advanced-options">
        <summary>Advanced <span>Metrics, relay status and logs</span></summary>
        <div class="advanced-content">
      <section class="metrics-panel">
        <h3>Network</h3>
        <div class="metrics">
          <div><span>Signaling RTT</span><strong id="signalHealthMs">-- ms</strong></div>
          <div><span>Browser network type</span><strong id="browserNetworkType">--</strong></div>
          <div><span>Browser downlink</span><strong id="browserNetworkDownlink">-- Mbps</strong></div>
          <div><span>QUIC stats</span><strong id="mediaTransportStatsSupport">unknown</strong></div>
          <div><span>WT RTT</span><strong id="mediaTransportRtt">-- ms</strong></div>
          <div><span>Estimated send rate</span><strong id="mediaTransportSendRate">-- kbps</strong></div>
          <div><span>Acknowledged goodput</span><strong id="mediaTransportGoodput">-- kbps</strong></div>
          <div><span>WT queue delay</span><strong id="mediaTransportQueueDelay">-- ms</strong></div>
          <div><span>WT datagrams sent / received</span><strong id="mediaTransportDatagrams">-- / --</strong></div>
          <div><span>WT packet loss</span><strong id="mediaTransportLoss">--</strong></div>
        </div>
      </section>

      <section class="metrics-panel">
        <h3>Video quality</h3>
        <div class="metrics">
          <div><span>Time to first frame</span><strong id="firstFrameMs">-- ms</strong></div>
          <div><span>Receive latency</span><strong id="latencyMs">-- ms</strong></div>
          <div><span>Render latency</span><strong id="paintLatencyMs">-- ms</strong></div>
          <div><span>Video profile</span><strong id="videoProfile">p720_mid</strong></div>
          <div><span>Encoding FPS</span><strong id="encodeFps">0.0</strong></div>
          <div><span>Rendering FPS</span><strong id="paintFps">0.0</strong></div>
          <div><span>Send bitrate</span><strong id="sendKbps">0 kbps</strong></div>
          <div><span>Receive bitrate</span><strong id="receiveKbps">0 kbps</strong></div>
          <div><span>Objects sent</span><strong id="sentObjects">0</strong></div>
          <div><span>Objects received</span><strong id="receivedObjects">0</strong></div>
          <div><span>Decode errors</span><strong id="decodeErrors">0</strong></div>
        </div>
      </section>

      <section class="metrics-panel">
        <h3>Audio</h3>
        <div class="metrics">
          <div><span>Audio output</span><strong id="audioContextState">none</strong></div>
          <div><span>Jitter buffer</span><strong id="audioJitterState">unsupported</strong></div>
          <div><span>Buffered audio</span><strong id="audioJitterQueue">0 ms</strong></div>
          <div><span>Buffer underruns</span><strong id="audioJitterUnderflows">0</strong></div>
          <div><span>Dropped audio frames</span><strong id="audioJitterDropped">0</strong></div>
          <div><span>Audio decode errors</span><strong id="audioDecodeErrors">0</strong></div>
          <div><span>Audio objects received</span><strong id="receivedAudioObjects">0</strong></div>
          <div><span>Audio frames played</span><strong id="playedAudioFrames">0</strong></div>
          <div><span>A/V skew</span><strong id="avSyncSkewMs">-- ms</strong></div>
        </div>
      </section>

      <section class="metrics-panel">
        <h3>Sending and congestion</h3>
        <div class="metrics">
          <div><span>Congestion state</span><strong id="congestionState">Normal</strong></div>
          <div><span>Time in state</span><strong id="congestionStateAge">0s</strong></div>
          <div><span>Rate control</span><strong id="rateControlModeStatus">shadow</strong></div>
          <div><span>Target bitrate</span><strong id="rateControlTarget">-- kbps</strong></div>
          <div><span>Control signal</span><strong id="rateControlSignal">--</strong></div>
          <div><span>Pending objects</span><strong id="pendingObjects">0</strong></div>
          <div><span>Pending bytes</span><strong id="pendingBytes">0 KB</strong></div>
          <div><span>Write latency (p95)</span><strong id="writeP95Ms">0 ms</strong></div>
          <div><span>Object age</span><strong id="lastObjectAgeMs">-- ms</strong></div>
          <div><span>Dropped objects</span><strong id="droppedObjects">0</strong></div>
          <div><span>Dropped delta frames</span><strong id="droppedVideoDeltaObjects">0</strong></div>
          <div><span>Keyframe requests</span><strong id="keyframeRequestsSent">0</strong></div>
          <div><span>QoE recommendations</span><strong id="qoeAdaptationRequestsReceived">0</strong></div>
          <div><span>Remote congestion</span><strong id="remoteCongestion">--</strong></div>
        </div>
      </section>

      <section class="relay-panel">
        <div class="relay-heading">
          <h2>Relay stats</h2>
          <span id="relayStatsStatus">Waiting for stats</span>
        </div>
        <div class="relay-grid">
          <div><span>Active relay tracks</span><strong id="relayActivePublishers">0</strong></div>
          <div><span>Active subscriptions</span><strong id="relayActiveSubscribers">0</strong></div>
          <div><span>Objects received</span><strong id="relayIngestedObjects">0</strong></div>
          <div><span>Bytes received</span><strong id="relayIngestedBytes">0 KB</strong></div>
          <div><span>Objects forwarded</span><strong id="relayFanoutObjects">0</strong></div>
          <div><span>Bytes forwarded</span><strong id="relayFanoutBytes">0 KB</strong></div>
          <div><span>Objects replayed</span><strong id="relayReplayObjects">0</strong></div>
          <div><span>Replay cache</span><strong id="relayReplayGroups">0 groups</strong></div>
          <div><span>Dropped subscriptions</span><strong id="relayDroppedSubscribers">0</strong></div>
          <div><span>Objects queued for delivery</span><strong id="relayQueuedFanoutObjects">0</strong></div>
          <div><span>Delta objects dropped</span><strong id="relayQueueDroppedDelta">0</strong></div>
          <div><span>Non-delta objects dropped</span><strong id="relayQueueDroppedNonDelta">0</strong></div>
          <div><span>Slow subscriptions</span><strong id="relaySlowSubscribers">0</strong></div>
          <div><span>Slow subscription disconnects</span><strong id="relaySlowSubscriberDisconnects">0</strong></div>
          <div><span>Incoming datagrams</span><strong id="relayDatagramIngest">0</strong></div>
          <div><span>Outgoing datagrams</span><strong id="relayDatagramFanout">0</strong></div>
          <div><span>Datagram send failures</span><strong id="relayDatagramFailures">0</strong></div>
          <div><span>Objects sent over streams</span><strong id="relayStreamFanout">0</strong></div>
        </div>
        <div class="relay-details">
          <div>
            <h3>Track details</h3>
            <div id="relayTrackStats" class="detail-list">Waiting for tracks</div>
          </div>
          <div>
            <h3>Subscriber details</h3>
            <div id="relaySubscriberStats" class="detail-list">Waiting for subscribers</div>
          </div>
        </div>
      </section>

      <section class="logs-panel">
        <div class="logs-heading">
          <h2>Activity log</h2>
          <div class="logs-actions">
            <button id="exportLogs" type="button">Download</button>
            <button id="clearLogs" type="button">Clear</button>
          </div>
        </div>
        <div class="logs-summary"><strong id="logCount">0</strong><span>log entries in this browser</span></div>
        <div id="recentEvents" class="recent-events" role="log" aria-live="polite"></div>
      </section>
        </div>
      </details>
    </section>
  `;
}
