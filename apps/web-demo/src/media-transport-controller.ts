import {
  latencySinceCaptureMs,
  readWebTransportStats,
  type BrowserPublisher,
  type BrowserSubscriber,
  type DecodedMoqtObject,
  type MoqCastBrowserSession,
  type SessionResponse,
  type WebTransportStatsSnapshot,
} from "@moqcast/web-sdk";
import type { VideoDeltaTransportMode } from "./video-profiles";
import type { ClientState } from "./client-state";

type MediaTransportState = {
  clientState: ClientState;
  sessionRole?: "publisher" | "subscriber";
  session?: SessionResponse;
  browserSession?: MoqCastBrowserSession;
  publisher?: BrowserPublisher;
  subscriber?: BrowserSubscriber;
  mediaTransport?: WebTransport;
  mediaTransportStats?: WebTransportStatsSnapshot;
  subscriberReconnectTimer?: number;
  subscriberTransportGeneration: number;
  selectedTrack: string;
  videoDeltaTransportMode: VideoDeltaTransportMode;
  datagramPreferredObjects: number;
  datagramFallbackObjects: number;
  streamSentObjects: number;
  receivedObjects: number;
  receivedBytes: number;
  lastReceivedTrack?: string;
  lastLatencyMs?: number;
};

type MediaTransportControllerOptions = {
  state: () => MediaTransportState;
  writeTimeoutMs: () => number;
  decodeMediaObject: (object: DecodedMoqtObject, receivedAtMs: number) => void;
  resetVideoReception: () => void;
  render: () => void;
  scheduleMetricsRender: () => void;
  log: (message: string) => void;
  markPublisherTracksReady: () => void;
  subscriberReconnectDelayMs: number;
};

export class MediaTransportController {
  constructor(private readonly options: MediaTransportControllerOptions) {}

  updateStats() {
    const state = this.options.state();
    const transport = state.mediaTransport;
    if (!transport) {
      state.mediaTransportStats = undefined;
      return;
    }
    void readWebTransportStats(transport)?.then((snapshot) => {
      if (this.options.state().mediaTransport !== transport) {
        return;
      }
      const currentState = this.options.state();
      const previousPacketsSent = currentState.mediaTransportStats?.packetsSent;
      const previousPacketsLost = currentState.mediaTransportStats?.packetsLost;
      if (snapshot && snapshot.packetsSent !== undefined && previousPacketsSent !== undefined) {
        snapshot.packetsSentDelta = Math.max(0, snapshot.packetsSent - previousPacketsSent);
        snapshot.packetsLostDelta = previousPacketsLost === undefined || snapshot.packetsLost === undefined
          ? undefined
          : Math.max(0, snapshot.packetsLost - previousPacketsLost);
      } else if (snapshot) {
        // Packet counters are cumulative; establish a baseline before using loss.
        snapshot.packetsSentDelta = 0;
        snapshot.packetsLostDelta = 0;
      }
      const previousPtoCount = currentState.mediaTransportStats?.ptoCount;
      if (snapshot && snapshot.ptoCount !== undefined && previousPtoCount !== undefined) {
        snapshot.ptoCountDelta = Math.max(0, snapshot.ptoCount - previousPtoCount);
      } else if (snapshot && snapshot.ptoCount !== undefined) {
        // PTO is cumulative in browser stats; do not treat the baseline as a new event.
        snapshot.ptoCountDelta = 0;
      }
      currentState.mediaTransportStats = snapshot;
      this.options.scheduleMetricsRender();
    });
  }

  async connectPublisherTransport() {
    const state = this.options.state();
    const session = state.session;
    if (!session) {
      throw new Error("missing session");
    }
    if (!session.endpoint) {
      throw new Error("missing media endpoint");
    }
    state.mediaTransport?.close();
    const browserSession = state.browserSession;
    if (!browserSession) throw new Error("missing browser session");
    const media = await browserSession.connectMedia("publisher");
    const transport = media.transport;
    state.mediaTransport = transport;
    state.publisher = await browserSession.openPublisher({
      videoDeltaTransportMode: state.videoDeltaTransportMode,
      writeTimeoutMs: this.options.writeTimeoutMs(),
      onSend: (result) => {
        if (result.transport === "datagram") {
          state.datagramPreferredObjects += 1;
        } else if (result.fallbackToStream) {
          state.datagramFallbackObjects += 1;
        } else {
          state.streamSentObjects += 1;
        }
      },
    });
    // Do not advertise a track until Relay has accepted its MOQT PUBLISH.
    // Otherwise subscribers can discover a stream that has no media path.
    await state.publisher.publishTrack("camera/main/video");
    await state.publisher.publishTrack("microphone/main/audio");
    this.options.markPublisherTracksReady();
    this.updateStats();
    this.options.log("WebTransport 已连接，Relay 已确认每条 track 的 MOQT PUBLISH。");

    transport.closed
      .then(() => this.handleTransportClosed(transport, "WebTransport 已关闭。"))
      .catch((error) => this.handleTransportClosed(transport, `WebTransport 异常关闭：${String(error)}`));
  }

  async connectSubscriberTransport() {
    const state = this.options.state();
    const session = state.session;
    if (!session) {
      throw new Error("missing session");
    }
    if (!session.endpoint) {
      throw new Error("missing media endpoint");
    }
    const generation = ++state.subscriberTransportGeneration;
    this.options.resetVideoReception();
    state.mediaTransportStats = undefined;
    state.mediaTransport?.close();
    const browserSession = state.browserSession;
    if (!browserSession) throw new Error("missing browser session");
    const media = await browserSession.connectMedia("subscriber");
    const transport = media.transport;
    state.mediaTransport = transport;
    if (generation !== state.subscriberTransportGeneration) {
      transport.close();
      return;
    }
    state.subscriber = await browserSession.openSubscriber({
      onObject: (object) => {
        if (generation !== state.subscriberTransportGeneration) return;
        const receivedAtMs = performance.now() + performance.timeOrigin;
        state.receivedObjects += 1;
        state.receivedBytes += object.payloadLen;
        state.lastReceivedTrack = state.selectedTrack;
        state.lastLatencyMs = latencySinceCaptureMs(object.captureTimestampUs, receivedAtMs);
        this.options.decodeMediaObject(object, receivedAtMs);
        this.options.scheduleMetricsRender();
      },
      onError: (error) => {
        if (generation === state.subscriberTransportGeneration) {
          const detail = error as { source?: string; streamErrorCode?: number } | null;
          this.options.log(`观看接收循环退出：${String(error)} source=${detail?.source ?? "unknown"} code=${detail?.streamErrorCode ?? "unknown"}`);
          this.scheduleSubscriberReconnect();
        }
      },
    });
    const subscribedAlias = await state.subscriber.subscribeTrack(state.selectedTrack);
    const subscribeRequestId = state.subscriber.subscribeRequestId;
    if (generation !== state.subscriberTransportGeneration) {
      transport.close();
      return;
    }
    this.options.log(`WebTransport 观看连接已建立，MOQT SUBSCRIBE 已确认（alias=${subscribedAlias}）。`);
    this.updateStats();

    void state.subscriber.fetchJoining(subscribeRequestId).catch((error) => {
      if (generation === state.subscriberTransportGeneration) {
        // A just-created live track can legitimately have no cached group yet.
        // Its SUBSCRIBE remains valid and will receive the first new keyframe.
        this.options.log(`首帧 joining FETCH 未命中：${String(error)}`);
      }
    });
    transport.closed
      .then(() => this.handleTransportClosed(transport, "观看 WebTransport 已关闭。"))
      .catch((error) =>
        this.handleTransportClosed(transport, `观看 WebTransport 异常关闭：${String(error)}`),
      );
  }

  private scheduleSubscriberReconnect() {
    const state = this.options.state();
    if (state.sessionRole !== "subscriber") {
      return;
    }
    if (state.clientState !== "subscribing" && state.clientState !== "connecting_media") {
      return;
    }
    if (state.subscriberReconnectTimer !== undefined) {
      return;
    }
    state.clientState = "reconnecting";
    this.options.render();
    state.subscriberReconnectTimer = window.setTimeout(() => {
      state.subscriberReconnectTimer = undefined;
      if (state.sessionRole !== "subscriber" || state.clientState !== "reconnecting") {
        return;
      }
      state.clientState = "connecting_media";
      this.options.render();
      void this.connectSubscriberTransport().then(() => {
        if (state.clientState === "connecting_media") {
          state.clientState = "subscribing";
          this.options.render();
        }
      }).catch((error) => {
        this.options.log(`观看重连失败：${String(error)}`);
        this.scheduleSubscriberReconnect();
      });
    }, this.options.subscriberReconnectDelayMs);
  }

  private handleTransportClosed(transport: WebTransport, message: string) {
    const state = this.options.state();
    this.options.log(message);
    if (state.mediaTransport !== transport) {
      return;
    }
    state.mediaTransport = undefined;
    state.mediaTransportStats = undefined;
    if (state.clientState === "reconnecting") {
      return;
    }
    if (state.clientState === "publishing" || state.clientState === "subscribing") {
      state.clientState = "closed";
      this.options.render();
    }
  }
}
