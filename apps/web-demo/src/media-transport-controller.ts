import {
  latencySinceCaptureMs,
  readWebTransportStats,
  type BrowserPublisher,
  type BrowserSubscriber,
  type DecodedMoqtObject,
  type MoqCastBrowserSession,
  type SessionResponse,
  type TrackCatalogEntry,
  type WebTransportStatsSnapshot,
} from "@moqcast/web-sdk";
import type { VideoDeltaTransportMode } from "./video-profiles";
import type { ClientState } from "./client-state";
import { MediaWatchdog } from "./media-watchdog";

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
  availableAudioTracks: TrackCatalogEntry[];
  pairedAudioTrack?: string;
  lastPaintedFrameAt?: number;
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
  resetAudioReception: () => void;
  requestKeyframe: (reason: string) => void;
  render: () => void;
  scheduleMetricsRender: () => void;
  log: (message: string) => void;
  markPublisherTracksReady: () => void;
  subscriberReconnectDelayMs: number;
};

export class MediaTransportController {
  private audioSubscriber?: BrowserSubscriber;
  private audioGeneration = 0;
  private audioConnecting = false;
  private audioSubscriptionKey?: string;
  private audioRetryAt = 0;
  private audioReceivedAt = 0;
  private healthTimer?: ReturnType<typeof setInterval>;
  private readonly videoWatchdog = new MediaWatchdog();
  private observedPaintAt?: number;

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
    // Detach before closing: the old connection's asynchronous close callback
    // must not schedule another reconnect while its replacement is opening.
    const previousTransport = state.mediaTransport;
    state.mediaTransport = undefined;
    state.subscriber?.close();
    state.subscriber = undefined;
    previousTransport?.close();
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
    this.videoWatchdog.progress(performance.now());
    this.observedPaintAt = state.lastPaintedFrameAt;
    if (this.healthTimer === undefined) this.healthTimer = setInterval(() => this.checkSubscriberHealth(), 500);
    void this.updateAudioSubscription();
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

  stopSubscriberTracks() {
    const state = this.options.state();
    state.subscriberTransportGeneration += 1;
    if (state.subscriberReconnectTimer !== undefined) clearTimeout(state.subscriberReconnectTimer);
    state.subscriberReconnectTimer = undefined;
    if (this.healthTimer !== undefined) clearInterval(this.healthTimer);
    this.healthTimer = undefined;
    this.stopAudioSubscription();
    state.subscriber?.close();
    state.subscriber = undefined;
  }

  private stopAudioSubscription() {
    this.audioGeneration += 1;
    this.audioConnecting = false;
    this.audioSubscriber?.close();
    this.audioSubscriber = undefined;
    this.audioSubscriptionKey = undefined;
    this.options.state().pairedAudioTrack = undefined;
    this.options.resetAudioReception();
  }

  async updateAudioSubscription() {
    const state = this.options.state();
    if (state.sessionRole !== "subscriber" || !["subscribing", "connecting_media"].includes(state.clientState)) return;
    const namespace = state.session?.namespace;
    const track = state.availableAudioTracks.find((entry) => entry.namespace.publisher_id === namespace?.publisher_id &&
      entry.namespace.room_id === namespace?.room_id && entry.namespace.tenant_id === namespace?.tenant_id);
    if (!track) { if (this.audioSubscriber || this.audioConnecting) this.stopAudioSubscription(); return; }
    const key = JSON.stringify([track.namespace.tenant_id, track.namespace.room_id, track.namespace.publisher_id, track.track]);
    if ((this.audioConnecting || this.audioSubscriber) && this.audioSubscriptionKey === key) return;
    if (!state.browserSession || performance.now() < this.audioRetryAt) return;
    this.stopAudioSubscription();
    const generation = this.audioGeneration;
    this.audioConnecting = true;
    this.audioSubscriptionKey = key;
    let subscriber: BrowserSubscriber | undefined;
    const failed = (error: unknown) => {
      if (generation !== this.audioGeneration) return;
      this.options.log(`音频观看暂不可用，将独立重试：${String(error)}`);
      this.audioRetryAt = performance.now() + 2000;
      this.stopAudioSubscription();
    };
    try {
      subscriber = await state.browserSession.openIndependentSubscriber({
        onObject: (object) => {
          if (generation !== this.audioGeneration) return;
          this.audioReceivedAt = performance.now();
          state.receivedObjects += 1;
          state.receivedBytes += object.payloadLen;
          this.options.decodeMediaObject(object, performance.timeOrigin + performance.now());
          this.options.scheduleMetricsRender();
        },
        onError: failed,
      });
      if (generation !== this.audioGeneration) { subscriber.close(); return; }
      this.audioSubscriber = subscriber;
      await subscriber.subscribeTrack(track.track);
      if (generation !== this.audioGeneration) { subscriber.close(); return; }
      state.pairedAudioTrack = track.track;
      this.audioSubscriptionKey = key;
      this.audioReceivedAt = performance.now();
      void subscriber.connection.transport.closed.then(() => failed("连接已关闭"), failed);
      this.options.log(`已配对播放音频：${track.track}`);
    } catch (error) {
      subscriber?.close();
      failed(error);
    } finally {
      if (generation === this.audioGeneration) this.audioConnecting = false;
    }
  }

  private checkSubscriberHealth() {
    const state = this.options.state();
    if (state.clientState !== "subscribing") return;
    const now = performance.now();
    if (state.lastPaintedFrameAt !== this.observedPaintAt && state.lastPaintedFrameAt !== undefined) {
      this.observedPaintAt = state.lastPaintedFrameAt;
      this.videoWatchdog.progress(now);
    }
    // RAF may be intentionally paused in background tabs; audio should keep playing.
    if (typeof document !== "undefined" && document.visibilityState === "hidden") this.videoWatchdog.progress(now);
    const action = this.videoWatchdog.check(now);
    if (action === "request_keyframe") this.options.requestKeyframe("no_video_progress");
    if (action === "reconnect") {
      this.options.log("视频持续无画面，重新建立媒体订阅。");
      this.scheduleSubscriberReconnect();
    }
    if (this.audioSubscriber && now - this.audioReceivedAt >= 4000) {
      this.options.log("音频持续无数据，独立恢复音频订阅。");
      this.stopAudioSubscription();
      this.audioRetryAt = now + 1000;
    }
    void this.updateAudioSubscription();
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
    if (state.sessionRole === "subscriber" && ["subscribing", "connecting_media"].includes(state.clientState)) {
      this.scheduleSubscriberReconnect();
      return;
    }
    if (state.clientState === "publishing") {
      state.clientState = "closed";
      this.options.render();
    }
  }
}
