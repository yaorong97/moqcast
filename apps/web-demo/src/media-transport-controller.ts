import {
  browserConnectionInfo,
  latencySinceCaptureMs,
  readWebTransportStats,
  type BrowserConnectionInfo,
  type MoqCastBrowserSession,
  type BrowserPublisher,
  type BrowserSubscriber,
  type DecodedMoqtObject,
  type WebTransportStatsSnapshot,
} from "@moqcast/web-sdk";
import type { ClientAppState } from "./client-state";
import { setClientState } from "./client-lifecycle";
import { MediaWatchdog } from "./media-watchdog";

export type NetworkProbeSnapshot = {
  at: number;
  signalingHealthMs?: number;
  browser?: BrowserConnectionInfo;
};

export type ClientTransportState = {
  media: {
    stats?: WebTransportStatsSnapshot;
    networkProbe?: NetworkProbeSnapshot;
  };
  sendPath: {
    datagramPreferredObjects: number;
    datagramFallbackObjects: number;
    streamSentObjects: number;
  };
};

type MediaTransportState =
  Pick<ClientAppState, "session" | "video" | "transport" | "catalog" | "counters" | "codec" | "adaptation">;

export function createMediaTransportState(): ClientTransportState {
  return {
    media: {},
    sendPath: {
      datagramPreferredObjects: 0,
      datagramFallbackObjects: 0,
      streamSentObjects: 0,
    },
  };
}

type MediaTransportControllerOptions = {
  state: () => MediaTransportState;
  browserSession: () => MoqCastBrowserSession | undefined;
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
  private publisher?: BrowserPublisher;
  private subscriber?: BrowserSubscriber;
  private connection?: WebTransport;
  private reconnectTimer?: number;
  private subscriberGeneration = 0;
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

  hasMediaConnection() {
    return this.connection !== undefined;
  }

  send(object: Parameters<BrowserPublisher["send"]>[0]) {
    if (!this.publisher) throw new Error("missing SDK publisher");
    return this.publisher.send(object);
  }

  resetReliableTrackWriter(track: string, reason: string) {
    this.publisher?.resetReliableTrackWriter(track, reason);
  }

  resetRetiringReliableTrackWriters(reason: string) {
    this.publisher?.resetRetiringReliableTrackWriters(reason);
  }

  finishReliableTrackWriter(track: string) {
    this.publisher?.finishReliableTrackWriter(track);
  }

  async probeSignalingHealth(signalingBaseUrl: string) {
    if (!signalingBaseUrl) {
      return;
    }
    const startedAt = performance.now();
    try {
      const response = await fetch(`${signalingBaseUrl}/healthz`, { cache: "no-store" });
      if (!response.ok) {
        throw new Error(`healthz request failed: ${response.status}`);
      }
      this.options.state().transport.media.networkProbe = {
        at: performance.now(),
        signalingHealthMs: performance.now() - startedAt,
        browser: browserConnectionInfo(),
      };
    } catch {
      this.options.state().transport.media.networkProbe = {
        at: performance.now(),
        browser: browserConnectionInfo(),
      };
    }
    this.options.scheduleMetricsRender();
  }

  updateStats() {
    const state = this.options.state();
    const transport = this.connection;
    if (!transport) {
      state.transport.media.stats = undefined;
      return;
    }
    void readWebTransportStats(transport)?.then((snapshot) => {
      if (this.connection !== transport) {
        return;
      }
      const currentState = this.options.state();
      const previousPacketsSent = currentState.transport.media.stats?.packetsSent;
      const previousPacketsLost = currentState.transport.media.stats?.packetsLost;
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
      const previousPtoCount = currentState.transport.media.stats?.ptoCount;
      if (snapshot && snapshot.ptoCount !== undefined && previousPtoCount !== undefined) {
        snapshot.ptoCountDelta = Math.max(0, snapshot.ptoCount - previousPtoCount);
      } else if (snapshot && snapshot.ptoCount !== undefined) {
        // PTO is cumulative in browser stats; do not treat the baseline as a new event.
        snapshot.ptoCountDelta = 0;
      }
      currentState.transport.media.stats = snapshot;
      this.options.scheduleMetricsRender();
    });
  }

  async connectPublisherTransport() {
    const state = this.options.state();
    const session = state.session.response;
    if (!session) {
      throw new Error("missing session");
    }
    if (!session.endpoint) {
      throw new Error("missing media endpoint");
    }
    await this.publisher?.close();
    this.publisher = undefined;
    this.connection?.close();
    const browserSession = this.options.browserSession();
    if (!browserSession) throw new Error("missing browser session");
    const media = await browserSession.connectMedia("publisher");
    const transport = media.transport;
    this.connection = transport;
    this.publisher = await browserSession.openPublisher({
      videoDeltaTransportMode: state.adaptation.video.deltaTransportMode,
      writeTimeoutMs: this.options.writeTimeoutMs(),
      onSend: (result) => {
        if (result.transport === "datagram") {
          state.transport.sendPath.datagramPreferredObjects += 1;
        } else if (result.fallbackToStream) {
          state.transport.sendPath.datagramFallbackObjects += 1;
        } else {
          state.transport.sendPath.streamSentObjects += 1;
        }
      },
    });
    // Do not advertise a track until Relay has accepted its MOQT PUBLISH.
    // Otherwise subscribers can discover a stream that has no media path.
    await this.publisher.publishTrack("camera/main/video");
    await this.publisher.publishTrack("microphone/main/audio");
    this.options.markPublisherTracksReady();
    this.updateStats();
    this.options.log("WebTransport 已连接，Relay 已确认每条 track 的 MOQT PUBLISH。");

    transport.closed
      .then(() => this.handleTransportClosed(transport, "WebTransport 已关闭。"))
      .catch((error) => this.handleTransportClosed(transport, `WebTransport 异常关闭：${String(error)}`));
  }

  async connectSubscriberTransport() {
    const state = this.options.state();
    const session = state.session.response;
    if (!session) {
      throw new Error("missing session");
    }
    if (!session.endpoint) {
      throw new Error("missing media endpoint");
    }
    const generation = ++this.subscriberGeneration;
    this.options.resetVideoReception();
    state.transport.media.stats = undefined;
    // Detach before closing: the old connection's asynchronous close callback
    // must not schedule another reconnect while its replacement is opening.
    const previousTransport = this.connection;
    this.connection = undefined;
    this.subscriber?.close();
    this.subscriber = undefined;
    previousTransport?.close();
    const browserSession = this.options.browserSession();
    if (!browserSession) throw new Error("missing browser session");
    const media = await browserSession.connectMedia("subscriber");
    const transport = media.transport;
    this.connection = transport;
    if (generation !== this.subscriberGeneration) {
      transport.close();
      return;
    }
    const subscriber = await browserSession.openSubscriber({
      onObject: (object) => {
        if (generation !== this.subscriberGeneration) return;
        const receivedAtMs = performance.now() + performance.timeOrigin;
        state.counters.receivedObjects += 1;
        state.counters.receivedBytes += object.payloadLen;
        state.catalog.lastReceivedVideoTrack = state.catalog.selectedTrack;
        state.codec.latency.lastMs = latencySinceCaptureMs(object.captureTimestampUs, receivedAtMs);
        this.options.decodeMediaObject(object, receivedAtMs);
        this.options.scheduleMetricsRender();
      },
      onError: (error) => {
        if (generation === this.subscriberGeneration) {
          const detail = error as { source?: string; streamErrorCode?: number } | null;
          this.options.log(`观看接收循环退出：${String(error)} source=${detail?.source ?? "unknown"} code=${detail?.streamErrorCode ?? "unknown"}`);
          this.scheduleSubscriberReconnect();
        }
      },
    });
    this.subscriber = subscriber;
    const subscribedAlias = await subscriber.subscribeTrack(state.catalog.selectedTrack);
    const subscribeRequestId = subscriber.subscribeRequestId;
    if (generation !== this.subscriberGeneration) {
      transport.close();
      return;
    }
    this.videoWatchdog.progress(performance.now());
    this.observedPaintAt = state.video.lastPaintedFrameAt;
    if (this.healthTimer === undefined) this.healthTimer = setInterval(() => this.checkSubscriberHealth(), 500);
    void this.updateAudioSubscription();
    this.options.log(`WebTransport 观看连接已建立，MOQT SUBSCRIBE 已确认（alias=${subscribedAlias}）。`);
    this.updateStats();

    void subscriber.fetchJoining(subscribeRequestId).catch((error) => {
      if (generation === this.subscriberGeneration) {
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
    this.subscriberGeneration += 1;
    if (this.reconnectTimer !== undefined) clearTimeout(this.reconnectTimer);
    this.reconnectTimer = undefined;
    if (this.healthTimer !== undefined) clearInterval(this.healthTimer);
    this.healthTimer = undefined;
    this.stopAudioSubscription();
    this.subscriber?.close();
    this.subscriber = undefined;
  }

  async close(reason = "client stop") {
    this.stopSubscriberTracks();
    const publisher = this.publisher;
    this.publisher = undefined;
    await publisher?.close();
    this.connection?.close({ closeCode: 0, reason });
    this.connection = undefined;
    this.options.state().transport.media.stats = undefined;
  }

  closeOnPageExit() {
    this.stopSubscriberTracks();
    this.publisher?.close().catch(() => undefined);
    this.publisher = undefined;
    this.connection?.close({ closeCode: 0, reason: "page exit" });
    this.connection = undefined;
    this.options.state().transport.media.stats = undefined;
  }

  private stopAudioSubscription() {
    this.audioGeneration += 1;
    this.audioConnecting = false;
    this.audioSubscriber?.close();
    this.audioSubscriber = undefined;
    this.audioSubscriptionKey = undefined;
    this.options.state().catalog.pairedAudio = undefined;
    this.options.resetAudioReception();
  }

  async updateAudioSubscription() {
    const state = this.options.state();
    if (state.session.role !== "subscriber" || !["subscribing", "connecting_media"].includes(state.session.clientState)) return;
    const namespace = state.session.response?.namespace;
    const track = state.catalog.audioTracks.find((entry) => entry.namespace.publisher_id === namespace?.publisher_id &&
      entry.namespace.room_id === namespace?.room_id && entry.namespace.tenant_id === namespace?.tenant_id);
    if (!track) { if (this.audioSubscriber || this.audioConnecting) this.stopAudioSubscription(); return; }
    const key = JSON.stringify([track.namespace.tenant_id, track.namespace.room_id, track.namespace.publisher_id, track.track]);
    if ((this.audioConnecting || this.audioSubscriber) && this.audioSubscriptionKey === key) return;
    const browserSession = this.options.browserSession();
    if (!browserSession || performance.now() < this.audioRetryAt) return;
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
      subscriber = await browserSession.openIndependentSubscriber({
        onObject: (object) => {
          if (generation !== this.audioGeneration) return;
          this.audioReceivedAt = performance.now();
          state.counters.receivedObjects += 1;
          state.counters.receivedBytes += object.payloadLen;
          this.options.decodeMediaObject(object, performance.timeOrigin + performance.now());
          this.options.scheduleMetricsRender();
        },
        onError: failed,
      });
      if (generation !== this.audioGeneration) { subscriber.close(); return; }
      this.audioSubscriber = subscriber;
      await subscriber.subscribeTrack(track.track);
      if (generation !== this.audioGeneration) { subscriber.close(); return; }
      state.catalog.pairedAudio = track.track;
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
    if (state.session.clientState !== "subscribing") return;
    const now = performance.now();
    if (state.video.lastPaintedFrameAt !== this.observedPaintAt && state.video.lastPaintedFrameAt !== undefined) {
      this.observedPaintAt = state.video.lastPaintedFrameAt;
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
    if (state.session.role !== "subscriber") {
      return;
    }
    if (state.session.clientState !== "subscribing" && state.session.clientState !== "connecting_media") {
      return;
    }
    if (this.reconnectTimer !== undefined) {
      return;
    }
    setClientState(state, "reconnecting");
    this.options.render();
    this.reconnectTimer = window.setTimeout(() => {
      this.reconnectTimer = undefined;
      if (state.session.role !== "subscriber" || state.session.clientState !== "reconnecting") {
        return;
      }
      setClientState(state, "connecting_media");
      this.options.render();
      void this.connectSubscriberTransport().then(() => {
        if (state.session.clientState === "connecting_media") {
          setClientState(state, "subscribing");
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
    if (this.connection !== transport) {
      return;
    }
    this.connection = undefined;
    state.transport.media.stats = undefined;
    if (state.session.clientState === "reconnecting") {
      return;
    }
    if (state.session.role === "subscriber" && ["subscribing", "connecting_media"].includes(state.session.clientState)) {
      this.scheduleSubscriberReconnect();
      return;
    }
    if (state.session.clientState === "publishing") {
      setClientState(state, "closed");
      this.options.render();
    }
  }
}
