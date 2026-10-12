import { latencySinceCaptureMs, type BrowserPublisher, type BrowserSubscriber } from "@moqcast/web-sdk";
import { setClientState } from "../app/client-lifecycle";
import { MediaWatchdog } from "./media-watchdog";
import { AudioSubscriptionController } from "./transport/audio-subscription";
import { TransportMetricsController } from "./transport/metrics";
import type { MediaTransportControllerOptions } from "./transport/types";

export { createMediaTransportState } from "./transport/state";
export type { ClientTransportState, NetworkProbeSnapshot } from "./transport/state";

export class MediaTransportController {
  private publisher?: BrowserPublisher;
  private subscriber?: BrowserSubscriber;
  private connection?: WebTransport;
  private reconnectTimer?: number;
  private subscriberGeneration = 0;
  private readonly audio: AudioSubscriptionController;
  private readonly metrics: TransportMetricsController;
  private healthTimer?: ReturnType<typeof setInterval>;
  private readonly videoWatchdog = new MediaWatchdog();
  private observedPaintAt?: number;

  constructor(private readonly options: MediaTransportControllerOptions) {
    this.audio = new AudioSubscriptionController({ ...options, subscriber: () => this.subscriber });
    this.metrics = new TransportMetricsController({ ...options, connection: () => this.connection });
  }

  probeSignalingHealth(signalingBaseUrl: string) {
    return this.metrics.probeSignalingHealth(signalingBaseUrl);
  }
  updateStats() {
    this.metrics.updateStats();
  }
  updateAudioSubscription() {
    return this.audio.updateAudioSubscription();
  }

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
    state.transport.media.statsSupport = "unknown";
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
    this.audio.stopAudioSubscription();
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
    this.options.state().transport.media.statsSupport = "unknown";
  }

  closeOnPageExit() {
    this.stopSubscriberTracks();
    this.publisher?.close().catch(() => undefined);
    this.publisher = undefined;
    this.connection?.close({ closeCode: 0, reason: "page exit" });
    this.connection = undefined;
    this.options.state().transport.media.stats = undefined;
    this.options.state().transport.media.statsSupport = "unknown";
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
    this.audio.checkHealth(now);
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
    state.transport.media.statsSupport = "unknown";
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
