import {
  latencySinceCaptureMs,
  type BrowserPublisher,
  type BrowserSubscriber,
} from "@moqcast/web-sdk";
import { setClientState } from "../app/client-lifecycle";
import { MediaWatchdog } from "./media-watchdog";
import { AudioSubscriptionController } from "./transport/audio-subscription";
import { TransportMetricsController } from "./transport/metrics";
import type { MediaTransportControllerOptions } from "./transport/types";

export { createMediaTransportState } from "./transport/state";
export type { ClientTransportState, NetworkProbeSnapshot } from "./transport/state";

export class MediaTransportController {
  private publisher?: BrowserPublisher;
  private audioPublisher?: BrowserPublisher;
  private publisherGeneration = 0;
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
    this.audio = new AudioSubscriptionController(options);
    this.metrics = new TransportMetricsController({
      ...options,
      connection: () => this.connection,
    });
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
    const publisher = object.header.priority === "audio" ? this.audioPublisher : this.publisher;
    if (!publisher) throw new Error("missing SDK publisher");
    return publisher.send(object);
  }

  resetReliableTrackWriter(track: string, reason: string) {
    this.publisher?.resetReliableTrackWriter(track, reason);
  }

  async connectPublisherTransport() {
    const generation = ++this.publisherGeneration;
    const state = this.options.state();
    const session = state.session.response;
    if (!session) {
      throw new Error("missing session");
    }
    if (!session.endpoint) {
      throw new Error("missing media endpoint");
    }
    const previousPublisher = this.publisher;
    const previousAudio = this.audioPublisher;
    const previousTransport = this.connection;
    this.publisher = undefined;
    this.audioPublisher = undefined;
    this.connection = undefined;
    await Promise.all([previousPublisher?.close(), previousAudio?.close()]);
    previousTransport?.close();
    if (generation !== this.publisherGeneration) return;
    const browserSession = this.options.browserSession();
    if (!browserSession) throw new Error("missing browser session");
    const media = await browserSession.connectMedia("publisher");
    const transport = media.transport;
    if (generation !== this.publisherGeneration) {
      transport.close();
      return;
    }
    this.connection = transport;
    const publisherOptions = {
      datagramMaxAgeMs: 120,
      videoDeltaTransportMode: state.adaptation.video.deltaTransportMode,
      writeTimeoutMs: this.options.writeTimeoutMs(),
      reliableCompletion: "written" as const,
      onReliableError: (track: string, error: unknown) => {
        if (generation !== this.publisherGeneration || this.connection !== transport) return;
        this.options.log(`媒体流关闭失败：${String(error)}`);
        if (track === "camera/main/video") {
          state.adaptation.video.dropDeltasUntilKeyframe = true;
          state.adaptation.video.forceNextKeyframe = true;
        }
      },
      onSend: (result: { transport: "datagram" | "stream"; fallbackToStream: boolean }) => {
        if (result.transport === "datagram") {
          state.transport.sendPath.datagramPreferredObjects += 1;
        } else if (result.fallbackToStream) {
          state.transport.sendPath.datagramFallbackObjects += 1;
        } else {
          state.transport.sendPath.streamSentObjects += 1;
        }
      },
    };
    let video: BrowserPublisher | undefined;
    let audio: BrowserPublisher | undefined;
    try {
      video = await browserSession.openPublisher(publisherOptions);
      audio = await browserSession.openIndependentPublisher(publisherOptions);
      if (generation !== this.publisherGeneration) {
        await Promise.all([video.close(), audio.close()]);
        transport.close();
        return;
      }
      this.publisher = video;
      this.audioPublisher = audio;
      // Advertise only after both independent publications are accepted.
      await Promise.all([
        video.publishTrack("camera/main/video"),
        audio.publishTrack("microphone/main/audio"),
      ]);
      if (generation !== this.publisherGeneration) return;
    } catch (error) {
      await Promise.allSettled([video?.close(), audio?.close()]);
      if (this.connection === transport) this.connection = undefined;
      if (this.publisher === video) this.publisher = undefined;
      if (this.audioPublisher === audio) this.audioPublisher = undefined;
      transport.close();
      throw error;
    }
    this.options.markPublisherTracksReady();
    this.updateStats();
    this.options.log("WebTransport 已连接，Relay 已确认每条 track 的 MOQT PUBLISH。");

    transport.closed
      .then(() => this.handleTransportClosed(transport, "WebTransport 已关闭。"))
      .catch((error) =>
        this.handleTransportClosed(transport, `WebTransport 异常关闭：${String(error)}`),
      );
    const audioOwner = audio;
    const onAudioClosed = () => {
      if (this.audioPublisher === audioOwner && this.connection === transport) {
        transport.close();
        this.handleTransportClosed(transport, "音频发布连接已关闭。");
      }
    };
    void audio.connection.transport.closed.then(onAudioClosed, onAudioClosed);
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
          this.options.log(
            `观看接收循环退出：${String(error)} source=${detail?.source ?? "unknown"} code=${detail?.streamErrorCode ?? "unknown"}`,
          );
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
    if (this.healthTimer === undefined)
      this.healthTimer = setInterval(() => this.checkSubscriberHealth(), 500);
    void this.updateAudioSubscription();
    this.options.log(
      `WebTransport 观看连接已建立，MOQT SUBSCRIBE 已确认（alias=${subscribedAlias}）。`,
    );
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
    this.publisherGeneration += 1;
    this.stopSubscriberTracks();
    const publisher = this.publisher;
    const audio = this.audioPublisher;
    this.publisher = undefined;
    this.audioPublisher = undefined;
    await Promise.all([publisher?.close(), audio?.close()]);
    this.connection?.close({ closeCode: 0, reason });
    this.connection = undefined;
    this.options.state().transport.media.stats = undefined;
    this.options.state().transport.media.statsSupport = "unknown";
  }

  closeOnPageExit() {
    this.publisherGeneration += 1;
    this.stopSubscriberTracks();
    this.publisher?.close().catch(() => undefined);
    this.publisher = undefined;
    this.audioPublisher?.close().catch(() => undefined);
    this.audioPublisher = undefined;
    this.connection?.close({ closeCode: 0, reason: "page exit" });
    this.connection = undefined;
    this.options.state().transport.media.stats = undefined;
    this.options.state().transport.media.statsSupport = "unknown";
  }

  private checkSubscriberHealth() {
    const state = this.options.state();
    if (state.session.clientState !== "subscribing") return;
    const now = performance.now();
    if (
      state.video.lastPaintedFrameAt !== this.observedPaintAt &&
      state.video.lastPaintedFrameAt !== undefined
    ) {
      this.observedPaintAt = state.video.lastPaintedFrameAt;
      this.videoWatchdog.progress(now);
    }
    // RAF may be intentionally paused in background tabs; audio should keep playing.
    if (typeof document !== "undefined" && document.visibilityState === "hidden")
      this.videoWatchdog.progress(now);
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
    if (
      state.session.clientState !== "subscribing" &&
      state.session.clientState !== "connecting_media"
    ) {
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
      void this.connectSubscriberTransport()
        .then(() => {
          if (state.session.clientState === "connecting_media") {
            setClientState(state, "subscribing");
            this.options.render();
          }
        })
        .catch((error) => {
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
    if (
      state.session.role === "subscriber" &&
      ["subscribing", "connecting_media"].includes(state.session.clientState)
    ) {
      this.scheduleSubscriberReconnect();
      return;
    }
    if (state.session.clientState === "publishing") {
      const audio = this.audioPublisher;
      this.audioPublisher = undefined;
      void audio?.close().catch(() => undefined);
      setClientState(state, "closed");
      this.options.render();
    }
  }
}
