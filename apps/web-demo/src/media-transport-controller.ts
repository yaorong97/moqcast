import {
  latencySinceCaptureMs,
  type BrowserPublisher,
  type BrowserSubscriber,
  type DecodedMoqtObject,
  type MoqCastBrowserSession,
  type SessionResponse,
} from "@moqcast/web-sdk";
import type { VideoDeltaTransportMode } from "./app-config";
import type { ClientState } from "./demo-state";

type MediaTransportState = {
  clientState: ClientState;
  sessionRole?: "publisher" | "subscriber";
  session?: SessionResponse;
  browserSession?: MoqCastBrowserSession;
  publisher?: BrowserPublisher;
  subscriber?: BrowserSubscriber;
  mediaTransport?: WebTransport;
  mediaTransportStats?: unknown;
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
  updateMediaTransportStats: (transport?: WebTransport) => void;
  render: () => void;
  scheduleMetricsRender: () => void;
  log: (message: string) => void;
  subscriberReconnectDelayMs: number;
};

export class MediaTransportController {
  constructor(private readonly options: MediaTransportControllerOptions) {}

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
    this.options.updateMediaTransportStats(transport);
    this.options.log("WebTransport 已连接，等待每条 track 的 MOQT PUBLISH。");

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
          this.options.log(`观看接收循环退出：${String(error)}`);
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
    this.options.updateMediaTransportStats(transport);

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
