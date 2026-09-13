import { AudioPlayback } from "./audio-playback";
import type { ConnectionConfig } from "./client-config";
import type { ClientAppState } from "./client-state";
import { MediaCaptureController } from "./media-capture";
import { MediaCodecsController } from "./media-codecs";
import { MediaTransportController } from "./media-transport-controller";
import { SessionSignalingController } from "./session-signaling-controller";
import { transportModeLabel } from "./video-profiles";
import { VideoRenderer } from "./video-renderer";

type MediaPipelineOptions = {
  state: () => ClientAppState;
  config: () => ConnectionConfig;
  mediaCapture: MediaCaptureController;
  mediaCodecs: MediaCodecsController;
  mediaTransport: MediaTransportController;
  audioPlayback: AudioPlayback;
  videoRenderer: VideoRenderer;
  sessionSignaling: () => SessionSignalingController;
  saveConnectionConfig: (options?: { silent?: boolean; forceStateSync?: boolean }) => void;
  log: (message: string) => void;
  render: () => void;
};

export class MediaPipelineController {
  constructor(private readonly options: MediaPipelineOptions) {}

  async startPreview() {
    await this.options.mediaCapture.startPreview();
  }

  releaseLocalStream() {
    this.options.mediaCapture.releaseLocalStream();
  }

  async publish() {
    const state = this.options.state();
    const config = this.options.config();
    try {
      if (state.session.clientState === "publishing" || state.session.clientState === "subscribing") {
        await this.stop(false);
      }
      this.options.saveConnectionConfig({ silent: true, forceStateSync: true });
      if (!state.capture.localStream || state.capture.localStreamSource !== config.publishSource) {
        await this.startPreview();
      }

      await this.options.sessionSignaling().createSession("publisher");
      state.session.clientState = "connecting_media";
      await this.options.mediaTransport.connectPublisherTransport();
      state.session.clientState = "publishing";
      state.adaptation.video.deltaTransportMode = config.videoDeltaTransportMode;
      state.transport.sendPath.datagramPreferredObjects = 0;
      state.transport.sendPath.datagramFallbackObjects = 0;
      state.transport.sendPath.streamSentObjects = 0;
      state.adaptation.congestion.lastSummaryAt = undefined;
      await this.options.mediaCodecs.startVideoEncoder();
      try {
        await this.options.mediaCodecs.startAudioEncoder();
      } catch (error) {
        await this.options.mediaCodecs.stopAudioEncoder();
        this.options.log(`音频发布不可用，视频继续发布：${String(error)}`);
      }
      this.options.log(`开始编码音视频并通过 WebTransport 发送 MoqCast object，视频 delta=${transportModeLabel(state.adaptation.video.deltaTransportMode)}。`);
      this.options.render();
    } catch (error) {
      state.session.clientState = "failed";
      this.options.log(`发布启动失败：${String(error)}`);
      this.options.render();
      throw error;
    }
  }

  async subscribe() {
    const state = this.options.state();
    try {
      if (state.session.clientState === "publishing" || state.session.clientState === "subscribing") {
        await this.stop(false);
      }
      this.resetReceiveMetrics();
      await this.options.audioPlayback.unlockAudioOutput();
      await this.options.sessionSignaling().createSession("subscriber");
      await this.options.sessionSignaling().bindSubscriberSessionToDiscoveredTrack();
      state.session.clientState = "connecting_media";
      state.codec.video.subscribeStartedAt = performance.now();
      state.codec.video.firstFrameMs = undefined;
      state.codec.video.waitingForKeyframe = true;
      await this.options.mediaTransport.connectSubscriberTransport();
      state.session.clientState = "subscribing";
      void this.options.mediaTransport.updateAudioSubscription();
      this.options.log("开始通过 WebTransport 接收 Relay 下发的 MoqCast object。");
      this.options.render();
    } catch (error) {
      state.session.clientState = "failed";
      this.options.log(`观看启动失败：${String(error)}`);
      this.options.render();
      throw error;
    }
  }

  async stop(stopTracks: boolean) {
    const state = this.options.state();
    state.session.clientState = "closed";
    this.options.mediaTransport.stopSubscriberTracks();
    this.options.sessionSignaling().closeSignalingSocket();
    await this.options.sessionSignaling().closeSignalingSession();
    while (state.publisherSend.queue.drainActive) {
      await new Promise((resolve) => window.setTimeout(resolve, 10));
    }

    await this.options.mediaCodecs.stop();
    await this.options.audioPlayback.stop(stopTracks);

    await state.transport.publisher.handle?.close();
    state.transport.publisher.handle = undefined;
    state.transport.subscriber.handle?.close();
    state.transport.subscriber.handle = undefined;
    state.transport.media.connection?.close({ closeCode: 0, reason: "client stop" });
    state.transport.media.connection = undefined;

    this.options.sessionSignaling().closeSignalingSocket();

    if (stopTracks) {
      this.releaseLocalStream();
    }

    this.options.videoRenderer.closeLatestFrame();
    this.resetStoppedState(stopTracks);
    this.options.log(stopTracks ? "已停止发布/观看并释放设备。" : "已停止发布/观看。");
    state.session.clientState = stopTracks ? "idle" : "closed";
    this.options.render();
  }

  closeOnPageExit() {
    const state = this.options.state();
    try {
      state.session.clientState = "closed";
      this.options.mediaTransport.stopSubscriberTracks();
      this.options.sessionSignaling().closeSignalingSocket();
      state.publisherSend.queue.items = [];
      state.adaptation.video.dropDeltasUntilKeyframe = false;
      state.transport.publisher.handle?.close().catch(() => undefined);
      state.transport.publisher.handle = undefined;
      state.transport.subscriber.handle?.close();
      state.transport.subscriber.handle = undefined;
      state.transport.media.connection?.close({ closeCode: 0, reason: "page exit" });
      state.transport.media.connection = undefined;
      this.releaseLocalStream();
    } catch {
      // The browser may already be tearing down page resources.
    }
  }

  private resetReceiveMetrics() {
    const state = this.options.state();
    this.options.mediaCodecs.resetVideoReception();
    state.counters.receivedObjects = 0;
    state.counters.receivedBytes = 0;
    state.counters.receiveBufferedBytes = 0;
    state.codec.video.decodedFrames = 0;
    state.counters.paintedFrames = 0;
    state.codec.video.decodeErrors = 0;
    state.codec.audio.decodeErrors = 0;
    state.counters.receivedAudioObjects = 0;
    state.counters.receivedAudioBytes = 0;
    state.codec.audio.decodedFrames = 0;
    state.audio.playedFrames = 0;
    state.audio.jitterStats = { queuedFrames: 0, renderedFrames: 0, underflowFrames: 0, droppedFrames: 0 };
    state.telemetry.audioJitter.lastReportedUnderflowFrames = 0;
    state.telemetry.audioJitter.lastReportedDroppedFrames = 0;
    state.codec.audio.lastConfig = undefined;
    this.options.audioPlayback.resetJitterBuffer();
    state.codec.video.firstFrameMs = undefined;
    state.codec.latency.lastMs = undefined;
    state.codec.latency.lastReceiveMs = undefined;
    state.codec.latency.lastReceiveToDecodeMs = undefined;
    state.codec.latency.lastDecodeMs = undefined;
    state.codec.latency.lastPaintMs = undefined;
    state.codec.latency.lastDecodeToPaintMs = undefined;
    state.audio.lastPlayoutLatencyMs = undefined;
    state.audio.lastCaptureTimestampUs = undefined;
    state.audio.avSyncSkewMs = undefined;
    state.audio.avSyncCorrections = 0;
    state.audio.lastAvSyncCorrectionAt = undefined;
    try {
      state.codec.audio.decoder?.close();
    } catch {
      // Decoder may already be closed.
    }
    state.codec.audio.decoder = undefined;
    state.codec.audio.decoderConfig = undefined;
    state.catalog.lastReceivedVideoTrack = undefined;
    this.options.videoRenderer.reset();
  }

  private resetStoppedState(stopTracks: boolean) {
    const state = this.options.state();
    const config = this.options.config();
    state.publisherSend.pending.objects = 0;
    state.publisherSend.pending.bytes = 0;
    state.publisherSend.queue.items = [];
    state.publisherSend.queue.drainActive = false;
    state.publisherSend.pending.maxObjects = 0;
    state.publisherSend.write.lastMs = undefined;
    state.publisherSend.write.p50Ms = 0;
    state.publisherSend.write.p95Ms = 0;
    state.publisherSend.write.maxMs = 0;
    state.publisherSend.write.samples = [];
    state.adaptation.congestion.current = "normal";
    state.adaptation.congestion.since = performance.now();
    state.adaptation.congestion.candidateState = undefined;
    state.adaptation.congestion.candidateSince = performance.now();
    state.adaptation.congestion.lastObjectAgeMs = undefined;
    state.adaptation.congestion.maxObjectAgeMs = 0;
    state.adaptation.profile.current = config.videoProfile;
    state.adaptation.profile.useConfiguredSettings = true;
    state.adaptation.video.deltaTransportMode = config.videoDeltaTransportMode;
    state.adaptation.profile.since = performance.now();
    state.adaptation.profile.transitionCount = 0;
    state.adaptation.recovery.healthySince = undefined;
    state.adaptation.recovery.healthyScore = 0;
    state.adaptation.profile.lastChangeDrops = state.publisherSend.drops.objects;
    state.adaptation.profile.lastChangePlaybackGaps = state.adaptation.video.decodeGapCount;
    state.adaptation.profile.lastChangeRemoteAdaptations = state.telemetry.qoe.adaptationRequestsReceived;
    state.adaptation.video.forceNextKeyframe = false;
    state.adaptation.video.dropDeltasUntilKeyframe = false;
    state.telemetry.keyframe.sent = 0;
    state.telemetry.keyframe.received = 0;
    state.telemetry.keyframe.lastRequestAt = undefined;
    state.telemetry.qoe.reportsSent = 0;
    state.telemetry.qoe.reportsReceived = 0;
    state.telemetry.qoe.adaptationRequestsReceived = 0;
    state.telemetry.qoe.lastReportAt = undefined;
    state.telemetry.remote.lastAdaptationAt = undefined;
    state.telemetry.remote.congestionState = undefined;
    state.telemetry.remote.congestionReason = undefined;
    state.counters.receiveBufferedBytes = 0;
    state.codec.video.waitingForKeyframe = true;
    state.audio.playheadTime = undefined;
    state.transport.sendPath.datagramPreferredObjects = 0;
    state.transport.sendPath.datagramFallbackObjects = 0;
    state.transport.sendPath.streamSentObjects = 0;
    state.adaptation.video.decodeGapCount = 0;
    state.adaptation.video.decodeMaxGapMs = 0;
    state.publisherSend.video.lastPaintedFrameAt = undefined;
    state.adaptation.congestion.lastSummaryAt = undefined;
    state.adaptation.congestion.candidateState = undefined;
    state.adaptation.congestion.candidateSince = performance.now();
    state.session.clientState = stopTracks ? "idle" : "closed";
  }
}
