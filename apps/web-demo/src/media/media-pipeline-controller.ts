import { AudioPlayback } from "./audio-playback";
import type { ConnectionConfig } from "../app/client-config";
import type { ClientAppState } from "../app/client-state";
import { setClientState } from "../app/client-lifecycle";
import { MediaCaptureController } from "./media-capture";
import { MediaCodecsController } from "./media-codecs";
import { MediaTransportController } from "./media-transport-controller";
import type { PublisherSendController } from "./publisher-send-controller";
import { SessionSignalingController } from "../session/session-signaling-controller";
import { transportModeLabel } from "./video-profiles";
import { VideoRenderer } from "./video-renderer";

type MediaPipelineOptions = {
  state: () => ClientAppState;
  config: () => ConnectionConfig;
  mediaCapture: MediaCaptureController;
  mediaCodecs: MediaCodecsController;
  mediaTransport: MediaTransportController;
  publisherSend: PublisherSendController;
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
      if (
        state.session.clientState === "publishing" ||
        state.session.clientState === "subscribing"
      ) {
        await this.stop(false);
      }
      this.options.saveConnectionConfig({ silent: true, forceStateSync: true });
      if (
        !state.capture.hasLocalStream ||
        state.capture.localStreamSource !== config.publishSource
      ) {
        await this.startPreview();
      }

      await this.options.sessionSignaling().createSession("publisher");
      setClientState(state, "connecting_media");
      await this.options.mediaTransport.connectPublisherTransport();
      setClientState(state, "publishing");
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
        this.options.log(`Audio unavailable. Continuing with video only: ${String(error)}`);
      }
      this.options.log(
        `Publishing media objects over WebTransport. Video delta mode: ${transportModeLabel(state.adaptation.video.deltaTransportMode)}.`,
      );
      this.options.render();
    } catch (error) {
      setClientState(state, "failed");
      this.options.log(`Could not start publishing: ${String(error)}`);
      this.options.render();
      throw error;
    }
  }

  async subscribe() {
    const state = this.options.state();
    try {
      if (
        state.session.clientState === "publishing" ||
        state.session.clientState === "subscribing"
      ) {
        await this.stop(false);
      }
      this.resetReceiveMetrics();
      await this.options.audioPlayback.unlockAudioOutput();
      await this.options.sessionSignaling().createSession("subscriber");
      await this.options.sessionSignaling().bindSubscriberSessionToDiscoveredTrack();
      setClientState(state, "connecting_media");
      state.codec.video.subscribeStartedAt = performance.now();
      state.codec.video.firstFrameMs = undefined;
      state.codec.video.waitingForKeyframe = true;
      await this.options.mediaTransport.connectSubscriberTransport();
      setClientState(state, "subscribing");
      void this.options.mediaTransport.updateAudioSubscription();
      this.options.log("Receiving media objects from the relay over WebTransport.");
      this.options.render();
    } catch (error) {
      setClientState(state, "failed");
      this.options.log(`Could not start playback: ${String(error)}`);
      this.options.render();
      throw error;
    }
  }

  async stop(stopTracks: boolean) {
    const state = this.options.state();
    setClientState(state, "closed");
    this.options.mediaTransport.stopSubscriberTracks();
    this.options.sessionSignaling().closeSignalingSocket();
    await this.options.sessionSignaling().closeSignalingSession();
    await this.options.publisherSend.waitForIdle();

    await this.options.mediaCodecs.stop();
    await this.options.audioPlayback.stop(stopTracks);

    await this.options.mediaTransport.close();

    this.options.sessionSignaling().closeSignalingSocket();

    if (stopTracks) {
      this.releaseLocalStream();
    }

    this.options.videoRenderer.closeLatestFrame();
    this.resetStoppedState(stopTracks);
    this.options.log(stopTracks ? "Stream stopped and devices released." : "Stream stopped.");
    setClientState(state, stopTracks ? "idle" : "closed");
    this.options.render();
  }

  closeOnPageExit() {
    const state = this.options.state();
    try {
      setClientState(state, "closed");
      this.options.mediaTransport.stopSubscriberTracks();
      this.options.sessionSignaling().closeSignalingSocket();
      this.options.publisherSend.clearQueue();
      state.adaptation.video.dropDeltasUntilKeyframe = false;
      this.options.mediaTransport.closeOnPageExit();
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
    state.audio.jitterStats = {
      queuedFrames: 0,
      renderedFrames: 0,
      underflowFrames: 0,
      droppedFrames: 0,
    };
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
    this.options.mediaCodecs.resetAudioReception();
    state.catalog.lastReceivedVideoTrack = undefined;
    this.options.videoRenderer.reset();
  }

  private resetStoppedState(stopTracks: boolean) {
    const state = this.options.state();
    const config = this.options.config();
    state.publisherSend.pending.objects = 0;
    state.publisherSend.pending.bytes = 0;
    this.options.publisherSend.clearQueue();
    state.publisherSend.pending.maxObjects = 0;
    state.publisherSend.write.lastMs = undefined;
    state.publisherSend.write.p50Ms = 0;
    state.publisherSend.write.p95Ms = 0;
    state.publisherSend.write.maxMs = 0;
    state.adaptation.congestion.current = "normal";
    state.adaptation.congestion.since = performance.now();
    state.adaptation.congestion.candidateState = undefined;
    state.adaptation.congestion.candidateSince = performance.now();
    state.adaptation.congestion.lastObjectAgeMs = undefined;
    state.adaptation.congestion.maxObjectAgeMs = 0;
    state.adaptation.profile.current = config.videoProfile;
    state.adaptation.profile.initial = config.videoProfile;
    state.adaptation.profile.remote = undefined;
    state.adaptation.profile.probe = undefined;
    state.adaptation.profile.retryLimit = undefined;
    state.adaptation.profile.useConfiguredSettings = true;
    state.adaptation.profile.negotiatedInitial = undefined;
    state.adaptation.video.deltaTransportMode = config.videoDeltaTransportMode;
    state.adaptation.rateControl.mode = config.rateControlMode;
    state.adaptation.rateControl.estimate = undefined;
    state.adaptation.profile.since = performance.now();
    state.adaptation.profile.transitionCount = 0;
    state.adaptation.recovery.healthySince = undefined;
    state.adaptation.recovery.consecutiveUpgrades = 0;
    state.adaptation.recovery.recoveringFromStall = false;
    state.adaptation.recovery.healthyScore = 0;
    state.adaptation.profile.lastChangeDrops = state.publisherSend.drops.objects;
    state.adaptation.profile.lastChangePlaybackGaps = state.adaptation.video.decodeGapCount;
    state.adaptation.profile.lastChangeRemoteAdaptations =
      state.telemetry.qoe.adaptationRequestsReceived;
    state.adaptation.video.forceNextKeyframe = false;
    state.adaptation.video.dropDeltasUntilKeyframe = false;
    state.telemetry.keyframe.sent = 0;
    state.telemetry.keyframe.received = 0;
    state.telemetry.keyframe.lastRequestAt = undefined;
    state.telemetry.qoe.reportsSent = 0;
    state.telemetry.qoe.adaptationRequestsReceived = 0;
    state.telemetry.qoe.lastReportAt = undefined;
    state.telemetry.remote.lastAdaptationAt = undefined;
    state.telemetry.remote.congestionState = undefined;
    state.telemetry.remote.congestionReason = undefined;
    state.counters.receiveBufferedBytes = 0;
    state.codec.video.waitingForKeyframe = true;
    state.transport.sendPath.datagramPreferredObjects = 0;
    state.transport.sendPath.datagramFallbackObjects = 0;
    state.transport.sendPath.streamSentObjects = 0;
    state.adaptation.video.decodeGapCount = 0;
    state.adaptation.video.decodeMaxGapMs = 0;
    state.video.lastPaintedFrameAt = undefined;
    state.adaptation.congestion.lastSummaryAt = undefined;
    state.adaptation.congestion.candidateState = undefined;
    state.adaptation.congestion.candidateSince = performance.now();
    setClientState(state, stopTracks ? "idle" : "closed");
  }
}
