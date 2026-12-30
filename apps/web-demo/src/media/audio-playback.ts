import { latencySinceCaptureMs } from "@moqcast/web-sdk";
import type { ClientAppState } from "../app/client-state";

/** Stats sent by public/audio-jitter-worklet.js. */
type JitterStatsPacket = {
  type: "stats";
  queued_frames?: number;
  rendered_frames?: number;
  underflow_frames?: number;
  dropped_frames?: number;
  rebuffer_count?: number;
  target_ms?: number;
  playout_timestamp_us?: number;
  context_time: number;
};

export type AudioJitterStats = {
  queuedFrames: number;
  renderedFrames: number;
  underflowFrames: number;
  droppedFrames: number;
  rebufferCount?: number;
  targetMs?: number;
};

export type ClientAudioPlaybackState = {
  jitterState: "initializing" | "active" | "fallback" | "unsupported";
  jitterStats: AudioJitterStats;
  contextState: AudioContextState | "none";
  sampleRate?: number;
  playedFrames: number;
  lastPlayoutLatencyMs?: number;
  lastCaptureTimestampUs?: number;
  avSyncSkewMs?: number;
  avSyncCorrections: number;
  lastAvSyncCorrectionAt?: number;
};

export type AudioPlaybackState = Pick<ClientAppState, "audio" | "codec">;

export function createAudioPlaybackState(): ClientAudioPlaybackState {
  return {
    contextState: "none",
    jitterState: "unsupported",
    jitterStats: { queuedFrames: 0, renderedFrames: 0, underflowFrames: 0, droppedFrames: 0 },
    playedFrames: 0,
    avSyncCorrections: 0,
  };
}

export type AudioPlaybackOptions = {
  state: () => AudioPlaybackState;
  debugInterval: number;
  correctionMinIntervalMs: number;
  maxSkewMs: number;
  trimMs: number;
  log: (message: string) => void;
  debugMedia: (message: string) => void;
  shouldDebugMedia: (sequence: number, interval: number) => boolean;
  scheduleMetricsRender: () => void;
};

export class AudioPlayback {
  private context?: AudioContext;
  private gain?: GainNode;
  private jitterNode?: AudioWorkletNode;
  private playheadTime?: number;
  private readonly activeSources = new Set<AudioBufferSourceNode>();
  private playoutClock?: { timestampUs: number; contextTime: number };
  private latestVideoClock?: { timestampUs: number; receivedAt: number };
  private fallbackNextTimestampUs?: number;
  private initialization?: Promise<void>;

  constructor(private readonly options: AudioPlaybackOptions) {}

  ensureAudioContext() {
    const state = this.options.state();
    if (!this.context) {
      this.context = new AudioContext({
        latencyHint: "interactive",
      });
      const context = this.context;
      state.audio.sampleRate = context.sampleRate;
      context.addEventListener("statechange", () => {
        if (this.context !== context) return;
        state.audio.contextState = context.state;
        this.options.scheduleMetricsRender();
      });
      this.gain = context.createGain();
      this.gain.gain.value = 0.85;
      this.gain.connect(context.destination);
      this.playheadTime = context.currentTime + 0.04;
      this.initialization = this.initializeAudioJitterBuffer(context);
    }
    state.audio.contextState = this.context.state;
    return this.context;
  }

  async unlockAudioOutput() {
    const state = this.options.state();
    const audioContext = this.ensureAudioContext();
    if (audioContext.state === "suspended") {
      await audioContext.resume();
    }
    state.audio.contextState = audioContext.state;
    this.playheadTime = audioContext.currentTime + 0.04;
    await this.initialization;
    this.options.scheduleMetricsRender();
  }

  playDecodedAudio(audioData: AudioData) {
    const state = this.options.state();
    const audioContext = this.ensureAudioContext();
    try {
      if (audioContext.state !== "running") {
        state.audio.contextState = audioContext.state;
        return;
      }
      const captureTimestampUs = audioData.timestamp;
      state.audio.lastCaptureTimestampUs = captureTimestampUs;
      if (this.jitterNode) {
        const queuedMs = Math.round(
          (state.audio.jitterStats.queuedFrames / audioContext.sampleRate) * 1000,
        );
        // The worklet starts at a 40 ms target and then consumes the queue in
        // real time. This is a conservative playout estimate, used for QoE and
        // A/V drift detection rather than a clock reset.
        state.audio.lastPlayoutLatencyMs = latencySinceCaptureMs(captureTimestampUs) + queuedMs;
        const channels = Array.from({ length: audioData.numberOfChannels }, (_, channel) => {
          const samples = new Float32Array(audioData.numberOfFrames);
          audioData.copyTo(samples, { planeIndex: channel, format: "f32-planar" });
          return samples.buffer;
        });
        this.jitterNode.port.postMessage(
          {
            type: "audio",
            sampleRate: audioData.sampleRate,
            timestampUs: captureTimestampUs,
            channels,
          },
          channels,
        );
        state.audio.playedFrames += 1;
        this.updateAvSyncSkew();
        return;
      }
      const buffer = audioContext.createBuffer(
        audioData.numberOfChannels,
        audioData.numberOfFrames,
        audioData.sampleRate,
      );
      for (let channel = 0; channel < audioData.numberOfChannels; channel += 1) {
        audioData.copyTo(buffer.getChannelData(channel), {
          planeIndex: channel,
          format: "f32-planar",
        });
      }

      if (
        this.fallbackNextTimestampUs !== undefined &&
        captureTimestampUs < this.fallbackNextTimestampUs - 1000
      )
        return;
      const gapSeconds =
        this.fallbackNextTimestampUs === undefined
          ? 0
          : Math.max(0, (captureTimestampUs - this.fallbackNextTimestampUs) / 1_000_000);
      if ((this.playheadTime ?? 0) - audioContext.currentTime > 0.16 || gapSeconds > 0.06) {
        this.resetJitterBuffer();
      }
      const source = audioContext.createBufferSource();
      source.buffer = buffer;
      source.connect(this.gain ?? audioContext.destination);
      source.addEventListener("ended", () => {
        this.activeSources.delete(source);
        this.options.scheduleMetricsRender();
      });
      this.activeSources.add(source);

      const startAt = Math.max(
        audioContext.currentTime + 0.03,
        (this.playheadTime ?? audioContext.currentTime) + Math.min(gapSeconds, 0.06),
      );
      source.start(startAt);
      this.playheadTime = startAt + buffer.duration;
      this.fallbackNextTimestampUs = captureTimestampUs + buffer.duration * 1_000_000;
      this.playoutClock = { timestampUs: captureTimestampUs, contextTime: startAt };
      state.audio.lastPlayoutLatencyMs =
        latencySinceCaptureMs(captureTimestampUs) +
        Math.round((startAt - audioContext.currentTime) * 1000);
      state.audio.playedFrames += 1;
      this.updateAvSyncSkew();
      if (this.options.shouldDebugMedia(state.audio.playedFrames, this.options.debugInterval)) {
        this.options.debugMedia(
          `Audio playback: played=${state.audio.playedFrames} frames=${audioData.numberOfFrames} rate=${audioData.sampleRate} channels=${audioData.numberOfChannels} duration_ms=${Math.round(buffer.duration * 1000)} start_delay_ms=${Math.round((startAt - audioContext.currentTime) * 1000)} active=${this.activeSources.size}`,
        );
      }
    } finally {
      audioData.close();
    }
  }

  observeVideoFrame(timestampUs: number) {
    this.latestVideoClock = { timestampUs, receivedAt: performance.now() };
    this.updateAvSyncSkew();
  }

  updateAvSyncSkew() {
    const state = this.options.state();
    const context = this.context;
    const clock = this.playoutClock;
    const video = this.latestVideoClock;
    if (!context || !clock || !video || context.state !== "running") return;
    const sinceClock = context.currentTime - clock.contextTime;
    if (Math.abs(sinceClock) > 0.2 || performance.now() - video.receivedAt > 250) return;
    const outputDelay = context.outputLatency ?? context.baseLatency ?? 0;
    const audioTimestampUs = clock.timestampUs + (sinceClock - outputDelay) * 1_000_000;
    // Positive means the displayed video position trails the audible audio position.
    const skew = (audioTimestampUs - video.timestampUs) / 1000;
    state.audio.avSyncSkewMs = skew;
    state.audio.lastPlayoutLatencyMs = latencySinceCaptureMs(audioTimestampUs);
    const now = performance.now();
    if (
      !this.jitterNode ||
      (state.audio.lastAvSyncCorrectionAt !== undefined &&
        now - state.audio.lastAvSyncCorrectionAt < this.options.correctionMinIntervalMs)
    )
      return;
    const rate = Math.abs(skew) < 40 ? 1 : skew < 0 ? 1.01 : 0.99;
    this.jitterNode.port.postMessage({ type: "playback_rate", rate });
    state.audio.lastAvSyncCorrectionAt = now;
    if (rate !== 1) state.audio.avSyncCorrections++;
  }

  resetJitterBuffer() {
    const state = this.options.state();
    this.jitterNode?.port.postMessage({ type: "reset" });
    for (const source of this.activeSources) {
      try {
        source.stop();
      } catch {
        /* Already ended. */
      }
    }
    this.activeSources.clear();
    this.playheadTime = this.context ? this.context.currentTime + 0.04 : undefined;
    state.audio.jitterStats = {
      queuedFrames: 0,
      renderedFrames: 0,
      underflowFrames: 0,
      droppedFrames: 0,
    };
    state.audio.lastPlayoutLatencyMs = undefined;
    state.audio.avSyncSkewMs = undefined;
    this.playoutClock = undefined;
    this.latestVideoClock = undefined;
    this.fallbackNextTimestampUs = undefined;
  }

  async stop(stopTracks: boolean) {
    this.resetJitterBuffer();
    const state = this.options.state();
    this.activeSources.forEach((source) => {
      try {
        source.stop();
      } catch {
        // Source may already have ended.
      }
    });
    this.activeSources.clear();

    if (this.context && stopTracks) {
      this.jitterNode?.disconnect();
      this.jitterNode = undefined;
      try {
        await this.context.close();
      } catch {
        // AudioContext may already be closed.
      }
      this.context = undefined;
      this.gain = undefined;
      state.audio.contextState = "none";
      state.audio.sampleRate = undefined;
      this.playheadTime = undefined;
      state.audio.jitterState = "unsupported";
    }
  }

  private async initializeAudioJitterBuffer(audioContext: AudioContext) {
    const state = this.options.state();
    if (!audioContext.audioWorklet) {
      state.audio.jitterState = "unsupported";
      return;
    }
    state.audio.jitterState = "initializing";
    try {
      await audioContext.audioWorklet.addModule("/audio-jitter-worklet.js");
      if (this.context !== audioContext) return;
      const node = new AudioWorkletNode(audioContext, "moqcast-audio-jitter", {
        outputChannelCount: [2],
      });
      node.port.onmessage = ({ data }: MessageEvent<JitterStatsPacket>) => {
        if (data.type !== "stats" || this.jitterNode !== node) return;
        this.playoutClock =
          data.playout_timestamp_us !== undefined && Number.isFinite(data.playout_timestamp_us)
            ? { timestampUs: data.playout_timestamp_us, contextTime: data.context_time }
            : undefined;
        state.audio.jitterStats = {
          queuedFrames: data.queued_frames ?? 0,
          renderedFrames: data.rendered_frames ?? 0,
          underflowFrames: data.underflow_frames ?? 0,
          droppedFrames: data.dropped_frames ?? 0,
          rebufferCount: data.rebuffer_count ?? 0,
          targetMs: data.target_ms ?? 40,
        };
        this.options.scheduleMetricsRender();
      };
      node.connect(this.gain ?? audioContext.destination);
      this.jitterNode = node;
      state.audio.jitterState = "active";
      this.options.log("AudioWorklet jitter buffer enabled (adaptive 40–100 ms, maximum 160 ms).");
    } catch (error) {
      state.audio.jitterState = "fallback";
      this.options.log(`AudioWorklet unavailable. Using AudioBufferSourceNode: ${String(error)}`);
    }
  }
}
