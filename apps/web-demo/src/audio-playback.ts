import { latencySinceCaptureMs } from "@moqcast/web-sdk";

export type AudioJitterStats = {
  queuedFrames: number;
  renderedFrames: number;
  underflowFrames: number;
  droppedFrames: number;
  rebufferCount?: number;
  targetMs?: number;
};

export type AudioPlaybackState = {
  audioContext?: AudioContext;
  audioGain?: GainNode;
  audioJitterNode?: AudioWorkletNode;
  audioJitterState: "initializing" | "active" | "fallback" | "unsupported";
  audioJitterStats: AudioJitterStats;
  audioContextState: AudioContextState | "none";
  audioPlayheadTime?: number;
  activeAudioSources: Set<AudioBufferSourceNode>;
  playedAudioFrames: number;
  lastAudioCaptureTimestampUs?: number;
  lastAudioPlayoutLatencyMs?: number;
  lastPaintLatencyMs?: number;
  avSyncSkewMs?: number;
  avSyncCorrections: number;
  lastAvSyncCorrectionAt?: number;
};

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
  private playoutClock?: { timestampUs: number; contextTime: number };
  private latestVideoClock?: { timestampUs: number; receivedAt: number };
  private fallbackNextTimestampUs?: number;
  private initialization?: Promise<void>;

  constructor(private readonly options: AudioPlaybackOptions) {}

  ensureAudioContext() {
    const state = this.options.state();
    if (!state.audioContext) {
      state.audioContext = new AudioContext({
        latencyHint: "interactive",
      });
      state.audioContext.addEventListener("statechange", () => {
        state.audioContextState = state.audioContext?.state ?? "none";
        this.options.scheduleMetricsRender();
      });
      state.audioGain = state.audioContext.createGain();
      state.audioGain.gain.value = 0.85;
      state.audioGain.connect(state.audioContext.destination);
      state.audioPlayheadTime = state.audioContext.currentTime + 0.04;
      this.initialization = this.initializeAudioJitterBuffer(state.audioContext);
    }
    state.audioContextState = state.audioContext.state;
    return state.audioContext;
  }

  async unlockAudioOutput() {
    const state = this.options.state();
    const audioContext = this.ensureAudioContext();
    if (audioContext.state === "suspended") {
      await audioContext.resume();
    }
    state.audioContextState = audioContext.state;
    state.audioPlayheadTime = audioContext.currentTime + 0.04;
    await this.initialization;
    this.options.scheduleMetricsRender();
  }

  playDecodedAudio(audioData: AudioData) {
    const state = this.options.state();
    const audioContext = this.ensureAudioContext();
    try {
      if (audioContext.state !== "running") {
        state.audioContextState = audioContext.state;
        return;
      }
      const captureTimestampUs = audioData.timestamp;
      state.lastAudioCaptureTimestampUs = captureTimestampUs;
      if (state.audioJitterNode) {
        const queuedMs = Math.round(
          (state.audioJitterStats.queuedFrames / audioContext.sampleRate) * 1000,
        );
        // The worklet starts at a 40 ms target and then consumes the queue in
        // real time. This is a conservative playout estimate, used for QoE and
        // A/V drift detection rather than a clock reset.
        state.lastAudioPlayoutLatencyMs = latencySinceCaptureMs(captureTimestampUs) + queuedMs;
        const channels = Array.from({ length: audioData.numberOfChannels }, (_, channel) => {
          const samples = new Float32Array(audioData.numberOfFrames);
          audioData.copyTo(samples, { planeIndex: channel, format: "f32-planar" });
          return samples.buffer;
        });
        state.audioJitterNode.port.postMessage(
          { type: "audio", sampleRate: audioData.sampleRate, timestampUs: captureTimestampUs, channels },
          channels,
        );
        state.playedAudioFrames += 1;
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

      if (this.fallbackNextTimestampUs !== undefined && captureTimestampUs < this.fallbackNextTimestampUs - 1000) return;
      const gapSeconds = this.fallbackNextTimestampUs === undefined ? 0 : Math.max(0, (captureTimestampUs - this.fallbackNextTimestampUs) / 1_000_000);
      if ((state.audioPlayheadTime ?? 0) - audioContext.currentTime > 0.16 || gapSeconds > 0.06) {
        this.resetJitterBuffer();
      }
      const source = audioContext.createBufferSource();
      source.buffer = buffer;
      source.connect(state.audioGain ?? audioContext.destination);
      source.addEventListener("ended", () => {
        state.activeAudioSources.delete(source);
        this.options.scheduleMetricsRender();
      });
      state.activeAudioSources.add(source);

      const startAt = Math.max(
        audioContext.currentTime + 0.03,
        (state.audioPlayheadTime ?? audioContext.currentTime) + Math.min(gapSeconds, 0.06),
      );
      source.start(startAt);
      state.audioPlayheadTime = startAt + buffer.duration;
      this.fallbackNextTimestampUs = captureTimestampUs + buffer.duration * 1_000_000;
      this.playoutClock = { timestampUs: captureTimestampUs, contextTime: startAt };
      state.lastAudioPlayoutLatencyMs =
        latencySinceCaptureMs(captureTimestampUs) + Math.round((startAt - audioContext.currentTime) * 1000);
      state.playedAudioFrames += 1;
      this.updateAvSyncSkew();
      if (this.options.shouldDebugMedia(state.playedAudioFrames, this.options.debugInterval)) {
        this.options.debugMedia(
          `音频播放：played=${state.playedAudioFrames} frames=${audioData.numberOfFrames} rate=${audioData.sampleRate} channels=${audioData.numberOfChannels} duration_ms=${Math.round(buffer.duration * 1000)} start_delay_ms=${Math.round((startAt - audioContext.currentTime) * 1000)} active=${state.activeAudioSources.size}`,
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
    const context = state.audioContext;
    const clock = this.playoutClock;
    const video = this.latestVideoClock;
    if (!context || !clock || !video || context.state !== "running") return;
    const sinceClock = context.currentTime - clock.contextTime;
    if (Math.abs(sinceClock) > 0.2 || performance.now() - video.receivedAt > 250) return;
    const outputDelay = context.outputLatency ?? context.baseLatency ?? 0;
    const audioTimestampUs = clock.timestampUs + (sinceClock - outputDelay) * 1_000_000;
    // Positive means the displayed video position trails the audible audio position.
    const skew = (audioTimestampUs - video.timestampUs) / 1000;
    state.avSyncSkewMs = skew;
    state.lastAudioPlayoutLatencyMs = latencySinceCaptureMs(audioTimestampUs);
    const now = performance.now();
    if (!state.audioJitterNode || (state.lastAvSyncCorrectionAt !== undefined && now - state.lastAvSyncCorrectionAt < this.options.correctionMinIntervalMs)) return;
    const rate = Math.abs(skew) < 40 ? 1 : skew < 0 ? 1.01 : 0.99;
    state.audioJitterNode.port.postMessage({ type: "playback_rate", rate });
    state.lastAvSyncCorrectionAt = now;
    if (rate !== 1) state.avSyncCorrections++;
  }

  resetJitterBuffer() {
    const state = this.options.state();
    state.audioJitterNode?.port.postMessage({ type: "reset" });
    for (const source of state.activeAudioSources) {
      try { source.stop(); } catch { /* Already ended. */ }
    }
    state.activeAudioSources.clear();
    state.audioPlayheadTime = state.audioContext ? state.audioContext.currentTime + 0.04 : undefined;
    state.audioJitterStats = { queuedFrames: 0, renderedFrames: 0, underflowFrames: 0, droppedFrames: 0 };
    state.lastAudioPlayoutLatencyMs = undefined;
    state.avSyncSkewMs = undefined;
    this.playoutClock = undefined;
    this.latestVideoClock = undefined;
    this.fallbackNextTimestampUs = undefined;
  }

  async stop(stopTracks: boolean) {
    this.resetJitterBuffer();
    const state = this.options.state();
    state.activeAudioSources.forEach((source) => {
      try {
        source.stop();
      } catch {
        // Source may already have ended.
      }
    });
    state.activeAudioSources.clear();

    if (state.audioContext && stopTracks) {
      state.audioJitterNode?.disconnect();
      state.audioJitterNode = undefined;
      try {
        await state.audioContext.close();
      } catch {
        // AudioContext may already be closed.
      }
      state.audioContext = undefined;
      state.audioGain = undefined;
      state.audioContextState = "none";
      state.audioPlayheadTime = undefined;
      state.audioJitterState = "unsupported";
    }
  }

  private async initializeAudioJitterBuffer(audioContext: AudioContext) {
    const state = this.options.state();
    if (!audioContext.audioWorklet) {
      state.audioJitterState = "unsupported";
      return;
    }
    state.audioJitterState = "initializing";
    try {
      await audioContext.audioWorklet.addModule("/audio-jitter-worklet.js");
      if (state.audioContext !== audioContext) return;
      const node = new AudioWorkletNode(audioContext, "moqcast-audio-jitter", {
        outputChannelCount: [2],
      });
      node.port.onmessage = ({ data }) => {
        if (data.type !== "stats" || state.audioJitterNode !== node) return;
        this.playoutClock = Number.isFinite(data.playout_timestamp_us)
          ? { timestampUs: data.playout_timestamp_us, contextTime: data.context_time }
          : undefined;
        state.audioJitterStats = {
          queuedFrames: data.queued_frames ?? 0,
          renderedFrames: data.rendered_frames ?? 0,
          underflowFrames: data.underflow_frames ?? 0,
          droppedFrames: data.dropped_frames ?? 0,
          rebufferCount: data.rebuffer_count ?? 0,
          targetMs: data.target_ms ?? 40,
        };
        this.options.scheduleMetricsRender();
      };
      node.connect(state.audioGain ?? audioContext.destination);
      state.audioJitterNode = node;
      state.audioJitterState = "active";
      this.options.log("AudioWorklet jitter buffer 已启用（40–100ms 自适应 / 160ms 上限）。");
    } catch (error) {
      state.audioJitterState = "fallback";
      this.options.log(`AudioWorklet 不可用，回退 AudioBufferSourceNode：${String(error)}`);
    }
  }
}
