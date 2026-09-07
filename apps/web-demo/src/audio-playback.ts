import { latencySinceCaptureMs } from "@moqcast/web-sdk";

export type AudioJitterStats = {
  queuedFrames: number;
  renderedFrames: number;
  underflowFrames: number;
  droppedFrames: number;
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
      void this.initializeAudioJitterBuffer(state.audioContext);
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
          { type: "audio", sampleRate: audioData.sampleRate, channels },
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
        state.audioPlayheadTime ?? audioContext.currentTime,
      );
      source.start(startAt);
      state.audioPlayheadTime = startAt + buffer.duration;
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

  updateAvSyncSkew() {
    const state = this.options.state();
    if (state.lastPaintLatencyMs === undefined || state.lastAudioPlayoutLatencyMs === undefined) {
      return;
    }
    // Positive means video is displayed later than audio. Never rewrite video
    // timestamps: keyframe recovery remains safer than discontinuous seeking.
    const skew = state.lastPaintLatencyMs - state.lastAudioPlayoutLatencyMs;
    state.avSyncSkewMs = skew;
    if (Math.abs(skew) < this.options.maxSkewMs) {
      return;
    }
    const now = performance.now();
    if (
      skew < 0 &&
      state.audioJitterNode &&
      (!state.lastAvSyncCorrectionAt || now - state.lastAvSyncCorrectionAt >= this.options.correctionMinIntervalMs)
    ) {
      // Audio is behind video. Trim at most 10 ms of the oldest queued PCM per
      // second, which catches up under sustained pressure without a timestamp
      // reset or a large audible discontinuity.
      state.audioJitterNode.port.postMessage({
        type: "trim_oldest",
        frames: Math.round(state.audioContext!.sampleRate * (this.options.trimMs / 1000)),
      });
      state.lastAvSyncCorrectionAt = now;
      state.avSyncCorrections += 1;
      this.options.debugMedia(`A/V 音频追赶：${Math.round(skew)} ms（video - audio），裁剪 ${this.options.trimMs} ms 旧 PCM。`);
    } else if (state.avSyncCorrections === 0 || state.avSyncCorrections % 20 === 0) {
      this.options.debugMedia(`A/V 偏差告警：${Math.round(skew)} ms（video - audio）；视频侧保持时钟连续，等待 jitter/keyframe 恢复。`);
    }
  }

  resetJitterBuffer() {
    this.options.state().audioJitterNode?.port.postMessage({ type: "reset" });
  }

  async stop(stopTracks: boolean) {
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
        if (data.type !== "stats") return;
        state.audioJitterStats = {
          queuedFrames: data.queued_frames ?? 0,
          renderedFrames: data.rendered_frames ?? 0,
          underflowFrames: data.underflow_frames ?? 0,
          droppedFrames: data.dropped_frames ?? 0,
        };
        this.options.scheduleMetricsRender();
      };
      node.connect(state.audioGain ?? audioContext.destination);
      state.audioJitterNode = node;
      state.audioJitterState = "active";
      this.options.log("AudioWorklet jitter buffer 已启用（40ms 起播 / 160ms 上限）。");
    } catch (error) {
      state.audioJitterState = "fallback";
      this.options.log(`AudioWorklet 不可用，回退 AudioBufferSourceNode：${String(error)}`);
    }
  }
}
