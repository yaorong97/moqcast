import {
  decodeAudioPayload,
  encodeAudioPayload,
  hexPrefix,
  latencySinceCaptureMs,
  mediaObjectDebugSummary,
  wallClockTimestampUs,
  type DecodedMoqtObject,
  type EncodedObjectHeader,
  type ObjectPriority,
} from "@moqcast/web-sdk";
import {
  AUDIO_CODEC,
  videoEncoderConfig,
  VIDEO_CODEC,
  VIDEO_HEIGHT,
  VIDEO_WIDTH,
  type VideoDeltaTransportMode,
  type VideoProfile,
  type VideoProfileId,
} from "./video-profiles";
import type { ClientAppState } from "../app/client-state";
import type { DropReason } from "./publisher-send-controller";
import type { RemoteFrameTiming } from "./video-renderer";
import { VideoReceiveBuffer } from "./video-receive-buffer";
import { AudioReceiveBuffer } from "./audio-receive-buffer";
import { openAudioCapture } from "./audio-capture";
import { AudioTimestampClock } from "./audio-timestamp-clock";
import { VideoFramePacer } from "./video-frame-pacer";

export type AudioCodecConfig = {
  codec: string;
  sampleRate: number;
  numberOfChannels: number;
};

export type VideoPresentationTiming = {
  captureTimestampUs: number;
  receivedAtMs: number;
  encodeTimestampUs: number;
  sendTimestampUs: number;
  relayIngestTimestampUs: number;
  relayFanoutTimestampUs: number;
  sequence: number;
  priority: string;
  decoderQueueSizeAtInput: number;
};

export type ClientCodecState = {
  video: {
    lastSequence: bigint;
    waitingForKeyframe: boolean;
    subscribeStartedAt?: number;
    firstFrameMs?: number;
    decodedFrames: number;
    decodeErrors: number;
    lastDebug?: string;
    lastEncodedObjectBytes?: number;
  };
  audio: {
    decodedFrames: number;
    decodeErrors: number;
    lastConfig?: string;
    lastDebug?: string;
  };
  latency: {
    lastMs?: number;
    lastReceiveMs?: number;
    lastReceiveToDecodeMs?: number;
    lastDecodeMs?: number;
    lastPaintMs?: number;
    lastDecodeToPaintMs?: number;
  };
};

type MediaCodecsState = Pick<ClientAppState, "session" | "codec" | "counters" | "adaptation">;

export function createMediaCodecState(): ClientCodecState {
  return {
    video: {
      lastSequence: -1n,
      waitingForKeyframe: true,
      decodedFrames: 0,
      decodeErrors: 0,
    },
    audio: {
      decodedFrames: 0,
      decodeErrors: 0,
    },
    latency: {},
  };
}

type MediaCodecsOptions = {
  state: () => MediaCodecsState;
  videoTrack: () => MediaStreamTrack | undefined;
  audioTrack: () => MediaStreamTrack | undefined;
  currentVideoProfile: () => VideoProfile;
  configuredVideoProfileId: () => VideoProfileId;
  sendObject: (
    header: EncodedObjectHeader,
    payload: Uint8Array,
    priority: ObjectPriority,
    createdAt?: number,
  ) => Promise<void>;
  recordDrop: (priority: ObjectPriority, reason: DropReason) => void;
  requestKeyframe: (reason: string) => void;
  promoteCongestionImmediately: (target: "severe", reason: string) => void;
  setDecodedVideoFrame: (frame: VideoFrame, timing: RemoteFrameTiming | undefined) => void;
  playDecodedAudio: (audioData: AudioData) => void;
  onAudioReady?: () => void;
  scheduleMetricsRender: () => void;
  log: (message: string) => void;
  debugMedia: (message: string) => void;
  shouldDebugMedia: (sequence: number, interval: number) => boolean;
  keyframeIntervalMs: number;
  staleVideoReceiveLatencyMs: number;
  videoDebugLogInterval: number;
  audioDebugLogInterval: number;
  videoDecoderQueueDropThresholds: Record<VideoDeltaTransportMode, number>;
};

export class MediaCodecsController {
  private closeAudioCapture?: () => void;
  private videoTrackProcessor?: MediaStreamTrackProcessor<VideoFrame>;
  private videoFrameReader?: ReadableStreamDefaultReader<VideoFrame>;
  private audioTrackProcessor?: MediaStreamTrackProcessor<AudioData>;
  private audioDataReader?: ReadableStreamDefaultReader<AudioData>;
  private videoEncoder?: VideoEncoder;
  private audioEncoder?: AudioEncoder;
  private videoDecoder?: VideoDecoder;
  private audioDecoder?: AudioDecoder;
  private audioDecoderConfig?: AudioCodecConfig;
  private readonly timingsByPresentationTimestamp = new Map<number, VideoPresentationTiming>();
  private readonly videoReceiveBuffer: VideoReceiveBuffer;
  private readonly audioReceiveBuffer = new AudioReceiveBuffer((object) => this.decodeAudioObject(object));

  constructor(private readonly options: MediaCodecsOptions) {
    this.videoReceiveBuffer = new VideoReceiveBuffer(
      (object, receivedAtMs) => this.decodeVideoObject(object, receivedAtMs),
      () => {
        this.options.recordDrop("video_delta", "dependency");
        this.resetVideoDecoderForKeyframe("sequence_gap");
      },
    );
  }

  hasVideoEncoder() {
    return this.videoEncoder !== undefined;
  }

  configureVideoEncoder(profile: VideoProfile, reset: boolean) {
    if (!this.videoEncoder) return false;
    if (reset) this.videoEncoder.reset();
    this.videoEncoder.configure(videoEncoderConfig(profile));
    return true;
  }

  resetVideoReception() {
    this.videoReceiveBuffer.reset();
    const state = this.options.state();
    state.codec.video.lastSequence = -1n;
    state.codec.video.waitingForKeyframe = true;
    this.timingsByPresentationTimestamp.clear();
    try { this.videoDecoder?.close(); } catch { /* Already closed. */ }
    this.videoDecoder = undefined;
  }

  decodeMediaObject(object: DecodedMoqtObject, receivedAtMs: number) {
    if (object.payloadKind === "encoded_video_chunk") {
      this.videoReceiveBuffer.push(object, receivedAtMs);
      return;
    }
    if (object.payloadKind === "encoded_audio_batch") {
      const state = this.options.state();
      state.counters.receivedAudioObjects += 1;
      state.counters.receivedAudioBytes += object.payloadLen;
      this.audioReceiveBuffer.push(object);
    }
  }

  resetVideoDecoderForKeyframe(reason: string) {
    const state = this.options.state();
    state.codec.video.waitingForKeyframe = true;
    this.timingsByPresentationTimestamp.clear();
    try {
      this.videoDecoder?.close();
    } catch {
      // Decoder may already be closed.
    }
    this.videoDecoder = undefined;
    this.options.requestKeyframe(reason);
  }

  resetAudioReception() {
    this.audioReceiveBuffer.reset();
    try { this.audioDecoder?.close(); } catch { /* Already closed. */ }
    this.audioDecoder = undefined;
    this.audioDecoderConfig = undefined;
  }

  async stopAudioEncoder() {
    this.closeAudioCapture?.();
    this.closeAudioCapture = undefined;
    try { await this.audioDataReader?.cancel(); } catch { /* Already stopped. */ }
    this.audioDataReader = undefined;
    this.audioTrackProcessor = undefined;
    try { this.audioEncoder?.close(); } catch { /* Already closed. */ }
    this.audioEncoder = undefined;
  }

  async stop() {
    this.closeAudioCapture?.();
    this.closeAudioCapture = undefined;
    this.resetAudioReception();
    this.resetVideoReception();
    try {
      await this.videoFrameReader?.cancel();
    } catch {
      // Reader may already be closed by the track processor.
    }
    this.videoFrameReader = undefined;
    this.videoTrackProcessor = undefined;

    try {
      await this.audioDataReader?.cancel();
    } catch {
      // Reader may already be closed by the track processor.
    }
    this.audioDataReader = undefined;
    this.audioTrackProcessor = undefined;

    try {
      await this.videoEncoder?.flush();
    } catch {
      // Realtime encoders often reject flush while being closed.
    }
    try {
      this.videoEncoder?.close();
    } catch {
      // Encoder may already be closed.
    }
    this.videoEncoder = undefined;

    try {
      await this.audioEncoder?.flush();
    } catch {
      // Realtime encoders often reject flush while being closed.
    }
    try {
      this.audioEncoder?.close();
    } catch {
      // Encoder may already be closed.
    }
    this.audioEncoder = undefined;

    try {
      this.videoDecoder?.close();
    } catch {
      // Decoder may already be closed.
    }
    this.videoDecoder = undefined;

    try {
      this.audioDecoder?.close();
    } catch {
      // Decoder may already be closed.
    }
    this.audioDecoder = undefined;
    this.audioDecoderConfig = undefined;
  }

  async startVideoEncoder() {
    const state = this.options.state();
    const videoTrack = this.options.videoTrack();
    if (!videoTrack) {
      throw new Error("missing local video track");
    }
    if (!("VideoEncoder" in window) || !("MediaStreamTrackProcessor" in window)) {
      throw new Error("当前浏览器缺少 WebCodecs 或 MediaStreamTrackProcessor");
    }

    this.videoEncoder?.close();
    const processor = new MediaStreamTrackProcessor<VideoFrame>({ track: videoTrack });
    this.videoTrackProcessor = processor;
    state.adaptation.profile.current = this.options.configuredVideoProfileId();
    state.adaptation.profile.useConfiguredSettings = true;
    state.adaptation.profile.since = performance.now();
    state.adaptation.video.forceNextKeyframe = true;
    state.adaptation.video.dropDeltasUntilKeyframe = false;

    let groupId = 0n;
    let objectId = 0n;
    let sequence = 0n;
    let lastKeyframeAt = 0;
    const framePacer = new VideoFramePacer();
    const captureTimestampsUs = new Map<number, bigint>();

    const encoder = new VideoEncoder({
      output: (chunk) => {
        const currentState = this.options.state();
        const createdAt = performance.now();
        const encodeTimestampUs = BigInt(wallClockTimestampUs());
        const captureTimestampUs = captureTimestampsUs.get(chunk.timestamp) ?? encodeTimestampUs;
        captureTimestampsUs.delete(chunk.timestamp);
        const payload = new Uint8Array(chunk.byteLength);
        chunk.copyTo(payload);

        if (chunk.type === "key") {
          groupId += 1n;
          objectId = 0n;
        }
        const priority: ObjectPriority = chunk.type === "key" ? "video_keyframe" : "video_delta";
        const header = {
          track: "camera/main/video",
          groupId,
          objectId,
          sequence,
          captureTimestampUs,
          encodeTimestampUs,
          sendTimestampUs: 0n,
          durationUs: chunk.duration === null ? undefined : BigInt(chunk.duration),
          priority,
          payloadKind: "encoded_video_chunk" as const,
        };

        objectId += 1n;
        sequence += 1n;
        currentState.counters.encodedVideoObjects += 1;
        currentState.counters.encodedVideoBytes += payload.byteLength;
        currentState.codec.video.lastEncodedObjectBytes = payload.byteLength;
        void this.options.sendObject(header, payload, priority, createdAt);
        this.options.scheduleMetricsRender();
      },
      error: (error) => {
        this.options.log(`VideoEncoder 错误：${error.message}`);
      },
    });

    encoder.configure(videoEncoderConfig(this.options.currentVideoProfile()));
    this.videoEncoder = encoder;

    const reader = processor.readable.getReader();
    this.videoFrameReader = reader;
    const pump = async () => {
      while (this.options.state().session.clientState === "publishing") {
        const { done, value } = await reader.read();
        if (done) break;
        const currentState = this.options.state();
        const now = performance.now();
        const shouldKeyframe = currentState.adaptation.video.forceNextKeyframe || now - lastKeyframeAt >= this.options.keyframeIntervalMs;
        if (!framePacer.shouldEncode(value.timestamp, this.options.currentVideoProfile().fps, shouldKeyframe)) {
          value.close();
          continue;
        }
        if (!shouldKeyframe && encoder.encodeQueueSize >= 3) {
          this.options.recordDrop("video_delta", "encoder_queue");
          if (encoder.encodeQueueSize >= 5) {
            currentState.adaptation.video.forceNextKeyframe = true;
            this.options.promoteCongestionImmediately("severe", `encoder_queue=${encoder.encodeQueueSize}`);
          }
          value.close();
          continue;
        }
        if (captureTimestampsUs.size >= 64) {
          captureTimestampsUs.clear();
        }
        captureTimestampsUs.set(value.timestamp, BigInt(wallClockTimestampUs()));
        encoder.encode(value, { keyFrame: shouldKeyframe });
        if (shouldKeyframe) {
          lastKeyframeAt = now;
          currentState.adaptation.video.forceNextKeyframe = false;
        }
        value.close();
      }
      if (this.videoFrameReader === reader) {
        this.videoFrameReader = undefined;
      }
      reader.releaseLock();
    };
    void pump().catch((error) => this.options.log(`视频编码循环退出：${String(error)}`));
    this.options.log("WebCodecs 视频编码已启动，当前先编码并打包为 MoqCast object。");
  }

  async startAudioEncoder() {
    const state = this.options.state();
    const audioTrack = this.options.audioTrack();
    if (!audioTrack) {
      this.options.log("没有可用麦克风 track，跳过音频发布。");
      return;
    }
    if (!("AudioEncoder" in window)) {
      this.options.log("当前浏览器缺少 AudioEncoder，跳过音频发布。");
      return;
    }

    this.audioEncoder?.close();
    const capture = await openAudioCapture(audioTrack);
    this.closeAudioCapture = capture.close;
    const reader = capture.reader;
    const firstAudioData = capture.first;
    if (state.session.clientState !== "publishing") {
      firstAudioData.close();
      capture.close();
      await reader.cancel();
      reader.releaseLock();
      return;
    }
    this.audioTrackProcessor = capture.processor;
    this.audioDataReader = reader;
    if (capture.fallback) this.options.log("已使用 AudioWorklet 采集音频。");
    const audioConfig = {
      codec: AUDIO_CODEC,
      sampleRate: firstAudioData.sampleRate,
      numberOfChannels: firstAudioData.numberOfChannels,
    };
    let encoderClosed = false;
    let audioReady = false;

    let objectId = 0n;
    let sequence = 0n;
    const groupId = 0n;
    const audioClock = new AudioTimestampClock();

    const encoder = new AudioEncoder({
      output: (chunk) => {
        const currentState = this.options.state();
        if (encoderClosed || this.audioEncoder !== encoder || currentState.session.clientState !== "publishing") return;
        const createdAt = performance.now();
        const encodeTimestampUs = BigInt(wallClockTimestampUs());
        const captureTimestampUs = BigInt(audioClock.captureTimestamp(chunk.timestamp));
        const payload = encodeAudioPayload(chunk, audioConfig);
        const header = {
          track: "microphone/main/audio",
          groupId,
          objectId,
          sequence,
          captureTimestampUs,
          encodeTimestampUs,
          sendTimestampUs: 0n,
          durationUs: chunk.duration === null ? undefined : BigInt(chunk.duration),
          priority: "audio" as const,
          payloadKind: "encoded_audio_batch" as const,
        };

        objectId += 1n;
        sequence += 1n;
        if (!audioReady) { audioReady = true; this.options.onAudioReady?.(); }
        currentState.counters.encodedAudioObjects += 1;
        currentState.counters.encodedAudioBytes += payload.byteLength;
        void this.options.sendObject(header, payload, "audio", createdAt);
        this.options.scheduleMetricsRender();
      },
      error: (error) => {
        encoderClosed = true;
        if (this.audioEncoder === encoder) {
          this.audioEncoder = undefined;
        }
        this.options.log(`AudioEncoder 错误：${error.message}`);
      },
    });

    encoder.configure({
      codec: audioConfig.codec,
      sampleRate: audioConfig.sampleRate,
      numberOfChannels: audioConfig.numberOfChannels,
      bitrate: 64_000,
    });
    this.audioEncoder = encoder;

    audioClock.observeInput(firstAudioData.timestamp, wallClockTimestampUs());
    encoder.encode(firstAudioData);
    firstAudioData.close();
    const pump = async () => {
      while (this.options.state().session.clientState === "publishing" && !encoderClosed) {
        const { done, value } = await reader.read();
        if (done) break;
        try {
          if (encoder.encodeQueueSize >= 8) {
            this.options.recordDrop("audio", "encoder_queue");
            continue;
          }
          encoder.encode(value);
        } catch (error) {
          encoderClosed = true;
          this.options.log(`音频编码停止：${String(error)}`);
        } finally {
          value.close();
        }
      }
      if (this.audioDataReader === reader) {
        this.audioDataReader = undefined;
      }
      reader.releaseLock();
    };
    void pump().catch((error) => this.options.log(`音频编码循环退出：${String(error)}`));
    this.options.log(
      `WebCodecs Opus 音频编码已启动：${audioConfig.sampleRate} Hz / ${audioConfig.numberOfChannels} ch。`,
    );
  }

  private ensureVideoDecoder() {
    const state = this.options.state();
    if (this.videoDecoder) {
      return this.videoDecoder;
    }
    if (!("VideoDecoder" in window)) {
      throw new Error("当前浏览器缺少 VideoDecoder");
    }

    const decoder = new VideoDecoder({
      output: (frame) => {
        const currentState = this.options.state();
        if (this.videoDecoder !== decoder) {
          frame.close();
          return;
        }
        const timing = this.timingsByPresentationTimestamp.get(frame.timestamp);
        this.timingsByPresentationTimestamp.delete(frame.timestamp);
        const decodedAtMs = performance.now() + performance.timeOrigin;
        const remoteFrameTiming = timing ? { ...timing, decodedAtMs } : undefined;
        if (timing) {
          currentState.codec.latency.lastDecodeMs = latencySinceCaptureMs(timing.captureTimestampUs, decodedAtMs);
        }
        currentState.codec.video.decodedFrames += 1;
        if (currentState.codec.video.firstFrameMs === undefined && currentState.codec.video.subscribeStartedAt !== undefined) {
          currentState.codec.video.firstFrameMs = Math.round(performance.now() - currentState.codec.video.subscribeStartedAt);
        }
        this.options.setDecodedVideoFrame(frame, remoteFrameTiming);
        this.options.scheduleMetricsRender();
      },
      error: (error) => {
        const currentState = this.options.state();
        if (this.videoDecoder !== decoder) return;
        currentState.codec.video.decodeErrors += 1;
        this.resetVideoDecoderForKeyframe("decoder_error");
        this.options.log(`VideoDecoder 错误：${error.message}；last=${currentState.codec.video.lastDebug ?? "none"}`);
      },
    });

    decoder.configure({
      codec: VIDEO_CODEC,
      codedWidth: VIDEO_WIDTH,
      codedHeight: VIDEO_HEIGHT,
      optimizeForLatency: true,
    });
    this.videoDecoder = decoder;
    this.options.debugMedia(`VideoDecoder configured codec=${VIDEO_CODEC} ${VIDEO_WIDTH}x${VIDEO_HEIGHT}`);
    return decoder;
  }

  private ensureAudioDecoder(config: AudioCodecConfig) {
    const state = this.options.state();
    if (
      this.audioDecoder &&
      this.audioDecoderConfig?.sampleRate === config.sampleRate &&
      this.audioDecoderConfig?.numberOfChannels === config.numberOfChannels
    ) {
      return this.audioDecoder;
    }
    if (!("AudioDecoder" in window)) {
      throw new Error("当前浏览器缺少 AudioDecoder");
    }
    try {
      this.audioDecoder?.close();
    } catch {
      // Decoder may already be closed.
    }

    const decoder = new AudioDecoder({
      output: (audioData) => {
        const currentState = this.options.state();
        if (this.audioDecoder !== decoder) { audioData.close(); return; }
        currentState.codec.audio.decodedFrames += 1;
        this.options.playDecodedAudio(audioData);
        this.options.scheduleMetricsRender();
      },
      error: (error) => {
        const currentState = this.options.state();
        if (this.audioDecoder !== decoder) return;
        currentState.codec.audio.decodeErrors += 1;
        try {
          this.audioDecoder?.close();
        } catch {
          // Decoder may already be closed by the browser after an error.
        }
        this.audioDecoder = undefined;
        this.options.log(`AudioDecoder 错误：${error.message}；last=${currentState.codec.audio.lastDebug ?? "none"}`);
      },
    });

    decoder.configure({
      codec: config.codec,
      sampleRate: config.sampleRate,
      numberOfChannels: config.numberOfChannels,
    });
    this.audioDecoder = decoder;
    this.audioDecoderConfig = config;
    this.options.debugMedia(
      `AudioDecoder configured codec=${config.codec} rate=${config.sampleRate} channels=${config.numberOfChannels}`,
    );
    return decoder;
  }

  private decodeAudioObject(object: DecodedMoqtObject) {
    const state = this.options.state();
    try {
      const { config, chunk } = decodeAudioPayload(object.payload, AUDIO_CODEC);
      state.codec.audio.lastConfig = `${config.sampleRate} Hz / ${config.numberOfChannels} ch`;
      state.codec.audio.lastDebug = `${mediaObjectDebugSummary(object)} audio_config=${config.sampleRate}/${config.numberOfChannels} chunk_bytes=${chunk.byteLength} chunk_prefix=${hexPrefix(chunk)}`;
      if (this.options.shouldDebugMedia(object.sequence, this.options.audioDebugLogInterval)) {
        this.options.debugMedia(`音频 decode input：${state.codec.audio.lastDebug}`);
      }
      let decoder = this.ensureAudioDecoder(config);
      if (decoder.decodeQueueSize >= 8) {
        this.options.recordDrop("audio", "decoder_queue");
        decoder.close();
        this.audioDecoder = undefined;
        this.audioDecoderConfig = undefined;
        decoder = this.ensureAudioDecoder(config);
      }
      // Keep the source capture time as the WebCodecs timestamp. Sequence based
      // timestamps cannot be compared with the video object lifecycle timing.
      decoder.decode(
        new EncodedAudioChunk({
          type: "key",
          timestamp: Number(object.captureTimestampUs),
          duration: object.durationUs,
          data: chunk,
        }),
      );
    } catch (error) {
      state.codec.audio.decodeErrors += 1;
      this.options.log(`音频 object 解码失败：${String(error)}；last=${state.codec.audio.lastDebug ?? mediaObjectDebugSummary(object)}`);
    }
  }

  private decodeVideoObject(object: DecodedMoqtObject, receivedAtMs: number) {
    const state = this.options.state();
    if (object.payloadKind !== "encoded_video_chunk") {
      return;
    }
    if (object.sequence <= state.codec.video.lastSequence) {
      return;
    }
    state.codec.video.lastDebug = mediaObjectDebugSummary(object);
    if (this.options.shouldDebugMedia(object.sequence, this.options.videoDebugLogInterval)) {
      this.options.debugMedia(`视频 decode input：${state.codec.video.lastDebug} waiting=${state.codec.video.waitingForKeyframe}`);
    }
    const receiveLatencyMs = latencySinceCaptureMs(object.captureTimestampUs, receivedAtMs);
    if (
      state.adaptation.video.deltaTransportMode === "stream_first" &&
      receiveLatencyMs >= this.options.staleVideoReceiveLatencyMs
    ) {
      state.codec.video.lastSequence = BigInt(object.sequence);
      state.codec.latency.lastMs = receiveLatencyMs;
      state.codec.latency.lastReceiveMs = receiveLatencyMs;
      this.options.recordDrop(object.priority, "object_age");
      this.resetVideoDecoderForKeyframe("stale_media");
      return;
    }
    if (object.priority === "video_keyframe") {
      state.codec.video.waitingForKeyframe = false;
      this.options.debugMedia(`收到视频关键帧：${state.codec.video.lastDebug}`);
    }
    if (state.codec.video.waitingForKeyframe) {
      this.options.requestKeyframe("waiting_for_keyframe");
      return;
    }

    try {
      const decoder = this.ensureVideoDecoder();
      const decoderQueueSizeAtInput = decoder.decodeQueueSize;
      const decoderQueueDropThreshold = this.options.videoDecoderQueueDropThresholds[state.adaptation.video.deltaTransportMode];
      if (object.priority === "video_delta" && decoderQueueSizeAtInput >= decoderQueueDropThreshold) {
        state.codec.video.lastSequence = BigInt(object.sequence);
        this.options.recordDrop("video_delta", "decoder_queue");
        // VP8 delta frames may depend on the dropped frame. Reset immediately
        // instead of feeding later deltas into a broken reference chain.
        this.resetVideoDecoderForKeyframe("decoder_queue");
        return;
      }
      const frameDurationUs =
        object.durationUs !== undefined && object.durationUs > 0 ? object.durationUs : 33333;
      const presentationTimestamp = Number(object.captureTimestampUs);
      if (this.timingsByPresentationTimestamp.size >= 256) {
        // A decoder error or permanent keyframe wait can prevent output callbacks
        // from draining this association table. It is only a QoE aid, so bound it.
        this.timingsByPresentationTimestamp.clear();
      }
      this.timingsByPresentationTimestamp.set(presentationTimestamp, {
        captureTimestampUs: object.captureTimestampUs,
        receivedAtMs,
        encodeTimestampUs: object.encodeTimestampUs,
        sendTimestampUs: object.sendTimestampUs,
        relayIngestTimestampUs: object.relayIngestTimestampUs,
        relayFanoutTimestampUs: object.relayFanoutTimestampUs,
        sequence: Number(object.sequence),
        priority: object.priority,
        decoderQueueSizeAtInput,
      });
      decoder.decode(
        new EncodedVideoChunk({
          type: object.priority === "video_keyframe" ? "key" : "delta",
          timestamp: presentationTimestamp,
          duration: frameDurationUs,
          data: object.payload,
        }),
      );
      state.codec.video.lastSequence = BigInt(object.sequence);
    } catch (error) {
      state.codec.video.decodeErrors += 1;
      this.resetVideoDecoderForKeyframe("decode_exception");
      this.options.log(`视频 object 解码失败：${String(error)}；last=${state.codec.video.lastDebug ?? "none"}`);
    }
  }
}
