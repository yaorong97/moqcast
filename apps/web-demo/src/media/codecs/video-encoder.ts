import { wallClockTimestampUs, type ObjectPriority } from "@moqcast/web-sdk";
import { videoEncoderConfig, videoProfileIsAllowed, type VideoProfile } from "../video-profiles";
import { VideoFramePacer } from "../video-frame-pacer";
import type { MediaCodecsOptions } from "./types";

type VideoEncodingOptions = Pick<
  MediaCodecsOptions,
  | "currentVideoProfile"
  | "keyframeIntervalMs"
  | "log"
  | "promoteCongestionImmediately"
  | "recordDrop"
  | "scheduleMetricsRender"
  | "sendObject"
  | "state"
  | "videoTrack"
>;

export class VideoEncodingController {
  private videoTrackProcessor?: MediaStreamTrackProcessor<VideoFrame>;
  private videoFrameReader?: ReadableStreamDefaultReader<VideoFrame>;
  private videoEncoder?: VideoEncoder;
  private needsKeyframe = true;

  constructor(private readonly options: VideoEncodingOptions) {}

  hasVideoEncoder() {
    return this.videoEncoder !== undefined;
  }

  configureVideoEncoder(profile: VideoProfile, reset: boolean) {
    if (!this.videoEncoder) return false;
    const selected = this.options.state().session.response?.selected;
    if (selected && !videoProfileIsAllowed(profile, selected.allowed_video_profiles)) return false;
    if (reset) this.videoEncoder.reset();
    this.videoEncoder.configure(videoEncoderConfig(profile));
    this.needsKeyframe = true;
    return true;
  }

  // eslint-disable-next-line @typescript-eslint/require-await -- Startup reports errors as Promise rejections.
  async startVideoEncoder() {
    const state = this.options.state();
    const videoTrack = this.options.videoTrack();
    if (!videoTrack) {
      throw new Error("missing local video track");
    }
    if (!("VideoEncoder" in window) || !("MediaStreamTrackProcessor" in window)) {
      throw new Error("This browser lacks WebCodecs or MediaStreamTrackProcessor");
    }

    const profile = this.options.currentVideoProfile();
    const selected = state.session.response?.selected;
    if (selected && !videoProfileIsAllowed(profile, selected.allowed_video_profiles)) {
      throw new Error("The video profile exceeds the server limits");
    }
    this.videoEncoder?.close();
    const processor = new MediaStreamTrackProcessor<VideoFrame>({ track: videoTrack });
    this.videoTrackProcessor = processor;
    state.adaptation.profile.since = performance.now();
    state.adaptation.video.forceNextKeyframe = true;
    state.adaptation.video.dropDeltasUntilKeyframe = false;

    let groupId = 0n;
    let objectId = 0n;
    let lastKeyframeAt = Number.NEGATIVE_INFINITY;
    this.needsKeyframe = true;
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
          captureTimestampUs,
          encodeTimestampUs,
          sendTimestampUs: 0n,
          durationUs: chunk.duration === null ? undefined : BigInt(chunk.duration),
          priority,
          payloadKind: "encoded_video_chunk" as const,
        };

        objectId += 1n;
        currentState.counters.encodedVideoObjects += 1;
        currentState.counters.encodedVideoBytes += payload.byteLength;
        currentState.codec.video.lastEncodedObjectBytes = payload.byteLength;
        void this.options.sendObject(header, payload, priority, createdAt);
        this.options.scheduleMetricsRender();
      },
      error: (error) => {
        this.options.log(`VideoEncoder error: ${error.message}`);
      },
    });

    encoder.configure(videoEncoderConfig(profile));
    this.videoEncoder = encoder;

    const reader = processor.readable.getReader();
    this.videoFrameReader = reader;
    const pump = async () => {
      while (this.options.state().session.clientState === "publishing") {
        const { done, value } = await reader.read();
        if (done) break;
        const currentState = this.options.state();
        const now = performance.now();
        const shouldKeyframe =
          this.needsKeyframe ||
          (currentState.adaptation.video.forceNextKeyframe && now - lastKeyframeAt >= 500) ||
          now - lastKeyframeAt >= this.options.keyframeIntervalMs;
        // Avoid encoding dependants while a recovery keyframe is still being
        // sent. Repeated requests are coalesced into one bounded retry.
        if (currentState.adaptation.video.dropDeltasUntilKeyframe && !shouldKeyframe) {
          value.close();
          continue;
        }
        if (
          !framePacer.shouldEncode(
            value.timestamp,
            this.options.currentVideoProfile().fps,
            shouldKeyframe,
          )
        ) {
          value.close();
          continue;
        }
        if (!shouldKeyframe && encoder.encodeQueueSize >= 3) {
          this.options.recordDrop("video_delta", "encoder_queue");
          if (encoder.encodeQueueSize >= 5) {
            currentState.adaptation.video.forceNextKeyframe = true;
            this.options.promoteCongestionImmediately(
              "severe",
              `encoder_queue=${encoder.encodeQueueSize}`,
            );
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
          this.needsKeyframe = false;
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
    void pump().catch((error) => this.options.log(`Video encoding stopped: ${String(error)}`));
    this.options.log("WebCodecs is encoding video frames as MoqCast objects.");
  }

  async cancelInput() {
    try {
      await this.videoFrameReader?.cancel();
    } catch {
      /* Reader already closed. */
    }
    this.videoFrameReader = undefined;
    this.videoTrackProcessor = undefined;
  }

  async flushAndClose() {
    try {
      await this.videoEncoder?.flush();
    } catch {
      /* Realtime encoder may reject flush. */
    }
    try {
      this.videoEncoder?.close();
    } catch {
      /* Already closed. */
    }
    this.videoEncoder = undefined;
  }
}
