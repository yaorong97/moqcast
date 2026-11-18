import {
  compareObjectLocation,
  latencySinceCaptureMs,
  mediaObjectDebugSummary,
  type DecodedMoqtObject,
} from "@moqcast/web-sdk";
import { VIDEO_CODEC, VIDEO_HEIGHT, VIDEO_WIDTH } from "../video-profiles";
import { VideoReceiveBuffer } from "../video-receive-buffer";
import type { MediaCodecsOptions, VideoPresentationTiming } from "./types";

type VideoDecodingOptions = Pick<
  MediaCodecsOptions,
  | "debugMedia"
  | "log"
  | "recordDrop"
  | "requestKeyframe"
  | "scheduleMetricsRender"
  | "setDecodedVideoFrame"
  | "shouldDebugMedia"
  | "staleVideoReceiveLatencyMs"
  | "state"
  | "videoDebugLogInterval"
  | "videoDecoderQueueDropThresholds"
>;

export class VideoDecodingController {
  private videoDecoder?: VideoDecoder;
  private readonly timingsByPresentationTimestamp = new Map<number, VideoPresentationTiming>();
  private readonly videoReceiveBuffer: VideoReceiveBuffer;
  private receivedObjects = 0;

  constructor(private readonly options: VideoDecodingOptions) {
    this.videoReceiveBuffer = new VideoReceiveBuffer(
      (object, receivedAtMs) => this.decodeVideoObject(object, receivedAtMs),
      () => {
        this.options.recordDrop("video_delta", "dependency");
        this.resetVideoDecoderForKeyframe("sequence_gap");
      },
      // Independent reliable streams can overtake a retransmitted reference.
      // Wait briefly for that reference before abandoning an entire GOP.
      () =>
        this.options.state().adaptation.video.deltaTransportMode === "stream_first" ? 250 : 40,
    );
  }

  resetVideoReception() {
    this.videoReceiveBuffer.reset();
    const state = this.options.state();
    state.codec.video.lastLocation = undefined;
    state.codec.video.waitingForKeyframe = true;
    this.timingsByPresentationTimestamp.clear();
    this.close();
  }

  close() {
    try {
      this.videoDecoder?.close();
    } catch {
      /* Already closed. */
    }
    this.videoDecoder = undefined;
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

  private ensureVideoDecoder() {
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
          currentState.codec.latency.lastDecodeMs = latencySinceCaptureMs(
            timing.captureTimestampUs,
            decodedAtMs,
          );
        }
        currentState.codec.video.decodedFrames += 1;
        if (
          currentState.codec.video.firstFrameMs === undefined &&
          currentState.codec.video.subscribeStartedAt !== undefined
        ) {
          currentState.codec.video.firstFrameMs = Math.round(
            performance.now() - currentState.codec.video.subscribeStartedAt,
          );
        }
        this.options.setDecodedVideoFrame(frame, remoteFrameTiming);
        this.options.scheduleMetricsRender();
      },
      error: (error) => {
        const currentState = this.options.state();
        if (this.videoDecoder !== decoder) return;
        currentState.codec.video.decodeErrors += 1;
        this.resetVideoDecoderForKeyframe("decoder_error");
        this.options.log(
          `VideoDecoder 错误：${error.message}；last=${currentState.codec.video.lastDebug ?? "none"}`,
        );
      },
    });

    decoder.configure({
      codec: VIDEO_CODEC,
      codedWidth: VIDEO_WIDTH,
      codedHeight: VIDEO_HEIGHT,
      optimizeForLatency: true,
    });
    this.videoDecoder = decoder;
    this.options.debugMedia(
      `VideoDecoder configured codec=${VIDEO_CODEC} ${VIDEO_WIDTH}x${VIDEO_HEIGHT}`,
    );
    return decoder;
  }

  private decodeVideoObject(object: DecodedMoqtObject, receivedAtMs: number) {
    const state = this.options.state();
    if (object.payloadKind !== "encoded_video_chunk") {
      return;
    }
    const lastLocation = state.codec.video.lastLocation;
    if (lastLocation && compareObjectLocation(object, lastLocation) <= 0) {
      return;
    }
    const location = { groupId: object.groupId, objectId: object.objectId };
    const received = this.receivedObjects++;
    state.codec.video.lastDebug = mediaObjectDebugSummary(object);
    if (this.options.shouldDebugMedia(received, this.options.videoDebugLogInterval)) {
      this.options.debugMedia(
        `视频 decode input：${state.codec.video.lastDebug} waiting=${state.codec.video.waitingForKeyframe}`,
      );
    }
    const receiveLatencyMs = latencySinceCaptureMs(object.captureTimestampUs, receivedAtMs);
    if (
      state.adaptation.video.deltaTransportMode === "stream_first" &&
      receiveLatencyMs >= this.options.staleVideoReceiveLatencyMs
    ) {
      state.codec.video.lastLocation = location;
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
      const decoderQueueDropThreshold =
        this.options.videoDecoderQueueDropThresholds[state.adaptation.video.deltaTransportMode];
      if (
        object.priority === "video_delta" &&
        decoderQueueSizeAtInput >= decoderQueueDropThreshold
      ) {
        state.codec.video.lastLocation = location;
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
        groupId: object.groupId,
        objectId: object.objectId,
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
      state.codec.video.lastLocation = location;
    } catch (error) {
      state.codec.video.decodeErrors += 1;
      this.resetVideoDecoderForKeyframe("decode_exception");
      this.options.log(
        `视频 object 解码失败：${String(error)}；last=${state.codec.video.lastDebug ?? "none"}`,
      );
    }
  }

  receive(object: DecodedMoqtObject, receivedAtMs: number) {
    this.videoReceiveBuffer.push(object, receivedAtMs);
  }
}
