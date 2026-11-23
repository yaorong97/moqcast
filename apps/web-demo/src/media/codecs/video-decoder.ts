import {
  compareObjectLocation,
  latencySinceCaptureMs,
  mediaObjectDebugSummary,
  type DecodedMoqtObject,
} from "@moqcast/web-sdk";
import { VideoReceiveBuffer } from "../video-receive-buffer";
import type { MediaCodecsOptions, VideoPresentationTiming } from "./types";

function annexBAvcCodec(payload: Uint8Array): string {
  for (let i = 0; i + 6 < payload.length; i++) {
    // The three-byte prefix also matches the last three bytes of a four-byte start code.
    if (
      payload[i] === 0 &&
      payload[i + 1] === 0 &&
      payload[i + 2] === 1 &&
      (payload[i + 3] & 0x1f) === 7
    ) {
      // The SPS begins with profile_idc, constraints and level_idc.
      const profile = payload.subarray(i + 4, i + 7);
      return `avc1.${Array.from(profile, (byte) => byte.toString(16).padStart(2, "0")).join("")}`;
    }
  }
  throw new Error("H.264 Annex-B 关键帧缺少 SPS");
}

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
  private configuredCodec?: string;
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
    this.configuredCodec = undefined;
  }

  resetVideoDecoderForKeyframe(reason: string) {
    const state = this.options.state();
    state.codec.video.waitingForKeyframe = true;
    this.timingsByPresentationTimestamp.clear();
    this.close();
    this.options.requestKeyframe(reason);
  }

  private configureVideoDecoder(codec: string) {
    if (this.videoDecoder && this.configuredCodec === codec) return;
    if (!("VideoDecoder" in window)) {
      throw new Error("当前浏览器缺少 VideoDecoder");
    }
    this.close();
    this.timingsByPresentationTimestamp.clear();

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

    this.videoDecoder = decoder;
    this.configuredCodec = codec;
    // Omitting description tells WebCodecs that AVC chunks use Annex-B.
    decoder.configure({ codec, optimizeForLatency: true });
    this.options.debugMedia(`VideoDecoder configured codec=${codec}`);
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
      if (object.priority === "video_keyframe") {
        const { catalog } = state;
        const track = catalog.videoTracks.find(
          (entry) =>
            entry.track === catalog.selectedTrack &&
            entry.namespace.publisher_id === catalog.selectedTrackPublisherId,
        );
        const codec = track?.codec.toLowerCase() === "vp8" ? "vp8" : annexBAvcCodec(object.payload);
        this.configureVideoDecoder(codec);
      }
      const decoder = this.videoDecoder;
      if (!decoder) return;
      const decoderQueueSizeAtInput = decoder.decodeQueueSize;
      const decoderQueueDropThreshold =
        this.options.videoDecoderQueueDropThresholds[state.adaptation.video.deltaTransportMode];
      if (
        object.priority === "video_delta" &&
        decoderQueueSizeAtInput >= decoderQueueDropThreshold
      ) {
        state.codec.video.lastLocation = location;
        this.options.recordDrop("video_delta", "decoder_queue");
        // Delta frames may depend on the dropped frame. Reset immediately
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
