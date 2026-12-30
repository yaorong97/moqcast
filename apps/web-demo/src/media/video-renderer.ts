import { latencySinceCaptureMs } from "@moqcast/web-sdk";
import { VIDEO_HEIGHT, VIDEO_WIDTH } from "./video-profiles";
import type { PaintLatencySample } from "../app/test-bridge";
import type { ClientMediaCountersState } from "../observability/metrics";
import type { ClientTelemetryState } from "../observability/telemetry-state";
import type { ClientCodecState } from "./codecs/state";
import { createVideoPlaybackState, type ClientVideoPlaybackState } from "./playback-state";
import type { ClientAdaptationState, ClientPublisherSendState } from "./publisher/state";
import type { ClientTransportState } from "./transport/state";

export { createVideoPlaybackState, type ClientVideoPlaybackState };

export type RemoteFrameTiming = {
  captureTimestampUs: number;
  receivedAtMs: number;
  encodeTimestampUs: number;
  sendTimestampUs: number;
  relayIngestTimestampUs: number;
  relayFanoutTimestampUs: number;
  decodedAtMs: number;
  groupId: bigint;
  objectId: bigint;
  priority: string;
  decoderQueueSizeAtInput: number;
};

export type VideoRendererState = {
  video: ClientVideoPlaybackState;
  counters: ClientMediaCountersState;
  publisherSend: ClientPublisherSendState;
  codec: ClientCodecState;
  adaptation: ClientAdaptationState;
  telemetry: ClientTelemetryState;
  transport: ClientTransportState;
};

export type VideoRendererOptions = {
  maxPaintSamples: number;
  state: () => VideoRendererState;
  phase: () => string;
  onPaint: (captureTimestampUs?: number) => void;
};

type PaintLatencySampleInput = {
  sampleId: number;
  phase: string;
  state: VideoRendererState;
  timing: RemoteFrameTiming;
  gapMs?: number;
  paintedAtEpochMs: number;
  paintLatencyMs: number;
  receiveLatencyMs: number;
  receiveToDecodeMs: number;
  decodeLatencyMs: number;
  decodeToPaintMs: number;
};

function makePaintLatencySample(input: PaintLatencySampleInput): PaintLatencySample {
  return {
    sample_id: input.sampleId,
    phase: input.phase,
    painted_frame: input.state.counters.paintedFrames,
    capture_timestamp_us: input.timing.captureTimestampUs,
    painted_at_epoch_ms: input.paintedAtEpochMs,
    paint_latency_ms: input.paintLatencyMs,
    received_at_epoch_ms: input.timing.receivedAtMs,
    encoded_at_epoch_ms: input.timing.encodeTimestampUs / 1000,
    sent_at_epoch_ms: input.timing.sendTimestampUs / 1000,
    relay_ingest_at_epoch_ms: input.timing.relayIngestTimestampUs
      ? input.timing.relayIngestTimestampUs / 1000
      : undefined,
    relay_fanout_at_epoch_ms: input.timing.relayFanoutTimestampUs
      ? input.timing.relayFanoutTimestampUs / 1000
      : undefined,
    decoded_at_epoch_ms: input.timing.decodedAtMs,
    capture_to_encode_ms: Math.max(
      0,
      Math.round(input.timing.encodeTimestampUs / 1000 - input.timing.captureTimestampUs / 1000),
    ),
    encode_to_send_ms: Math.max(
      0,
      Math.round(input.timing.sendTimestampUs / 1000 - input.timing.encodeTimestampUs / 1000),
    ),
    publisher_to_relay_ms: input.timing.relayIngestTimestampUs
      ? Math.max(
          0,
          Math.round(
            input.timing.relayIngestTimestampUs / 1000 - input.timing.sendTimestampUs / 1000,
          ),
        )
      : undefined,
    relay_queue_ms:
      input.timing.relayIngestTimestampUs && input.timing.relayFanoutTimestampUs
        ? Math.max(
            0,
            Math.round(
              input.timing.relayFanoutTimestampUs / 1000 -
                input.timing.relayIngestTimestampUs / 1000,
            ),
          )
        : undefined,
    relay_to_receive_ms: input.timing.relayFanoutTimestampUs
      ? Math.max(
          0,
          Math.round(input.timing.receivedAtMs - input.timing.relayFanoutTimestampUs / 1000),
        )
      : undefined,
    send_to_receive_ms: Math.max(
      0,
      Math.round(input.timing.receivedAtMs - input.timing.sendTimestampUs / 1000),
    ),
    receive_latency_ms: input.receiveLatencyMs,
    receive_to_decode_ms: input.receiveToDecodeMs,
    decode_latency_ms: input.decodeLatencyMs,
    decode_to_paint_ms: input.decodeToPaintMs,
    object_group_id: Number(input.timing.groupId),
    object_id: Number(input.timing.objectId),
    object_priority: input.timing.priority,
    decoder_queue_size_at_input: input.timing.decoderQueueSizeAtInput,
    decoder_queue_drop_count: input.state.publisherSend.drops.reasons.decoder_queue,
    keyframe_requests_sent: input.state.telemetry.keyframe.sent,
    paint_gap_ms: input.gapMs,
    congestion_state: input.state.adaptation.congestion.current,
    pending_objects: input.state.publisherSend.pending.objects,
    video_profile: input.state.adaptation.profile.current,
    rate_control_mode: input.state.adaptation.rateControl.mode,
    rate_control_target_bps: input.state.adaptation.rateControl.estimate?.targetBitrateBps,
    rate_control_state: input.state.adaptation.rateControl.estimate?.state,
    rate_control_confidence: input.state.adaptation.rateControl.estimate?.confidence,
    rate_control_source: input.state.adaptation.rateControl.estimate?.source,
    acknowledged_goodput_kbps: input.state.transport.media.stats?.acknowledgedGoodputKbps,
    quic_queue_delay_ms: input.state.transport.media.stats?.queueDelayMs,
    quic_loss_per_mille: input.state.transport.media.stats?.packetLossPerMille,
    waiting_for_keyframe: input.state.codec.video.waitingForKeyframe,
  };
}

export class VideoRenderer {
  private latestFrame?: VideoFrame;
  private latestTiming?: RemoteFrameTiming;
  private paintScheduled = false;
  private paintSampleId = 0;
  private readonly paintSamples: PaintLatencySample[] = [];

  constructor(private readonly options: VideoRendererOptions) {}

  setFrame(frame: VideoFrame, timing: RemoteFrameTiming | undefined) {
    this.latestFrame?.close();
    this.latestFrame = frame;
    this.latestTiming = timing;
    this.schedulePaint();
  }

  schedulePaint() {
    if (this.paintScheduled) {
      return;
    }
    this.paintScheduled = true;
    requestAnimationFrame(() => {
      this.paintScheduled = false;
      this.paint();
    });
  }

  drainPaintSamples() {
    return this.paintSamples.splice(0, this.paintSamples.length);
  }

  clearPaintSamples() {
    this.paintSamples.length = 0;
  }

  reset() {
    this.closeLatestFrame();
    this.clearCanvas();
  }

  closeLatestFrame() {
    this.latestFrame?.close();
    this.latestFrame = undefined;
    this.latestTiming = undefined;
  }

  clearCanvas() {
    const canvas = document.querySelector<HTMLCanvasElement>("#remoteCanvas");
    const context = canvas?.getContext("2d");
    if (canvas && context) {
      context.clearRect(0, 0, canvas.width, canvas.height);
    }
  }

  private paint() {
    const frame = this.latestFrame;
    const canvas = document.querySelector<HTMLCanvasElement>("#remoteCanvas");
    const context = canvas?.getContext("2d");
    if (!frame || !canvas || !context) {
      return;
    }

    const state = this.options.state();
    const now = performance.now();
    let gapMs: number | undefined;
    if (state.video.lastPaintedFrameAt !== undefined) {
      gapMs = now - state.video.lastPaintedFrameAt;
      if (gapMs >= state.adaptation.video.continuousPlaybackGapThresholdMs) {
        state.adaptation.video.decodeGapCount += 1;
        state.adaptation.video.decodeMaxGapMs = Math.max(
          state.adaptation.video.decodeMaxGapMs,
          gapMs,
        );
      }
    }
    state.video.lastPaintedFrameAt = now;

    const displayWidth = frame.displayWidth || VIDEO_WIDTH;
    const displayHeight = frame.displayHeight || VIDEO_HEIGHT;
    if (canvas.width !== displayWidth || canvas.height !== displayHeight) {
      canvas.width = displayWidth;
      canvas.height = displayHeight;
    }

    context.drawImage(frame, 0, 0, canvas.width, canvas.height);
    state.counters.paintedFrames += 1;
    if (this.latestTiming) {
      this.recordPaintSample(state, this.latestTiming, gapMs, performance.timeOrigin + now);
    }
    this.options.onPaint(this.latestTiming?.captureTimestampUs);
  }

  private recordPaintSample(
    state: VideoRendererState,
    timing: RemoteFrameTiming,
    gapMs: number | undefined,
    paintedAtEpochMs: number,
  ) {
    const paintLatencyMs = latencySinceCaptureMs(timing.captureTimestampUs, paintedAtEpochMs);
    state.codec.latency.lastPaintMs = paintLatencyMs;
    const receiveLatencyMs = Math.max(
      0,
      Math.round(timing.receivedAtMs - timing.captureTimestampUs / 1000),
    );
    const receiveToDecodeMs = Math.max(0, Math.round(timing.decodedAtMs - timing.receivedAtMs));
    const decodeLatencyMs = Math.max(
      0,
      Math.round(timing.decodedAtMs - timing.captureTimestampUs / 1000),
    );
    const decodeToPaintMs = Math.max(0, Math.round(paintedAtEpochMs - timing.decodedAtMs));
    state.codec.latency.lastReceiveMs = receiveLatencyMs;
    state.codec.latency.lastReceiveToDecodeMs = receiveToDecodeMs;
    state.codec.latency.lastDecodeToPaintMs = decodeToPaintMs;
    this.paintSampleId += 1;
    this.paintSamples.push(
      makePaintLatencySample({
        sampleId: this.paintSampleId,
        phase: this.options.phase(),
        state,
        timing,
        gapMs,
        paintedAtEpochMs,
        paintLatencyMs,
        receiveLatencyMs,
        receiveToDecodeMs,
        decodeLatencyMs,
        decodeToPaintMs,
      }),
    );
    if (this.paintSamples.length > this.options.maxPaintSamples) {
      this.paintSamples.splice(0, this.paintSamples.length - this.options.maxPaintSamples);
    }
  }
}
