import { encodeAudioPayload, wallClockTimestampUs } from "@moqcast/web-sdk";
import { AUDIO_CODEC } from "../video-profiles";
import { openAudioCapture } from "../audio-capture";
import { AudioTimestampClock } from "../audio-timestamp-clock";
import type { MediaCodecsOptions } from "./types";

type AudioEncodingOptions = Pick<
  MediaCodecsOptions,
  | "audioTrack"
  | "log"
  | "onAudioReady"
  | "recordDrop"
  | "scheduleMetricsRender"
  | "sendObject"
  | "state"
>;

export class AudioEncodingController {
  private closeAudioCapture?: () => void;
  private audioTrackProcessor?: MediaStreamTrackProcessor<AudioData>;
  private audioDataReader?: ReadableStreamDefaultReader<AudioData>;
  private audioEncoder?: AudioEncoder;

  constructor(private readonly options: AudioEncodingOptions) {}

  async stopAudioEncoder() {
    this.closeAudioCapture?.();
    this.closeAudioCapture = undefined;
    try {
      await this.audioDataReader?.cancel();
    } catch {
      /* Already stopped. */
    }
    this.audioDataReader = undefined;
    this.audioTrackProcessor = undefined;
    try {
      this.audioEncoder?.close();
    } catch {
      /* Already closed. */
    }
    this.audioEncoder = undefined;
  }

  async startAudioEncoder() {
    const state = this.options.state();
    const audioTrack = this.options.audioTrack();
    if (!audioTrack) {
      this.options.log("No microphone track available. Publishing video only.");
      return;
    }
    if (!("AudioEncoder" in window)) {
      this.options.log("This browser lacks AudioEncoder. Publishing video only.");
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
    if (capture.fallback) this.options.log("Capturing audio with AudioWorklet.");
    const audioConfig = {
      codec: AUDIO_CODEC,
      sampleRate: firstAudioData.sampleRate,
      numberOfChannels: firstAudioData.numberOfChannels,
    };
    let encoderClosed = false;
    let audioReady = false;

    let objectId = 0n;
    const groupId = 0n;
    const audioClock = new AudioTimestampClock();

    const encoder = new AudioEncoder({
      output: (chunk) => {
        const currentState = this.options.state();
        if (
          encoderClosed ||
          this.audioEncoder !== encoder ||
          currentState.session.clientState !== "publishing"
        )
          return;
        const createdAt = performance.now();
        const encodeTimestampUs = BigInt(wallClockTimestampUs());
        const captureTimestampUs = BigInt(audioClock.captureTimestamp(chunk.timestamp));
        const payload = encodeAudioPayload(chunk, audioConfig);
        const header = {
          track: "microphone/main/audio",
          groupId,
          objectId,
          captureTimestampUs,
          encodeTimestampUs,
          sendTimestampUs: 0n,
          durationUs: chunk.duration === null ? undefined : BigInt(chunk.duration),
          priority: "audio" as const,
          payloadKind: "encoded_audio_batch" as const,
        };

        objectId += 1n;
        if (!audioReady) {
          audioReady = true;
          this.options.onAudioReady?.();
        }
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
        this.options.log(`AudioEncoder error: ${error.message}`);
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
          this.options.log(`Audio encoding stopped: ${String(error)}`);
        } finally {
          value.close();
        }
      }
      if (this.audioDataReader === reader) {
        this.audioDataReader = undefined;
      }
      reader.releaseLock();
    };
    void pump().catch((error) => this.options.log(`Audio encoding loop stopped: ${String(error)}`));
    this.options.log(
      `WebCodecs Opus encoder started: ${audioConfig.sampleRate} Hz / ${audioConfig.numberOfChannels} ch.`,
    );
  }

  closeCapture() {
    this.closeAudioCapture?.();
    this.closeAudioCapture = undefined;
  }

  async cancelInput() {
    try {
      await this.audioDataReader?.cancel();
    } catch {
      /* Reader already closed. */
    }
    this.audioDataReader = undefined;
    this.audioTrackProcessor = undefined;
  }

  async flushAndClose() {
    try {
      await this.audioEncoder?.flush();
    } catch {
      /* Realtime encoder may reject flush. */
    }
    try {
      this.audioEncoder?.close();
    } catch {
      /* Already closed. */
    }
    this.audioEncoder = undefined;
  }
}
