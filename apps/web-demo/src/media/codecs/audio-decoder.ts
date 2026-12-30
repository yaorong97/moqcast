import {
  decodeAudioPayload,
  hexPrefix,
  mediaObjectDebugSummary,
  type DecodedMoqtObject,
} from "@moqcast/web-sdk";
import { AUDIO_CODEC } from "../video-profiles";
import { AudioReceiveBuffer } from "../audio-receive-buffer";
import type { AudioCodecConfig, MediaCodecsOptions } from "./types";

type AudioDecodingOptions = Pick<
  MediaCodecsOptions,
  | "audioDebugLogInterval"
  | "debugMedia"
  | "log"
  | "playDecodedAudio"
  | "recordDrop"
  | "scheduleMetricsRender"
  | "shouldDebugMedia"
  | "state"
>;

export class AudioDecodingController {
  private audioDecoder?: AudioDecoder;
  private audioDecoderConfig?: AudioCodecConfig;
  private nextTimestampUs?: number;
  private receivedObjects = 0;
  private readonly audioReceiveBuffer = new AudioReceiveBuffer((object) =>
    this.decodeAudioObject(object),
  );

  constructor(private readonly options: AudioDecodingOptions) {}

  resetAudioReception() {
    this.audioReceiveBuffer.reset();
    this.close();
  }

  close() {
    try {
      this.audioDecoder?.close();
    } catch {
      /* Already closed. */
    }
    this.audioDecoder = undefined;
    this.audioDecoderConfig = undefined;
    this.nextTimestampUs = undefined;
  }

  private ensureAudioDecoder(config: AudioCodecConfig) {
    if (
      this.audioDecoder &&
      this.audioDecoderConfig?.sampleRate === config.sampleRate &&
      this.audioDecoderConfig?.numberOfChannels === config.numberOfChannels
    ) {
      return this.audioDecoder;
    }
    if (!("AudioDecoder" in window)) {
      throw new Error("This browser does not support AudioDecoder");
    }
    try {
      this.audioDecoder?.close();
    } catch {
      // Decoder may already be closed.
    }

    const decoder = new AudioDecoder({
      output: (audioData) => {
        const currentState = this.options.state();
        if (this.audioDecoder !== decoder) {
          audioData.close();
          return;
        }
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
        this.options.log(
          `AudioDecoder error: ${error.message}, last=${currentState.codec.audio.lastDebug ?? "none"}`,
        );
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
      if (
        this.options.shouldDebugMedia(this.receivedObjects++, this.options.audioDebugLogInterval)
      ) {
        this.options.debugMedia(`Audio decoder input: ${state.codec.audio.lastDebug}`);
      }
      const timestampUs = Number(object.captureTimestampUs);
      // Chromium's Opus decoder advances its output clock by decoded samples,
      // even when input timestamps jump over lost packets. Start a new clock
      // at a discontinuity; otherwise audio stays behind live video forever.
      if (
        this.nextTimestampUs !== undefined &&
        Math.abs(timestampUs - this.nextTimestampUs) > 1000
      ) {
        this.close();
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
          timestamp: timestampUs,
          duration: object.durationUs,
          data: chunk,
        }),
      );
      this.nextTimestampUs =
        object.durationUs !== undefined && Number(object.durationUs) > 0
          ? timestampUs + Number(object.durationUs)
          : undefined;
    } catch (error) {
      state.codec.audio.decodeErrors += 1;
      this.options.log(
        `Could not decode audio object: ${String(error)}, last=${state.codec.audio.lastDebug ?? mediaObjectDebugSummary(object)}`,
      );
    }
  }

  receive(object: DecodedMoqtObject) {
    const state = this.options.state();
    state.counters.receivedAudioObjects += 1;
    state.counters.receivedAudioBytes += object.payloadLen;
    this.audioReceiveBuffer.push(object);
  }
}
