import type { DecodedMoqtObject } from "@moqcast/web-sdk";
import type { VideoProfile } from "./video-profiles";
import type { MediaCodecsOptions } from "./codecs/types";
import { AudioEncodingController } from "./codecs/audio-encoder";
import { AudioDecodingController } from "./codecs/audio-decoder";
import { VideoEncodingController } from "./codecs/video-encoder";
import { VideoDecodingController } from "./codecs/video-decoder";

export { createMediaCodecState } from "./codecs/state";
export type { ClientCodecState } from "./codecs/state";
export type { AudioCodecConfig, VideoPresentationTiming } from "./codecs/types";

/** Coordinates codec lifecycle; each audio/video direction owns its resources. */
export class MediaCodecsController {
  private readonly videoEncoding: VideoEncodingController;
  private readonly audioEncoding: AudioEncodingController;
  private readonly videoDecoding: VideoDecodingController;
  private readonly audioDecoding: AudioDecodingController;

  constructor(options: MediaCodecsOptions) {
    this.videoEncoding = new VideoEncodingController(options);
    this.audioEncoding = new AudioEncodingController(options);
    this.videoDecoding = new VideoDecodingController(options);
    this.audioDecoding = new AudioDecodingController(options);
  }

  hasVideoEncoder() {
    return this.videoEncoding.hasVideoEncoder();
  }
  configureVideoEncoder(profile: VideoProfile, reset: boolean) {
    return this.videoEncoding.configureVideoEncoder(profile, reset);
  }
  startVideoEncoder() {
    return this.videoEncoding.startVideoEncoder();
  }
  startAudioEncoder() {
    return this.audioEncoding.startAudioEncoder();
  }
  stopAudioEncoder() {
    return this.audioEncoding.stopAudioEncoder();
  }
  resetVideoReception() {
    this.videoDecoding.resetVideoReception();
  }
  resetAudioReception() {
    this.audioDecoding.resetAudioReception();
  }
  resetVideoDecoderForKeyframe(reason: string) {
    this.videoDecoding.resetVideoDecoderForKeyframe(reason);
  }

  decodeMediaObject(object: DecodedMoqtObject, receivedAtMs: number) {
    if (object.payloadKind === "encoded_video_chunk")
      this.videoDecoding.receive(object, receivedAtMs);
    if (object.payloadKind === "encoded_audio_batch") this.audioDecoding.receive(object);
  }

  async stop() {
    this.audioEncoding.closeCapture();
    this.resetAudioReception();
    this.resetVideoReception();
    await this.videoEncoding.cancelInput();
    await this.audioEncoding.cancelInput();
    await this.videoEncoding.flushAndClose();
    await this.audioEncoding.flushAndClose();
    this.videoDecoding.close();
    this.audioDecoding.close();
  }
}
