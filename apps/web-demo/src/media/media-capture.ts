import type { ConnectionConfig } from "../app/client-config";
import type { VideoProfile } from "./video-profiles";
import type { ClientAppState } from "../app/client-state";
import { setClientState } from "../app/client-lifecycle";

export type ClientCaptureState = {
  hasLocalStream: boolean;
  localStreamSource?: ConnectionConfig["publishSource"];
};

type MediaCaptureState = Pick<ClientAppState, "session" | "capture">;

export function createMediaCaptureState(): ClientCaptureState {
  return { hasLocalStream: false };
}

type MediaCaptureControllerOptions = {
  state: () => MediaCaptureState;
  config: () => ConnectionConfig;
  currentVideoProfile: () => VideoProfile;
  render: () => void;
  log: (message: string) => void;
  stopMediaPipeline: (releaseDevices: boolean) => Promise<void>;
};

export class MediaCaptureController {
  private localStream?: MediaStream;

  constructor(private readonly options: MediaCaptureControllerOptions) {}

  get stream() {
    return this.localStream;
  }

  get videoTrack() {
    return this.localStream?.getVideoTracks()[0];
  }

  get audioTrack() {
    return this.localStream?.getAudioTracks()[0];
  }

  async startPreview() {
    const state = this.options.state();
    const config = this.options.config();
    setClientState(state, "signaling");
    this.options.render();

    if (this.localStream && state.capture.localStreamSource !== config.publishSource) {
      this.releaseLocalStream();
    }
    if (this.localStream) {
      setClientState(state, "idle");
      this.options.render();
      return;
    }

    this.localStream =
      config.publishSource === "screen"
        ? await this.captureScreenStream()
        : await this.captureCameraStream();
    state.capture.hasLocalStream = true;
    state.capture.localStreamSource = config.publishSource;

    setClientState(state, "idle");
    this.options.log(
      config.publishSource === "screen"
        ? "Screen capture started."
        : "Camera and microphone capture started.",
    );
  }

  releaseLocalStream() {
    const state = this.options.state();
    this.localStream?.getTracks().forEach((track) => track.stop());
    this.localStream = undefined;
    state.capture.hasLocalStream = false;
    state.capture.localStreamSource = undefined;
    const preview = document.querySelector<HTMLVideoElement>("#localPreview");
    if (preview) {
      preview.srcObject = null;
    }
  }

  private async captureCameraStream() {
    const videoProfile = this.options.currentVideoProfile();
    return navigator.mediaDevices.getUserMedia({
      video: {
        width: { ideal: videoProfile.width },
        height: { ideal: videoProfile.height },
        frameRate: { ideal: videoProfile.fps, max: videoProfile.fps },
      },
      audio: this.microphoneConstraints(),
    });
  }

  private async captureScreenStream() {
    if (!navigator.mediaDevices.getDisplayMedia) {
      throw new Error("This browser does not support screen sharing");
    }
    const videoProfile = this.options.currentVideoProfile();
    const displayStream = await navigator.mediaDevices.getDisplayMedia({
      video: {
        width: { ideal: videoProfile.width },
        height: { ideal: videoProfile.height },
        frameRate: { ideal: videoProfile.fps, max: videoProfile.fps },
      },
      audio: false,
    });
    const stream = new MediaStream(displayStream.getVideoTracks());
    const screenTrack = stream.getVideoTracks()[0];
    screenTrack?.addEventListener("ended", () => {
      const state = this.options.state();
      this.options.log("Screen sharing stopped.");
      if (state.session.clientState === "publishing") {
        void this.options
          .stopMediaPipeline(true)
          .catch((error) => this.options.log(`Could not stop the stream: ${String(error)}`));
      } else {
        this.releaseLocalStream();
        this.options.render();
      }
    });
    try {
      const micStream = await navigator.mediaDevices.getUserMedia({
        video: false,
        audio: this.microphoneConstraints(),
      });
      micStream.getAudioTracks().forEach((track) => stream.addTrack(track));
    } catch (error) {
      this.options.log(
        `Microphone unavailable. Sharing the screen without audio: ${String(error)}`,
      );
    }
    return stream;
  }

  private microphoneConstraints(): MediaTrackConstraints {
    return {
      channelCount: { ideal: 2 },
      sampleRate: { ideal: 48000 },
      echoCancellation: true,
      noiseSuppression: true,
    };
  }
}
