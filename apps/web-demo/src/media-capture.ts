import type { ConnectionConfig } from "./client-config";
import type { VideoProfile } from "./video-profiles";
import type { ClientState } from "./client-state";

type MediaCaptureState = {
  clientState: ClientState;
  localStream?: MediaStream;
  localStreamSource?: ConnectionConfig["publishSource"];
};

type MediaCaptureControllerOptions = {
  state: () => MediaCaptureState;
  config: () => ConnectionConfig;
  currentVideoProfile: () => VideoProfile;
  render: () => void;
  log: (message: string) => void;
  stopMediaPipeline: (releaseDevices: boolean) => Promise<void>;
};

export class MediaCaptureController {
  constructor(private readonly options: MediaCaptureControllerOptions) {}

  async startPreview() {
    const state = this.options.state();
    const config = this.options.config();
    state.clientState = "signaling";
    this.options.render();

    if (state.localStream && state.localStreamSource !== config.publishSource) {
      this.releaseLocalStream();
    }
    if (state.localStream) {
      state.clientState = "idle";
      this.options.render();
      return;
    }

    state.localStream =
      config.publishSource === "screen"
        ? await this.captureScreenStream()
        : await this.captureCameraStream();
    state.localStreamSource = config.publishSource;

    state.clientState = "idle";
    this.options.log(
      config.publishSource === "screen"
        ? "已获取屏幕画面和麦克风。"
        : "已获取本地摄像头和麦克风。",
    );
  }

  releaseLocalStream() {
    const state = this.options.state();
    state.localStream?.getTracks().forEach((track) => track.stop());
    state.localStream = undefined;
    state.localStreamSource = undefined;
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
      throw new Error("当前浏览器不支持屏幕共享");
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
      this.options.log("屏幕共享已停止。");
      if (state.clientState === "publishing") {
        void this.options.stopMediaPipeline(true).catch((error) =>
          this.options.log(`停止失败：${String(error)}`),
        );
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
      this.options.log(`麦克风获取失败，继续仅发布屏幕画面：${String(error)}`);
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
