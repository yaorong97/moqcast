import {
  ENCODED_FRAME_OBJECT_FORMAT,
  MOQ_DRAFT_VERSION,
  type MoqCastBrowserClient,
  type MoqCastBrowserSession,
  type SessionResponse,
  type SignalingEvent,
  type TrackCatalogEntry,
} from "@moqcast/web-sdk";
import {
  connectionNamespace,
  type ConnectionConfig,
} from "./client-config";
import {
  advertisedVideoProfiles,
  AUDIO_CHANNELS,
  AUDIO_CODEC,
  AUDIO_SAMPLE_RATE,
  VIDEO_CODEC,
  type VideoProfile,
} from "./video-profiles";
import type { ClientState } from "./client-state";
import type { CongestionState } from "./publisher-send-controller";
import { SignalingChannel } from "./signaling-channel";

type SessionRole = "publisher" | "subscriber";

type SessionSignalingState = {
  clientState: ClientState;
  sessionRole?: SessionRole;
  session?: SessionResponse;
  browserSession?: MoqCastBrowserSession;
  signaling?: SignalingChannel<CongestionState>;
  availableTracks: TrackCatalogEntry[];
  selectedTrack: string;
  videoProfile: ConnectionConfig["videoProfile"];
  forceNextKeyframe: boolean;
  keyframeRequestsReceived: number;
  keyframeRequestsSent: number;
  lastKeyframeRequestAt?: number;
};

type SessionSignalingControllerOptions = {
  state: () => SessionSignalingState;
  browserClient: () => MoqCastBrowserClient;
  config: () => ConnectionConfig;
  currentVideoProfile: () => VideoProfile;
  applyServerVideoProfilePolicy: () => void;
  onQoeReport: (event: Extract<SignalingEvent<CongestionState>, { type: "subscriber.qoe.report" }>) => void;
  onAdaptationRequest: (event: Extract<SignalingEvent<CongestionState>, { type: "publisher.adaptation.request" }>) => void;
  render: () => void;
  scheduleMetricsRender: () => void;
  log: (message: string) => void;
  keyframeRequestHoldMs: number;
  keyframeRequestMinIntervalMs: number;
};

export class SessionSignalingController {
  private publisherTracksReady = false;
  private publishedTracksAnnounced = false;

  constructor(private readonly options: SessionSignalingControllerOptions) {}

  async createSession(role: SessionRole) {
    const state = this.options.state();
    const config = this.options.config();
    this.publisherTracksReady = false;
    this.publishedTracksAnnounced = false;
    state.clientState = "signaling";
    this.options.render();
    const selectedTrack = role === "subscriber" ? this.selectedTrackEntry() : undefined;

    const browserSession = await this.options.browserClient().openSession({
      role,
      ...connectionNamespace(config),
      user_id: config.userId,
      // A subscriber may create its session before the signaling room snapshot
      // arrives. Keep the explicitly configured publisher as the fallback so
      // automated clients and fast joins do not accidentally target themselves.
      target_publisher_id:
        role === "subscriber"
          ? selectedTrack?.namespace.publisher_id ?? config.targetPublisherId
          : undefined,
      capabilities: {
        transports: ["webtransport"],
        moq_draft: MOQ_DRAFT_VERSION,
        object_formats: [ENCODED_FRAME_OBJECT_FORMAT],
        media_protocols: ["moqt"],
        video_codecs: advertisedVideoProfiles(config, state.videoProfile).map((profile) => ({
          codec: VIDEO_CODEC,
          width: profile.width,
          height: profile.height,
          fps: profile.fps,
          bitrate_bps: profile.bitrateBps,
        })),
        audio_codecs: [
          {
            codec: AUDIO_CODEC,
            sample_rate: AUDIO_SAMPLE_RATE,
            channels: AUDIO_CHANNELS,
          },
        ],
        tracks:
          role === "publisher"
            ? ["camera/main/video", "microphone/main/audio"]
            : [],
      },
    });
    state.browserSession = browserSession;
    state.session = browserSession.session;
    const negotiatedMediaProtocol =
      state.session.selected.media_protocol ??
      (state.session.selected as { mediaProtocol?: string }).mediaProtocol ??
      "moqt";
    if (negotiatedMediaProtocol !== "moqt") {
      throw new Error(
        `服务端协商了 ${negotiatedMediaProtocol}，但当前 Web 播放器只实现 MOQT。`,
      );
    }
    if (state.session.selected.media_protocol === undefined) {
      state.session.selected.media_protocol = "moqt";
    }
    state.sessionRole = role;
    if (role === "publisher") {
      this.options.applyServerVideoProfilePolicy();
    }
    this.options.log(
      `信令 session 创建成功：${state.session.session_id}，媒体端点 ${state.session.endpoint}`,
    );

    this.connectSignalingSocket();
    return state.session;
  }

  connectSignalingSocket() {
    const state = this.options.state();
    state.signaling?.close();
    if (!state.session) {
      return;
    }
    const signaling = new SignalingChannel<CongestionState>();
    state.signaling = signaling;
    signaling.connect(state.session, (session) => this.options.browserClient().connectSignalingSocket(session), {
      onOpen: () => {
        this.options.log("WebSocket 信令已连接。");
        if (state.sessionRole === "publisher") {
          this.announcePublishedTracks();
        } else if (state.sessionRole === "subscriber") {
          this.requestKeyframe("subscriber_join");
        }
      },
      onEvent: (event, raw) => {
        this.options.log(`信令事件：${raw}`);
        this.handleSignalingEvent(event);
      },
      onClose: () => this.options.log("WebSocket 信令已关闭。"),
      onError: () => this.options.log("WebSocket 信令出错。"),
    });
  }

  async closeSignalingSession() {
    const state = this.options.state();
    const session = state.session;
    if (!session) {
      return;
    }
    try {
      const response = state.browserSession
        ? await state.browserSession.close()
        : await this.options.browserClient().closeSession(session);
      if (response && !response.ok && response.status !== 404) {
        this.options.log(`信令 session 关闭失败：${response.status}`);
      }
    } catch (error) {
      this.options.log(`信令 session 关闭请求失败：${String(error)}`);
    } finally {
      state.session = undefined;
      state.browserSession = undefined;
      state.sessionRole = undefined;
    }
  }

  sendSignalingEvent(event: unknown) {
    return this.options.state().signaling?.send(event) ?? false;
  }

  closeSignalingSocket() {
    const state = this.options.state();
    const signaling = state.signaling;
    if (!signaling) {
      return;
    }
    if (state.sessionRole === "publisher" && signaling.isOpen) {
      this.announceUnpublishedTracks();
    }
    signaling.close();
    state.signaling = undefined;
  }

  requestKeyframe(reason: string) {
    const state = this.options.state();
    if (state.sessionRole !== "subscriber" || !state.signaling?.isOpen) {
      return;
    }
    const now = performance.now();
    if (state.lastKeyframeRequestAt && now - state.lastKeyframeRequestAt < this.options.keyframeRequestMinIntervalMs) {
      return;
    }
    state.lastKeyframeRequestAt = now;
    state.keyframeRequestsSent += 1;
    const track = this.selectedTrackEntry();
    if (!this.sendSignalingEvent({
      type: "video.keyframe.request",
      track: state.selectedTrack,
      publisher_id: track?.namespace.publisher_id,
      reason,
      requested_by: state.session?.session_id,
    })) {
      return;
    }
    this.options.log(`已请求发布端发送关键帧：${state.selectedTrack} (${reason})`);
    this.options.scheduleMetricsRender();
  }

  markPublisherTracksReady() {
    this.publisherTracksReady = true;
    this.announcePublishedTracks();
  }

  private announcePublishedTracks() {
    if (
      !this.publisherTracksReady ||
      this.publishedTracksAnnounced ||
      !this.options.state().signaling?.isOpen
    ) {
      return;
    }
    const state = this.options.state();
    const config = this.options.config();
    const videoProfile = this.options.currentVideoProfile();
    const namespace = state.session?.namespace ?? {
      ...connectionNamespace(config),
      publisher_id: config.userId,
    };
    const tracks: TrackCatalogEntry[] = [
      {
        namespace,
        track: "camera/main/video",
        kind: "video",
        codec: VIDEO_CODEC,
        width: videoProfile.width,
        height: videoProfile.height,
        fps: videoProfile.fps,
        bitrate_bps: videoProfile.bitrateBps,
      },
      {
        namespace,
        track: "microphone/main/audio",
        kind: "audio",
        codec: AUDIO_CODEC,
      },
    ];
    for (const track of tracks) {
      if (!this.sendSignalingEvent({ type: "track.published", track })) {
        return;
      }
    }
    this.publishedTracksAnnounced = true;
    this.options.log("已广播发布 track catalog。");
  }

  private announceUnpublishedTracks() {
    const state = this.options.state();
    if (state.sessionRole !== "publisher" || !state.session) {
      return;
    }
    const tracks: TrackCatalogEntry[] = [
      { namespace: state.session.namespace, track: "camera/main/video", kind: "video", codec: VIDEO_CODEC },
      { namespace: state.session.namespace, track: "microphone/main/audio", kind: "audio", codec: AUDIO_CODEC },
    ];
    for (const track of tracks) {
      this.sendSignalingEvent({ type: "track.unpublished", track });
    }
    this.options.log("已广播取消发布 track catalog。");
  }

  private handleSignalingEvent(event: SignalingEvent<CongestionState>) {
    const state = this.options.state();
    if (event.type === "room.snapshot") {
      state.availableTracks = event.tracks.filter((track) => track.kind === "video");
      if (state.availableTracks[0]) {
        state.selectedTrack = state.availableTracks[0].track;
      }
      this.options.render();
      return;
    }
    if (event.type === "track.published" && event.track.kind === "video") {
      const exists = state.availableTracks.some((track) => track.track === event.track.track);
      if (!exists) {
        state.availableTracks = [...state.availableTracks, event.track];
      }
      state.selectedTrack = event.track.track;
      this.options.render();
      return;
    }
    if (event.type === "track.unpublished" && event.track.kind === "video") {
      state.availableTracks = state.availableTracks.filter((track) => track.track !== event.track.track);
      if (state.selectedTrack === event.track.track) {
        state.selectedTrack = state.availableTracks[0]?.track ?? "camera/main/video";
      }
      this.options.render();
      return;
    }
    if (event.type === "session.closed") {
      this.options.log(`信令 session 已关闭：${event.session_id} (${event.role})`);
      return;
    }
    if (event.type === "video.keyframe.request") {
      if (state.clientState === "publishing") {
        const now = performance.now();
        if (state.lastKeyframeRequestAt === undefined || now - state.lastKeyframeRequestAt >= this.options.keyframeRequestHoldMs) {
          state.forceNextKeyframe = true;
          state.lastKeyframeRequestAt = now;
        }
        state.keyframeRequestsReceived += 1;
        this.options.log(`收到关键帧请求：${event.track} (${event.reason})，下一帧将强制关键帧。`);
        this.options.scheduleMetricsRender();
      }
      return;
    }
    if (event.type === "subscriber.qoe.report") {
      this.options.onQoeReport(event);
      return;
    }
    if (event.type === "publisher.adaptation.request") {
      this.options.onAdaptationRequest(event);
    }
  }

  private selectedTrackEntry() {
    const state = this.options.state();
    return state.availableTracks.find((track) => track.track === state.selectedTrack);
  }
}
