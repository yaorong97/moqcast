import {
  ENCODED_FRAME_OBJECT_FORMAT,
  MOQ_DRAFT_VERSION,
  type MoqCastBrowserClient,
  type MoqCastBrowserSession,
  type RelayStatsResponse,
  type SessionResponse,
  type SignalingEvent,
  type TrackCatalogEntry,
  validateRelayStatsResponse,
} from "@moqcast/web-sdk";
import {
  connectionNamespace,
  type ConnectionConfig,
} from "../app/client-config";
import {
  advertisedVideoProfiles,
  AUDIO_CHANNELS,
  AUDIO_CODEC,
  AUDIO_SAMPLE_RATE,
  VIDEO_CODEC,
  type VideoProfile,
} from "../media/video-profiles";
import type { ClientAppState } from "../app/client-state";
import { setClientState, type ClientState } from "../app/client-lifecycle";
import type { CongestionState } from "../media/publisher-send-controller";
import { SignalingChannel } from "./signaling-channel";

type SessionRole = "publisher" | "subscriber";

const TRACK_CATALOG_WAIT_TIMEOUT_MS = 5_000;

export type ClientSessionState = {
  clientState: ClientState;
  role?: SessionRole;
  response?: SessionResponse;
};

export type ClientTrackCatalogState = {
  revision?: number;
  lastReceivedVideoTrack?: string;
  videoTracks: TrackCatalogEntry[];
  audioTracks: TrackCatalogEntry[];
  selectedTrack: string;
  pairedAudio?: string;
  selectedTrackPublisherId?: string;
  relayStats?: RelayStatsResponse;
  relayStatsError?: string;
};

type SessionSignalingState =
  Pick<ClientAppState, "session" | "catalog" | "adaptation" | "telemetry">;

export function createSessionState(): ClientSessionState {
  return {
    clientState: "idle",
  };
}

export function createTrackCatalogState(): ClientTrackCatalogState {
  return {
    videoTracks: [],
    audioTracks: [],
    selectedTrack: "camera/main/video",
  };
}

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
  updateRelayStats: () => void;
  onRelayStatsUpdated?: (stats: RelayStatsResponse) => void;
  log: (message: string) => void;
  onAudioTracksChanged: () => void;
  keyframeRequestHoldMs: number;
  keyframeRequestMinIntervalMs: number;
};

export class SessionSignalingController {
  private browserSession?: MoqCastBrowserSession;
  private signaling?: SignalingChannel<CongestionState>;
  private publisherTracksReady = false;
  private publishedTracksAnnounced = false;
  private audioTrackReady = false;
  private audioTrackAnnounced = false;
  private resolveSubscriberTrackCatalog?: () => void;
  private subscriberTrackCatalogReady?: Promise<void>;

  constructor(private readonly options: SessionSignalingControllerOptions) {}

  get session() {
    return this.browserSession;
  }

  get isSignalingOpen() {
    return this.signaling?.isOpen ?? false;
  }

  async fetchRelayStats() {
    const state = this.options.state();
    const relayStatsUrl = this.options.config().relayStatsUrl;
    if (!relayStatsUrl) {
      state.catalog.relayStats = undefined;
      state.catalog.relayStatsError = undefined;
      this.options.updateRelayStats();
      return;
    }
    try {
      const response = await fetch(relayStatsUrl, { cache: "no-store" });
      if (!response.ok) {
        throw new Error(`stats request failed: ${response.status}`);
      }
      const raw = (await response.json()) as unknown;
      if (!validateRelayStatsResponse(raw)) {
        throw new Error("unsupported relay stats protocol version");
      }
      const stats = raw as RelayStatsResponse;
      state.catalog.relayStats = stats;
      state.catalog.relayStatsError = undefined;
      this.options.onRelayStatsUpdated?.(stats);
    } catch (error) {
      state.catalog.relayStatsError = String(error);
    }
    this.options.updateRelayStats();
  }

  async createSession(role: SessionRole, targetPublisherId?: string) {
    const state = this.options.state();
    const config = this.options.config();
    this.publisherTracksReady = false;
    this.publishedTracksAnnounced = false;
    this.audioTrackReady = false;
    this.audioTrackAnnounced = false;
    // Revision comparison is scoped to one signaling connection. The first
    // snapshot on a new connection establishes the local baseline.
    state.catalog.revision = undefined;
    if (role === "subscriber" && targetPublisherId === undefined) {
      // A token binds a subscriber to one publisher. Discard an old room
      // catalog so the first session can discover the current publisher.
      state.catalog.videoTracks = [];
      state.catalog.audioTracks = [];
      state.catalog.selectedTrackPublisherId = undefined;
      this.subscriberTrackCatalogReady = new Promise((resolve) => {
        this.resolveSubscriberTrackCatalog = resolve;
      });
    }
    setClientState(state, "signaling");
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
          ? targetPublisherId ?? selectedTrack?.namespace.publisher_id ?? config.targetPublisherId
          : undefined,
      capabilities: {
        transports: ["webtransport"],
        moq_draft: MOQ_DRAFT_VERSION,
        object_formats: [ENCODED_FRAME_OBJECT_FORMAT],
        media_protocols: ["moqt"],
        video_codecs: advertisedVideoProfiles(config, state.adaptation.profile.current).map((profile) => ({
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
    this.browserSession = browserSession;
    state.session.response = browserSession.session;
    const negotiatedMediaProtocol = state.session.response.selected.media_protocol;
    if (negotiatedMediaProtocol !== "moqt") {
      throw new Error(
        `服务端协商了 ${negotiatedMediaProtocol}，但当前 Web 播放器只实现 MOQT。`,
      );
    }
    state.session.role = role;
    if (role === "publisher") {
      this.options.applyServerVideoProfilePolicy();
    }
    this.options.log(
      `信令 session 创建成功：${state.session.response.session_id}，媒体端点 ${state.session.response.endpoint}`,
    );

    this.connectSignalingSocket();
    return state.session.response;
  }

  async bindSubscriberSessionToDiscoveredTrack() {
    const state = this.options.state();
    if (state.session.role !== "subscriber" || !state.session.response) {
      return;
    }
    const sessionId = state.session.response.session_id;
    const catalogReady = await this.waitForSubscriberTrackCatalog();
    if (!this.isActiveSubscriberSession(sessionId)) {
      return;
    }
    if (!catalogReady) {
      this.closeSignalingSocket();
      await this.closeSignalingSession();
      throw new Error(`等待房间 track catalog 超时（${TRACK_CATALOG_WAIT_TIMEOUT_MS}ms）`);
    }
    const selectedTrack = this.selectedTrackEntry();
    const targetPublisherId = selectedTrack?.namespace.publisher_id;
    if (!targetPublisherId || state.session.response?.namespace.publisher_id === targetPublisherId) {
      return;
    }

    const staleSession = this.browserSession;
    this.closeSignalingSocket();
    state.session.response = undefined;
    this.browserSession = undefined;
    try {
      await staleSession?.close();
    } catch (error) {
      this.options.log(`发现轨道后关闭临时订阅 session 失败：${String(error)}`);
    }
    this.options.log(`已按房间轨道重新绑定观看发布者：${targetPublisherId}。`);
    await this.createSession("subscriber", targetPublisherId);
  }

  connectSignalingSocket() {
    const state = this.options.state();
    this.signaling?.close();
    if (!state.session.response) {
      return;
    }
    const signaling = new SignalingChannel<CongestionState>();
    this.signaling = signaling;
    signaling.connect(state.session.response, (session) => this.options.browserClient().connectSignalingSocket(session), {
      onOpen: () => {
        if (this.signaling !== signaling) return;
        this.options.log("WebSocket 信令已连接。");
        if (state.session.role === "publisher") {
          this.announcePublishedTracks();
        } else if (state.session.role === "subscriber") {
          this.requestKeyframe("subscriber_join");
        }
      },
      onEvent: (event, raw) => {
        if (this.signaling !== signaling) return;
        this.options.log(`信令事件：${raw}`);
        this.handleSignalingEvent(event);
      },
      onClose: () => {
        if (this.signaling === signaling) this.options.log("WebSocket 信令已关闭。");
      },
      onError: () => {
        if (this.signaling === signaling) this.options.log("WebSocket 信令出错。");
      },
    });
  }

  async closeSignalingSession() {
    const state = this.options.state();
    const session = state.session.response;
    if (!session) {
      return;
    }
    try {
      const response = this.browserSession
        ? await this.browserSession.close()
        : await this.options.browserClient().closeSession(session);
      if (response && !response.ok && response.status !== 404) {
        this.options.log(`信令 session 关闭失败：${response.status}`);
      }
    } catch (error) {
      this.options.log(`信令 session 关闭请求失败：${String(error)}`);
    } finally {
      state.session.response = undefined;
      this.browserSession = undefined;
      state.session.role = undefined;
    }
  }

  sendSignalingEvent(event: unknown) {
    return this.signaling?.send(event) ?? false;
  }

  closeSignalingSocket() {
    const state = this.options.state();
    const signaling = this.signaling;
    if (!signaling) {
      return;
    }
    if (state.session.role === "publisher" && signaling.isOpen) {
      this.announceUnpublishedTracks();
    }
    signaling.close();
    this.signaling = undefined;
  }

  requestKeyframe(reason: string) {
    const state = this.options.state();
    if (state.session.role !== "subscriber" || !this.signaling?.isOpen) {
      return;
    }
    const now = performance.now();
    if (state.telemetry.keyframe.lastRequestAt && now - state.telemetry.keyframe.lastRequestAt < this.options.keyframeRequestMinIntervalMs) {
      return;
    }
    state.telemetry.keyframe.lastRequestAt = now;
    state.telemetry.keyframe.sent += 1;
    const track = this.selectedTrackEntry();
    if (!this.sendSignalingEvent({
      type: "video.keyframe.request",
      track: state.catalog.selectedTrack,
      publisher_id: track?.namespace.publisher_id,
      reason,
      requested_by: state.session.response?.session_id,
    })) {
      return;
    }
    this.options.log(`已请求发布端发送关键帧：${state.catalog.selectedTrack} (${reason})`);
    this.options.scheduleMetricsRender();
  }

  markPublisherTracksReady() {
    this.publisherTracksReady = true;
    this.announcePublishedTracks();
  }

  markAudioTrackReady() {
    this.audioTrackReady = true;
    this.announcePublishedTracks();
  }

  private announcePublishedTracks() {
    if (
      !this.publisherTracksReady ||
      !this.signaling?.isOpen
    ) {
      return;
    }
    const state = this.options.state();
    const config = this.options.config();
    const videoProfile = this.options.currentVideoProfile();
    const namespace = state.session.response?.namespace ?? {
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
      if (track.kind === "audio" ? !this.audioTrackReady || this.audioTrackAnnounced : this.publishedTracksAnnounced) continue;
      if (!this.sendSignalingEvent({ type: "track.published", track })) {
        return;
      }
      if (track.kind === "audio") this.audioTrackAnnounced = true;
      else this.publishedTracksAnnounced = true;
    }
    this.options.log("已广播发布 track catalog。");
  }

  private announceUnpublishedTracks() {
    const state = this.options.state();
    if (state.session.role !== "publisher" || !state.session.response) {
      return;
    }
    const tracks: TrackCatalogEntry[] = [
      { namespace: state.session.response.namespace, track: "camera/main/video", kind: "video", codec: VIDEO_CODEC },
      { namespace: state.session.response.namespace, track: "microphone/main/audio", kind: "audio", codec: AUDIO_CODEC },
    ];
    for (const track of tracks) {
      this.sendSignalingEvent({ type: "track.unpublished", track });
    }
    this.options.log("已广播取消发布 track catalog。");
  }

  private handleSignalingEvent(event: SignalingEvent<CongestionState>) {
    const state = this.options.state();
    if (event.type === "room.snapshot") {
      if (state.catalog.revision !== undefined && event.revision < state.catalog.revision) return;
      state.catalog.revision = event.revision;
      state.catalog.audioTracks = event.tracks.filter((track) => track.kind === "audio");
      this.options.onAudioTracksChanged();
      state.catalog.videoTracks = this.sortTracks(event.tracks.filter((track) => track.kind === "video"));
      this.selectPreferredSubscriberTrack();
      this.resolveSubscriberTrackCatalog?.();
      this.resolveSubscriberTrackCatalog = undefined;
      this.options.render();
      return;
    }
    if (
      (event.type === "track.published" || event.type === "track.unpublished") &&
      state.catalog.revision !== undefined &&
      event.revision <= state.catalog.revision
    ) {
      return;
    }
    if (event.type === "track.published" || event.type === "track.unpublished") {
      state.catalog.revision = event.revision;
    }
    if ((event.type === "track.published" || event.type === "track.unpublished") && event.track.kind === "audio") {
      state.catalog.audioTracks = state.catalog.audioTracks.filter((track) => !this.sameTrack(track, event.track));
      if (event.type === "track.published") state.catalog.audioTracks.push(event.track);
      this.options.onAudioTracksChanged();
      return;
    }
    if (event.type === "track.published" && event.track.kind === "video") {
      const exists = state.catalog.videoTracks.some((track) => this.sameTrack(track, event.track));
      if (!exists) {
        state.catalog.videoTracks = this.sortTracks([...state.catalog.videoTracks, event.track]);
      }
      if (!this.selectedTrackEntry()) {
        this.selectPreferredSubscriberTrack();
      }
      this.options.render();
      return;
    }
    if (event.type === "track.unpublished" && event.track.kind === "video") {
      state.catalog.videoTracks = state.catalog.videoTracks.filter((track) => !this.sameTrack(track, event.track));
      if (
        state.catalog.selectedTrack === event.track.track &&
        state.catalog.selectedTrackPublisherId === event.track.namespace.publisher_id
      ) {
        this.selectPreferredSubscriberTrack();
      }
      this.options.render();
      return;
    }
    if (event.type === "session.closed") {
      this.options.log(`信令 session 已关闭：${event.session_id} (${event.role})`);
      return;
    }
    if (event.type === "video.keyframe.request") {
      if (state.session.clientState === "publishing") {
        const now = performance.now();
        if (state.telemetry.keyframe.lastRequestAt === undefined || now - state.telemetry.keyframe.lastRequestAt >= this.options.keyframeRequestHoldMs) {
          state.adaptation.video.forceNextKeyframe = true;
          state.telemetry.keyframe.lastRequestAt = now;
        }
        state.telemetry.keyframe.received += 1;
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
    return state.catalog.videoTracks.find(
      (track) =>
        track.track === state.catalog.selectedTrack &&
        (state.catalog.selectedTrackPublisherId === undefined || track.namespace.publisher_id === state.catalog.selectedTrackPublisherId),
    );
  }

  private async waitForSubscriberTrackCatalog() {
    const catalogReady = this.subscriberTrackCatalogReady;
    if (!catalogReady) return false;
    let timeoutId: number | undefined;
    try {
      return await Promise.race([
        catalogReady.then(() => true),
        new Promise<boolean>((resolve) => {
          timeoutId = window.setTimeout(() => resolve(false), TRACK_CATALOG_WAIT_TIMEOUT_MS);
        }),
      ]);
    } finally {
      if (timeoutId !== undefined) window.clearTimeout(timeoutId);
    }
  }

  private isActiveSubscriberSession(sessionId: string) {
    const state = this.options.state();
    return state.session.role === "subscriber" && state.session.response?.session_id === sessionId;
  }

  private selectPreferredSubscriberTrack() {
    const state = this.options.state();
    const targetPublisherId = this.options.config().targetPublisherId;
    const track = state.catalog.videoTracks.find(
      (entry) => entry.namespace.publisher_id === targetPublisherId && entry.track === state.catalog.selectedTrack,
    ) ?? state.catalog.videoTracks.find(
      (entry) => entry.namespace.publisher_id === targetPublisherId,
    ) ?? state.catalog.videoTracks[0];
    this.setSelectedTrack(track);
  }

  private setSelectedTrack(track?: TrackCatalogEntry) {
    const state = this.options.state();
    state.catalog.selectedTrack = track?.track ?? "camera/main/video";
    state.catalog.selectedTrackPublisherId = track?.namespace.publisher_id;
  }

  selectTrack(track: string, publisherId?: string) {
    const state = this.options.state();
    state.catalog.selectedTrack = track;
    state.catalog.selectedTrackPublisherId = publisherId;
    this.options.log(`已选择观看 Track：${track} (${publisherId ?? "未知发布者"})`);
  }

  private sortTracks(tracks: TrackCatalogEntry[]) {
    return tracks.sort(
      (left, right) =>
        left.namespace.publisher_id.localeCompare(right.namespace.publisher_id) ||
        left.track.localeCompare(right.track),
    );
  }

  private sameTrack(left: TrackCatalogEntry, right: TrackCatalogEntry) {
    return left.namespace.publisher_id === right.namespace.publisher_id && left.track === right.track;
  }
}
