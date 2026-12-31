import {
  OPAQUE_OBJECT_FORMAT,
  MOQ_DRAFT_VERSION,
  type MoqCastBrowserClient,
  type MoqCastBrowserSession,
  type SignalingEvent,
} from "@moqcast/web-sdk";
import { connectionNamespace, type ConnectionConfig } from "../app/client-config";
import {
  advertisedVideoProfiles,
  AUDIO_CHANNELS,
  AUDIO_CODEC,
  AUDIO_SAMPLE_RATE,
  configuredVideoProfile,
  selectInitialVideoProfile,
  VIDEO_CODEC,
  type VideoProfile,
} from "../media/video-profiles";
import { setClientState } from "../app/client-lifecycle";
import type { CongestionState } from "../media/publisher-congestion-policy";
import type { ClientAdaptationState } from "../media/publisher/state";
import type { ClientTelemetryState } from "../observability/telemetry-state";
import { SignalingChannel } from "./signaling-channel";
import { createSessionState, type ClientSessionState, type SessionRole } from "./state";
import {
  createTrackCatalogState,
  DEFAULT_AUDIO_TRACK,
  DEFAULT_VIDEO_TRACK,
  selectedTrackEntry,
  selectTrack as selectCatalogTrack,
  TrackCatalogController,
  type ClientTrackCatalogState,
} from "./track-catalog";

export { createSessionState, type ClientSessionState, type SessionRole };
export { createTrackCatalogState, type ClientTrackCatalogState };

export type SessionSignalingState = {
  session: ClientSessionState;
  catalog: ClientTrackCatalogState;
  adaptation: ClientAdaptationState;
  telemetry: ClientTelemetryState;
};

type SessionSignalingControllerOptions = {
  state: () => SessionSignalingState;
  browserClient: () => MoqCastBrowserClient;
  config: () => ConnectionConfig;
  currentVideoProfile: () => VideoProfile;
  onKeyframeRequest: (reason?: string) => void;
  onAdaptationRequest: (
    event: Extract<SignalingEvent<CongestionState>, { type: "publisher.adaptation.request" }>,
  ) => void;
  render: () => void;
  scheduleMetricsRender: () => void;
  log: (message: string) => void;
  onAudioTracksChanged: () => void;
  keyframeRequestHoldMs: number;
  keyframeRequestMinIntervalMs: number;
};

export class SessionSignalingController {
  private browserSession?: MoqCastBrowserSession;
  private signaling?: SignalingChannel<CongestionState>;
  private readonly trackCatalog = new TrackCatalogController();

  constructor(private readonly options: SessionSignalingControllerOptions) {}

  get session() {
    return this.browserSession;
  }

  get isSignalingOpen() {
    return this.signaling?.isOpen ?? false;
  }

  async createSession(role: SessionRole, targetPublisherId?: string) {
    const state = this.options.state();
    const config = this.options.config();
    this.trackCatalog.prepareForSession(state.catalog, role, targetPublisherId);
    setClientState(state, "signaling");
    this.options.render();

    let selectedTrack = role === "subscriber" ? selectedTrackEntry(state.catalog) : undefined;
    if (role === "subscriber" && targetPublisherId === undefined && !config.targetPublisherId) {
      const snapshot = await this.options
        .browserClient()
        .fetchRoomCatalog(config.tenantId, config.roomId);
      this.applyRoomSnapshot(snapshot);
      selectedTrack = selectedTrackEntry(state.catalog);
      if (!selectedTrack) {
        throw new Error("No H.264 video tracks are available in this room");
      }
    }

    const browserSession = await this.options.browserClient().openSession({
      role,
      ...connectionNamespace(config),
      user_id: config.userId,
      // Resolve the publisher from the HTTP room catalog before creating the
      // media session. This avoids creating a temporary discovery session.
      target_publisher_id:
        role === "subscriber"
          ? (targetPublisherId ?? selectedTrack?.namespace.publisher_id ?? config.targetPublisherId)
          : undefined,
      capabilities: {
        transports: ["webtransport"],
        moq_draft: MOQ_DRAFT_VERSION,
        object_formats: [OPAQUE_OBJECT_FORMAT],
        media_protocols: ["moqt"],
        video_codecs: advertisedVideoProfiles(config, state.adaptation.profile.current).map(
          (profile) => ({
            codec: VIDEO_CODEC,
            width: profile.width,
            height: profile.height,
            fps: profile.fps,
            bitrate_bps: profile.bitrateBps,
          }),
        ),
        audio_codecs: [
          {
            codec: AUDIO_CODEC,
            sample_rate: AUDIO_SAMPLE_RATE,
            channels: AUDIO_CHANNELS,
          },
        ],
        tracks: role === "publisher" ? [DEFAULT_VIDEO_TRACK, DEFAULT_AUDIO_TRACK] : [],
      },
    });
    const { selected } = browserSession.session;
    try {
      if (selected.media_protocol !== "moqt") {
        throw new Error(
          `The server selected ${selected.media_protocol}. This player supports only MOQT.`,
        );
      }
      if (role === "publisher") {
        const configured = configuredVideoProfile(config);
        const initial = selectInitialVideoProfile(configured, selected.allowed_video_profiles);
        state.adaptation.profile.initial = initial.id;
        state.adaptation.profile.current = initial.id;
        state.adaptation.profile.useConfiguredSettings = initial === configured;
        state.adaptation.profile.negotiatedInitial =
          initial === configured ? configured : undefined;
        if (initial !== configured) {
          this.options.log(`Settings exceed server limits. Switching to ${initial.label}.`);
        }
      }
    } catch (error) {
      await browserSession.close().catch((closeError) => {
        this.options.log(`Could not close the unused signaling session: ${String(closeError)}`);
      });
      throw error;
    }
    this.browserSession = browserSession;
    state.session.response = browserSession.session;
    state.session.role = role;
    this.options.log(
      `Created signaling session ${state.session.response.session_id} with media endpoint ${state.session.response.endpoint}`,
    );

    this.connectSignalingSocket();
    return state.session.response;
  }

  async bindSubscriberSessionToDiscoveredTrack() {
    const state = this.options.state();
    if (state.session.role !== "subscriber" || !state.session.response) {
      return;
    }
    // Kept as a compatibility hook for callers using the old two-step flow.
    // Discovery now happens over GET /v1/catalog before the session exists.
    await this.trackCatalog.waitForSubscriberCatalog();
  }

  connectSignalingSocket() {
    const state = this.options.state();
    this.signaling?.close();
    if (!state.session.response) {
      return;
    }
    const signaling = new SignalingChannel<CongestionState>();
    this.signaling = signaling;
    signaling.connect(
      state.session.response,
      (session) => this.options.browserClient().connectSignalingSocket(session),
      {
        onOpen: () => {
          if (this.signaling !== signaling) return;
          this.options.log("Signaling WebSocket connected.");
          if (state.session.role === "publisher") {
            this.announcePublishedTracks();
          } else if (state.session.role === "subscriber") {
            this.requestKeyframe("subscriber_join");
          }
        },
        onEvent: (event) => {
          if (this.signaling !== signaling) return;
          // Keep diagnostics bounded; telemetry payloads can be large and are
          // already visible through the dedicated metrics panel.
          this.options.log(`Signaling event: ${event.type}`);
          this.handleSignalingEvent(event);
        },
        onClose: () => {
          if (this.signaling === signaling) this.options.log("Signaling WebSocket closed.");
        },
        onError: () => {
          if (this.signaling === signaling) this.options.log("Signaling WebSocket error.");
        },
      },
    );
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
        this.options.log(`Could not close signaling session. HTTP ${response.status}`);
      }
    } catch (error) {
      this.options.log(`Request to close signaling session failed: ${String(error)}`);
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
    if (
      state.telemetry.keyframe.lastRequestAt &&
      now - state.telemetry.keyframe.lastRequestAt < this.options.keyframeRequestMinIntervalMs
    ) {
      return;
    }
    state.telemetry.keyframe.lastRequestAt = now;
    state.telemetry.keyframe.sent += 1;
    const track = selectedTrackEntry(state.catalog);
    if (
      !this.sendSignalingEvent({
        type: "video.keyframe.request",
        track: state.catalog.selectedTrack,
        publisher_id: track?.namespace.publisher_id,
        reason,
        requested_by: state.session.response?.session_id,
      })
    ) {
      return;
    }
    this.options.log(
      `Requested a keyframe from the publisher: ${state.catalog.selectedTrack} (${reason})`,
    );
    this.options.scheduleMetricsRender();
  }

  markPublisherTracksReady() {
    this.trackCatalog.markPublisherTracksReady();
    this.announcePublishedTracks();
  }

  markAudioTrackReady() {
    this.trackCatalog.markAudioTrackReady();
    this.announcePublishedTracks();
  }

  selectTrack(track: string, publisherId?: string) {
    const state = this.options.state();
    selectCatalogTrack(state.catalog, track, publisherId);
    this.options.log(`Selected track: ${track} (${publisherId ?? "unknown publisher"})`);
  }

  private announcePublishedTracks() {
    if (!this.signaling?.isOpen) {
      return;
    }
    const state = this.options.state();
    const config = this.options.config();
    const namespace = state.session.response?.namespace ?? {
      ...connectionNamespace(config),
      publisher_id: config.userId,
    };
    const announce = this.trackCatalog.pendingPublishedTracks(
      namespace,
      this.options.currentVideoProfile(),
    );
    if (announce.length === 0) return;
    if (!this.sendSignalingEvent({ type: "tracks.published", tracks: announce })) return;
    this.trackCatalog.markTracksAnnounced(announce);
    this.options.log("Announced published tracks.");
  }

  private announceUnpublishedTracks() {
    const state = this.options.state();
    if (state.session.role !== "publisher" || !state.session.response) {
      return;
    }
    const tracks = this.trackCatalog.unpublishedTracks(state.session.response.namespace);
    this.sendSignalingEvent({ type: "tracks.unpublished", tracks });
    this.options.log("Announced unpublished tracks.");
  }

  private handleSignalingEvent(event: SignalingEvent<CongestionState>) {
    const state = this.options.state();
    if (event.type === "room.snapshot") {
      this.applyRoomSnapshot(event);
      return;
    }
    if (event.type === "track.published" || event.type === "track.unpublished") {
      const outcome = this.trackCatalog.applyDelta(
        state.catalog,
        event,
        this.options.config().targetPublisherId,
      );
      if (outcome === "audio") {
        this.options.onAudioTracksChanged();
      } else if (outcome === "video") {
        this.options.render();
      }
      return;
    }
    if (event.type === "session.closed") {
      this.options.log(`Signaling session closed: ${event.session_id} (${event.role})`);
      return;
    }
    if (event.type === "video.keyframe.request") {
      if (state.session.clientState === "publishing") {
        const now = performance.now();
        if (
          state.telemetry.keyframe.lastRequestAt === undefined ||
          now - state.telemetry.keyframe.lastRequestAt >= this.options.keyframeRequestHoldMs
        ) {
          state.adaptation.video.forceNextKeyframe = true;
          state.telemetry.keyframe.lastRequestAt = now;
        }
        state.telemetry.keyframe.received += 1;
        if (event.track === "camera/main/video")
          this.options.onKeyframeRequest(event.reason ?? undefined);
        this.options.log(
          `Received keyframe request: ${event.track} (${event.reason}). Forcing a keyframe.`,
        );
        this.options.scheduleMetricsRender();
      }
      return;
    }
    if (event.type === "publisher.adaptation.request") {
      this.options.onAdaptationRequest(event);
    }
  }

  private applyRoomSnapshot(
    event: Extract<SignalingEvent<CongestionState>, { type: "room.snapshot" }>,
  ) {
    const state = this.options.state();
    if (
      !this.trackCatalog.applySnapshot(
        state.catalog,
        event,
        this.options.config().targetPublisherId,
      )
    ) {
      return;
    }
    this.options.onAudioTracksChanged();
    this.options.render();
  }
}
