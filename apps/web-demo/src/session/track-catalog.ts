import type { Namespace, SignalingEvent, TrackCatalogEntry } from "@moqcast/web-sdk";
import { AUDIO_CODEC, VIDEO_CODEC, type VideoProfile } from "../media/video-profiles";
import type { SessionRole } from "./state";

export const DEFAULT_VIDEO_TRACK = "camera/main/video";
export const DEFAULT_AUDIO_TRACK = "microphone/main/audio";
const DEFAULT_CATALOG_WAIT_TIMEOUT_MS = 5_000;

export type RoomSnapshotEvent = Extract<SignalingEvent, { type: "room.snapshot" }>;
export type TrackDeltaEvent = Extract<
  SignalingEvent,
  { type: "track.published" | "track.unpublished" }
>;

export type ClientTrackCatalogState = {
  revision?: number;
  lastReceivedVideoTrack?: string;
  videoTracks: TrackCatalogEntry[];
  audioTracks: TrackCatalogEntry[];
  selectedTrack: string;
  pairedAudio?: string;
  selectedTrackPublisherId?: string;
};

export function createTrackCatalogState(): ClientTrackCatalogState {
  return {
    videoTracks: [],
    audioTracks: [],
    selectedTrack: DEFAULT_VIDEO_TRACK,
  };
}

export function isSupportedVideoTrack(track: TrackCatalogEntry): boolean {
  return track.kind === "video" && track.codec.trim().toLowerCase() === VIDEO_CODEC;
}

export function sameTrack(left: TrackCatalogEntry, right: TrackCatalogEntry): boolean {
  return left.namespace.publisher_id === right.namespace.publisher_id && left.track === right.track;
}

export function sortCatalogTracks(tracks: TrackCatalogEntry[]): TrackCatalogEntry[] {
  return tracks.sort(
    (left, right) =>
      left.namespace.publisher_id.localeCompare(right.namespace.publisher_id) ||
      left.track.localeCompare(right.track),
  );
}

export function selectedTrackEntry(
  catalog: ClientTrackCatalogState,
): TrackCatalogEntry | undefined {
  return catalog.videoTracks.find(
    (track) =>
      track.track === catalog.selectedTrack &&
      (catalog.selectedTrackPublisherId === undefined ||
        track.namespace.publisher_id === catalog.selectedTrackPublisherId),
  );
}

export function selectTrack(catalog: ClientTrackCatalogState, track: string, publisherId?: string) {
  catalog.selectedTrack = track;
  catalog.selectedTrackPublisherId = publisherId;
}

export function selectPreferredSubscriberTrack(
  catalog: ClientTrackCatalogState,
  targetPublisherId?: string,
) {
  const track =
    catalog.videoTracks.find(
      (entry) =>
        entry.namespace.publisher_id === targetPublisherId && entry.track === catalog.selectedTrack,
    ) ??
    catalog.videoTracks.find((entry) => entry.namespace.publisher_id === targetPublisherId) ??
    catalog.videoTracks[0];
  catalog.selectedTrack = track?.track ?? DEFAULT_VIDEO_TRACK;
  catalog.selectedTrackPublisherId = track?.namespace.publisher_id;
}

export function applyRoomSnapshot(
  catalog: ClientTrackCatalogState,
  snapshot: Pick<RoomSnapshotEvent, "revision" | "tracks">,
  targetPublisherId?: string,
): boolean {
  if (catalog.revision !== undefined && snapshot.revision < catalog.revision) {
    return false;
  }
  catalog.revision = snapshot.revision;
  catalog.audioTracks = snapshot.tracks.filter((track) => track.kind === "audio");
  catalog.videoTracks = sortCatalogTracks(snapshot.tracks.filter(isSupportedVideoTrack));
  selectPreferredSubscriberTrack(catalog, targetPublisherId);
  return true;
}

export function applyTrackDelta(
  catalog: ClientTrackCatalogState,
  event: TrackDeltaEvent,
  targetPublisherId?: string,
): "ignored" | "audio" | "video" {
  if (catalog.revision !== undefined && event.revision <= catalog.revision) {
    return "ignored";
  }
  catalog.revision = event.revision;
  if (event.track.kind === "audio") {
    catalog.audioTracks = catalog.audioTracks.filter((track) => !sameTrack(track, event.track));
    if (event.type === "track.published") {
      catalog.audioTracks.push(event.track);
    }
    return "audio";
  }
  if (event.type === "track.published") {
    const tracks = catalog.videoTracks.filter((track) => !sameTrack(track, event.track));
    if (isSupportedVideoTrack(event.track)) {
      tracks.push(event.track);
    }
    catalog.videoTracks = sortCatalogTracks(tracks);
    if (!selectedTrackEntry(catalog)) {
      selectPreferredSubscriberTrack(catalog, targetPublisherId);
    }
    return "video";
  }
  catalog.videoTracks = catalog.videoTracks.filter((track) => !sameTrack(track, event.track));
  if (
    catalog.selectedTrack === event.track.track &&
    catalog.selectedTrackPublisherId === event.track.namespace.publisher_id
  ) {
    selectPreferredSubscriberTrack(catalog, targetPublisherId);
  }
  return "video";
}

/** Coordinates per-session catalog discovery and local track publication state. */
export class TrackCatalogController {
  private publisherTracksReady = false;
  private publishedTracksAnnounced = false;
  private audioTrackReady = false;
  private audioTrackAnnounced = false;
  private resolveSubscriberTrackCatalog?: () => void;
  private subscriberTrackCatalogReady?: Promise<void>;

  prepareForSession(
    catalog: ClientTrackCatalogState,
    role: SessionRole,
    targetPublisherId?: string,
  ) {
    this.publisherTracksReady = false;
    this.publishedTracksAnnounced = false;
    this.audioTrackReady = false;
    this.audioTrackAnnounced = false;
    // Revision comparison is scoped to one signaling connection. The first
    // snapshot on a new connection establishes the local baseline.
    catalog.revision = undefined;
    if (role === "subscriber" && targetPublisherId === undefined) {
      // A token binds a subscriber to one publisher. Discard an old room
      // catalog so the first session can discover the current publisher.
      catalog.videoTracks = [];
      catalog.audioTracks = [];
      catalog.selectedTrackPublisherId = undefined;
      this.subscriberTrackCatalogReady = new Promise((resolve) => {
        this.resolveSubscriberTrackCatalog = resolve;
      });
    }
  }

  applySnapshot(
    catalog: ClientTrackCatalogState,
    snapshot: Pick<RoomSnapshotEvent, "revision" | "tracks">,
    targetPublisherId?: string,
  ): boolean {
    if (!applyRoomSnapshot(catalog, snapshot, targetPublisherId)) {
      return false;
    }
    this.resolveSubscriberTrackCatalog?.();
    this.resolveSubscriberTrackCatalog = undefined;
    return true;
  }

  applyDelta(
    catalog: ClientTrackCatalogState,
    event: TrackDeltaEvent,
    targetPublisherId?: string,
  ): "ignored" | "audio" | "video" {
    return applyTrackDelta(catalog, event, targetPublisherId);
  }

  async waitForSubscriberCatalog(timeoutMs = DEFAULT_CATALOG_WAIT_TIMEOUT_MS): Promise<boolean> {
    const catalogReady = this.subscriberTrackCatalogReady;
    if (!catalogReady) return false;
    let timeoutId: ReturnType<typeof globalThis.setTimeout> | undefined;
    try {
      return await Promise.race([
        catalogReady.then(() => true),
        new Promise<boolean>((resolve) => {
          timeoutId = globalThis.setTimeout(() => resolve(false), timeoutMs);
        }),
      ]);
    } finally {
      if (timeoutId !== undefined) globalThis.clearTimeout(timeoutId);
    }
  }

  markPublisherTracksReady() {
    this.publisherTracksReady = true;
  }

  markAudioTrackReady() {
    this.audioTrackReady = true;
  }

  pendingPublishedTracks(namespace: Namespace, videoProfile: VideoProfile): TrackCatalogEntry[] {
    if (!this.publisherTracksReady) {
      return [];
    }
    const candidates: TrackCatalogEntry[] = [
      {
        namespace,
        track: DEFAULT_VIDEO_TRACK,
        kind: "video",
        codec: VIDEO_CODEC,
        width: videoProfile.width,
        height: videoProfile.height,
        fps: videoProfile.fps,
        bitrate_bps: videoProfile.bitrateBps,
      },
      {
        namespace,
        track: DEFAULT_AUDIO_TRACK,
        kind: "audio",
        codec: AUDIO_CODEC,
      },
    ];
    return candidates.filter((track) =>
      track.kind === "audio"
        ? this.audioTrackReady && !this.audioTrackAnnounced
        : !this.publishedTracksAnnounced,
    );
  }

  markTracksAnnounced(tracks: readonly TrackCatalogEntry[]) {
    if (tracks.some((track) => track.kind === "audio")) this.audioTrackAnnounced = true;
    if (tracks.some((track) => track.kind === "video")) this.publishedTracksAnnounced = true;
  }

  unpublishedTracks(namespace: Namespace): TrackCatalogEntry[] {
    return [
      {
        namespace,
        track: DEFAULT_VIDEO_TRACK,
        kind: "video",
        codec: VIDEO_CODEC,
      },
      {
        namespace,
        track: DEFAULT_AUDIO_TRACK,
        kind: "audio",
        codec: AUDIO_CODEC,
      },
    ];
  }
}
