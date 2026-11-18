import { compareObjectLocation, type DecodedMoqtObject } from "@moqcast/web-sdk";

type PendingVideo = { object: DecodedMoqtObject; receivedAtMs: number; queuedAt: number };
type Location = Pick<DecodedMoqtObject, "groupId" | "objectId">;

const locationKey = (location: Location) => `${location.groupId}:${location.objectId}`;
// Keep only the Location so delivered payloads are not retained.
const locationOf = ({ groupId, objectId }: Location): Location => ({ groupId, objectId });

/**
 * Reorder across reliable streams/datagrams without decoding a broken GOP.
 * Objects are ordered by MOQT Location; Object IDs restart in every Group.
 */
export class VideoReceiveBuffer {
  private readonly pending = new Map<string, PendingVideo>();
  private last?: Location;
  private groupId?: bigint;
  private timer?: ReturnType<typeof setTimeout>;

  constructor(
    private readonly deliver: (object: DecodedMoqtObject, receivedAtMs: number) => void,
    private readonly onGap: () => void,
    private readonly maxWaitMs: number | (() => number) = 40,
    private readonly maxObjects = 8,
    private readonly maxBytes = 2 * 1024 * 1024,
  ) {}

  push(object: DecodedMoqtObject, receivedAtMs: number) {
    const key = locationKey(object);
    if ((this.last && compareObjectLocation(object, this.last) <= 0) || this.pending.has(key))
      return;
    if (object.priority === "video_keyframe") {
      // A newer independent frame supersedes missing data from older GOPs.
      for (const [pendingKey, entry] of this.pending) {
        if (
          compareObjectLocation(entry.object, object) <= 0 ||
          entry.object.groupId !== object.groupId
        ) {
          this.pending.delete(pendingKey);
        }
      }
      this.groupId = object.groupId;
      this.last = locationOf(object);
      this.deliver(object, receivedAtMs);
    } else {
      this.pending.set(key, { object, receivedAtMs, queuedAt: performance.now() });
    }
    this.drain();
  }

  reset() {
    this.clearTimer();
    this.pending.clear();
    this.last = undefined;
    this.groupId = undefined;
  }

  private drain() {
    this.clearTimer();
    while (this.groupId !== undefined && this.last) {
      const key = locationKey({ groupId: this.groupId, objectId: this.last.objectId + 1n });
      const entry = this.pending.get(key);
      if (!entry) break;
      this.pending.delete(key);
      this.last = locationOf(entry.object);
      this.deliver(entry.object, entry.receivedAtMs);
    }
    if (!this.pending.size) return;
    const entries = [...this.pending.values()];
    const bytes = entries.reduce((sum, entry) => sum + entry.object.payload.byteLength, 0);
    const maxWaitMs = typeof this.maxWaitMs === "function" ? this.maxWaitMs() : this.maxWaitMs;
    const remainingMs =
      maxWaitMs - (performance.now() - Math.min(...entries.map((entry) => entry.queuedAt)));
    if (this.pending.size >= this.maxObjects || bytes >= this.maxBytes || remainingMs <= 0) {
      this.expire();
      return;
    }
    this.timer = setTimeout(() => this.expire(), remainingMs);
  }

  private expire() {
    this.clearTimer();
    // Reject late packets from the abandoned reference chain, even if the
    // transport eventually retransmits them. Only a newer keyframe can resume.
    for (const { object } of this.pending.values()) {
      if (!this.last || compareObjectLocation(object, this.last) > 0)
        this.last = locationOf(object);
    }
    this.pending.clear();
    this.groupId = undefined;
    this.onGap();
  }

  private clearTimer() {
    if (this.timer !== undefined) clearTimeout(this.timer);
    this.timer = undefined;
  }
}
