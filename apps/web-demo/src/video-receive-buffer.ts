import type { DecodedMoqtObject } from "@moqcast/web-sdk";

type PendingVideo = { object: DecodedMoqtObject; receivedAtMs: number; queuedAt: number };

/** Reorder across reliable streams/datagrams without decoding a broken GOP. */
export class VideoReceiveBuffer {
  private readonly pending = new Map<number, PendingVideo>();
  private lastSequence = -1;
  private groupId?: bigint;
  private timer?: ReturnType<typeof setTimeout>;

  constructor(
    private readonly deliver: (object: DecodedMoqtObject, receivedAtMs: number) => void,
    private readonly onGap: () => void,
    private readonly maxWaitMs = 40,
    private readonly maxObjects = 8,
    private readonly maxBytes = 2 * 1024 * 1024,
  ) {}

  push(object: DecodedMoqtObject, receivedAtMs: number) {
    if (object.sequence <= this.lastSequence || this.pending.has(object.sequence)) return;
    if (object.priority === "video_keyframe") {
      // A newer independent frame supersedes missing data from older GOPs.
      for (const [sequence, entry] of this.pending) {
        if (sequence <= object.sequence || entry.object.groupId !== object.groupId) this.pending.delete(sequence);
      }
      this.groupId = object.groupId;
      this.lastSequence = object.sequence;
      this.deliver(object, receivedAtMs);
    } else {
      this.pending.set(object.sequence, { object, receivedAtMs, queuedAt: performance.now() });
    }
    this.drain();
  }

  reset() {
    this.clearTimer();
    this.pending.clear();
    this.lastSequence = -1;
    this.groupId = undefined;
  }

  private drain() {
    this.clearTimer();
    while (this.groupId !== undefined) {
      const entry = this.pending.get(this.lastSequence + 1);
      if (!entry || entry.object.groupId !== this.groupId) break;
      this.pending.delete(entry.object.sequence);
      this.lastSequence = entry.object.sequence;
      this.deliver(entry.object, entry.receivedAtMs);
    }
    if (!this.pending.size) return;
    const entries = [...this.pending.values()];
    const bytes = entries.reduce((sum, entry) => sum + entry.object.payload.byteLength, 0);
    const remainingMs = this.maxWaitMs - (performance.now() - Math.min(...entries.map((entry) => entry.queuedAt)));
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
    for (const sequence of this.pending.keys()) this.lastSequence = Math.max(this.lastSequence, sequence);
    this.pending.clear();
    this.groupId = undefined;
    this.onGap();
  }

  private clearTimer() {
    if (this.timer !== undefined) clearTimeout(this.timer);
    this.timer = undefined;
  }
}
