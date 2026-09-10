import type { DecodedMoqtObject } from "@moqcast/web-sdk";

/** Audio can advance past loss; it must still reject duplicates and reorder. */
export class AudioReceiveBuffer {
  private readonly pending = new Map<number, DecodedMoqtObject>();
  private next?: number;
  private timer?: ReturnType<typeof setTimeout>;
  constructor(private readonly deliver: (object: DecodedMoqtObject) => void, private readonly waitMs = 30) {}

  push(object: DecodedMoqtObject) {
    this.next ??= object.sequence;
    if (object.sequence < this.next || this.pending.has(object.sequence)) return;
    this.pending.set(object.sequence, object);
    this.drain();
    if (this.pending.size >= 8) this.skipGap();
    if (this.pending.size && this.timer === undefined) this.timer = setTimeout(() => this.skipGap(), this.waitMs);
  }

  reset() {
    if (this.timer !== undefined) clearTimeout(this.timer);
    this.timer = undefined;
    this.pending.clear();
    this.next = undefined;
  }

  private skipGap() {
    if (this.timer !== undefined) clearTimeout(this.timer);
    this.timer = undefined;
    if (!this.pending.size) return;
    this.next = Math.min(...this.pending.keys());
    this.drain();
    if (this.pending.size) this.timer = setTimeout(() => this.skipGap(), this.waitMs);
  }

  private drain() {
    while (this.next !== undefined) {
      const object = this.pending.get(this.next);
      if (!object) break;
      this.pending.delete(this.next++);
      this.deliver(object);
    }
    if (!this.pending.size && this.timer !== undefined) {
      clearTimeout(this.timer);
      this.timer = undefined;
    }
  }
}
