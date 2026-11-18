import { compareObjectLocation, type DecodedMoqtObject } from "@moqcast/web-sdk";

type Location = Pick<DecodedMoqtObject, "groupId" | "objectId">;

const locationKey = (location: Location) => `${location.groupId}:${location.objectId}`;

/**
 * Audio can advance past loss; it must still reject duplicates and reorder.
 * Objects are ordered by MOQT Location; a later Group starting at Object 0
 * continues the stream because Group IDs may have gaps.
 */
export class AudioReceiveBuffer {
  private readonly pending = new Map<string, DecodedMoqtObject>();
  private next?: Location;
  private timer?: ReturnType<typeof setTimeout>;
  constructor(
    private readonly deliver: (object: DecodedMoqtObject) => void,
    private readonly waitMs = 30,
  ) {}

  push(object: DecodedMoqtObject) {
    this.next ??= { groupId: object.groupId, objectId: object.objectId };
    const key = locationKey(object);
    if (compareObjectLocation(object, this.next) < 0 || this.pending.has(key)) return;
    this.pending.set(key, object);
    this.drain();
    if (this.pending.size >= 8) this.skipGap();
    if (this.pending.size && this.timer === undefined)
      this.timer = setTimeout(() => this.skipGap(), this.waitMs);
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
    const earliest = this.earliest();
    if (!earliest) return;
    this.next = { groupId: earliest.groupId, objectId: earliest.objectId };
    this.drain();
    if (this.pending.size) this.timer = setTimeout(() => this.skipGap(), this.waitMs);
  }

  private earliest() {
    let earliest: DecodedMoqtObject | undefined;
    for (const object of this.pending.values()) {
      if (!earliest || compareObjectLocation(object, earliest) < 0) earliest = object;
    }
    return earliest;
  }

  private drain() {
    while (this.next !== undefined) {
      let object = this.pending.get(locationKey(this.next));
      if (!object) {
        const earliest = this.earliest();
        if (!earliest || earliest.groupId <= this.next.groupId || earliest.objectId !== 0n) break;
        object = earliest;
      }
      this.pending.delete(locationKey(object));
      this.next = { groupId: object.groupId, objectId: object.objectId + 1n };
      this.deliver(object);
    }
    if (!this.pending.size && this.timer !== undefined) {
      clearTimeout(this.timer);
      this.timer = undefined;
    }
  }
}
