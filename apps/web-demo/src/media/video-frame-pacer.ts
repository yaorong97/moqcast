/** Drop raw capture frames before encoding, without breaking frame dependencies. */
export class VideoFramePacer {
  private nextTimestampUs?: number;
  private lastTimestampUs?: number;
  private fps?: number;

  shouldEncode(timestampUs: number, fps: number, force = false) {
    const intervalUs = 1_000_000 / Math.max(1, fps);
    if (
      this.fps !== fps ||
      (this.lastTimestampUs !== undefined && timestampUs < this.lastTimestampUs)
    ) {
      this.nextTimestampUs = undefined;
    }
    this.fps = fps;
    this.lastTimestampUs = timestampUs;
    // Half a millisecond absorbs timestamp rounding without drifting the schedule.
    if (!force && this.nextTimestampUs !== undefined && timestampUs + 500 < this.nextTimestampUs)
      return false;
    const next =
      this.nextTimestampUs === undefined || force
        ? timestampUs + intervalUs
        : this.nextTimestampUs + intervalUs;
    this.nextTimestampUs = next <= timestampUs ? timestampUs + intervalUs : next;
    return true;
  }
}
