/** Map codec output PTS to the source clock, regardless of input/output chunking. */
export class AudioTimestampClock {
  private offsetUs?: number;
  observeInput(sourceTimestampUs: number, captureEpochUs: number) {
    this.offsetUs ??= captureEpochUs - sourceTimestampUs;
  }
  captureTimestamp(sourceTimestampUs: number) {
    if (this.offsetUs === undefined) throw new Error("audio source clock is not initialized");
    return Math.round(this.offsetUs + sourceTimestampUs);
  }
}
