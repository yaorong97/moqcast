/** Each outage first requests recovery, then escalates to replacing the track. */
export class MediaWatchdog {
  private progressAt = 0;
  private requested = false;
  constructor(
    private readonly requestAfterMs = 1500,
    private readonly reconnectAfterMs = 4000,
  ) {}
  progress(now: number) {
    this.progressAt = now;
    this.requested = false;
  }
  check(now: number): "request_keyframe" | "reconnect" | undefined {
    const age = now - this.progressAt;
    if (age >= this.reconnectAfterMs) {
      this.progress(now);
      return "reconnect";
    }
    if (!this.requested && age >= this.requestAfterMs) {
      this.requested = true;
      return "request_keyframe";
    }
    return undefined;
  }
}
