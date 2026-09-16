export type RuntimeSchedulerOptions = {
  tick: () => void;
  intervalMs?: number;
};

/** Owns the app-level periodic loop and makes it explicitly stoppable. */
export class RuntimeScheduler {
  private timer?: number;

  constructor(private readonly options: RuntimeSchedulerOptions) {}

  start() {
    if (this.timer !== undefined) return;
    this.timer = window.setInterval(this.options.tick, this.options.intervalMs ?? 1_000);
  }

  stop() {
    if (this.timer === undefined) return;
    window.clearInterval(this.timer);
    this.timer = undefined;
  }
}
