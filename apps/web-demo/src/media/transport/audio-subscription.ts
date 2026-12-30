import type { BrowserSubscriber } from "@moqcast/web-sdk";
import type { MediaTransportControllerOptions } from "./types";

type AudioSubscriptionOptions = Pick<
  MediaTransportControllerOptions,
  | "state"
  | "browserSession"
  | "resetAudioReception"
  | "log"
  | "decodeMediaObject"
  | "scheduleMetricsRender"
>;

/** Audio retries and generation cancellation are independent of video reconnects. */
export class AudioSubscriptionController {
  private audioSubscriber?: BrowserSubscriber;
  private audioGeneration = 0;
  private audioConnecting = false;
  private audioSubscriptionKey?: string;
  private audioRetryAt = 0;
  private audioReceivedAt = 0;
  constructor(private readonly options: AudioSubscriptionOptions) {}

  stopAudioSubscription() {
    this.audioGeneration += 1;
    this.audioConnecting = false;
    this.audioSubscriber?.close();
    this.audioSubscriber = undefined;
    this.audioSubscriptionKey = undefined;
    this.options.state().catalog.pairedAudio = undefined;
    this.options.resetAudioReception();
  }

  async updateAudioSubscription() {
    const state = this.options.state();
    if (
      state.session.role !== "subscriber" ||
      !["subscribing", "connecting_media"].includes(state.session.clientState)
    )
      return;
    const namespace = state.session.response?.namespace;
    const track = state.catalog.audioTracks.find(
      (entry) =>
        entry.namespace.publisher_id === namespace?.publisher_id &&
        entry.namespace.room_id === namespace?.room_id &&
        entry.namespace.tenant_id === namespace?.tenant_id,
    );
    if (!track) {
      if (this.audioConnecting || state.catalog.pairedAudio) this.stopAudioSubscription();
      return;
    }
    const key = JSON.stringify([
      track.namespace.tenant_id,
      track.namespace.room_id,
      track.namespace.publisher_id,
      track.track,
    ]);
    if ((this.audioConnecting || state.catalog.pairedAudio) && this.audioSubscriptionKey === key)
      return;
    const browserSession = this.options.browserSession();
    if (!browserSession || performance.now() < this.audioRetryAt) return;
    this.stopAudioSubscription();
    const generation = this.audioGeneration;
    this.audioConnecting = true;
    this.audioSubscriptionKey = key;
    const failed = (error: unknown) => {
      if (generation !== this.audioGeneration) return;
      this.options.log(`Audio unavailable. Retrying the audio subscription: ${String(error)}`);
      this.audioRetryAt = performance.now() + 2000;
      this.stopAudioSubscription();
    };
    try {
      // Audio owns its connection and receive callback. Sharing the video
      // subscriber bypassed this heartbeat and cannot cancel only audio, so
      // the watchdog repeatedly re-subscribed an already active track.
      const activeSubscriber = await browserSession.openIndependentSubscriber({
        onObject: (object) => {
          if (generation !== this.audioGeneration) return;
          this.audioReceivedAt = performance.now();
          state.counters.receivedObjects += 1;
          state.counters.receivedBytes += object.payloadLen;
          this.options.decodeMediaObject(object, performance.timeOrigin + performance.now());
          this.options.scheduleMetricsRender();
        },
        onError: failed,
      });
      if (generation !== this.audioGeneration) {
        activeSubscriber.close();
        return;
      }
      this.audioSubscriber = activeSubscriber;
      await activeSubscriber.subscribeTrack(track.track);
      if (generation !== this.audioGeneration) {
        activeSubscriber.close();
        return;
      }
      state.catalog.pairedAudio = track.track;
      this.audioSubscriptionKey = key;
      this.audioReceivedAt = performance.now();
      this.options.log(`Playing paired audio track: ${track.track}`);
    } catch (error) {
      failed(error);
    } finally {
      if (generation === this.audioGeneration) this.audioConnecting = false;
    }
  }

  checkHealth(now: number) {
    if (this.options.state().catalog.pairedAudio && now - this.audioReceivedAt >= 4000) {
      this.options.log("Audio stalled. Restarting the audio subscription.");
      this.stopAudioSubscription();
      this.audioRetryAt = now + 1000;
    }
    void this.updateAudioSubscription();
  }
}
