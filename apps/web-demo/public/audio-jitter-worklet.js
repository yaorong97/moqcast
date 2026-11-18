class MoqcastAudioJitterProcessor extends AudioWorkletProcessor {
  constructor() {
    super();
    this.reset();
    this.port.onmessage = ({ data }) => {
      if (data.type === "reset") {
        this.reset();
        return;
      }
      if (data.type === "playback_rate") {
        this.syncRate = Math.max(0.98, Math.min(1.02, data.rate ?? 1));
        return;
      }
      if (data.type !== "audio" || !data.channels?.length) return;
      const sources = data.channels.map((buffer) => new Float32Array(buffer));
      const sourceFrames = sources[0]?.length ?? 0;
      if (!sourceFrames) return;
      const sourceRate = data.sampleRate ?? sampleRate;
      const frames = Math.max(1, Math.round((sourceFrames * sampleRate) / sourceRate));
      const timestampUs = data.timestampUs;
      if (!Number.isFinite(timestampUs)) return;
      // AudioDecode output PTS identifies media position, independent of arrival order.
      if (this.expectedTimestampUs !== undefined && timestampUs < this.expectedTimestampUs - 1000)
        return;
      const gapUs =
        this.expectedTimestampUs === undefined ? 0 : timestampUs - this.expectedTimestampUs;
      if (gapUs > 60000) {
        this.queue = [];
        this.queuedFrames = 0;
        this.started = false;
        this.fadeFrames = Math.round(sampleRate * 0.005);
      } else if (gapUs > 1000) {
        const silenceFrames = Math.round((gapUs * sampleRate) / 1000000);
        this.queue.push({
          channels: sources.map(() => new Float32Array(silenceFrames)),
          frames: silenceFrames,
          offset: 0,
          timestampUs: this.expectedTimestampUs,
        });
        this.queuedFrames += silenceFrames;
      }
      if (this.lastArrival !== undefined && gapUs < 60000) {
        const variation = Math.abs(
          (currentTime - this.lastArrival) * 1000 - (timestampUs - this.lastTimestampUs) / 1000,
        );
        this.jitterMs += (variation - this.jitterMs) / 16;
      }
      this.lastArrival = currentTime;
      this.lastTimestampUs = timestampUs;
      this.expectedTimestampUs = timestampUs + (sourceFrames * 1000000) / sourceRate;
      const channels = sources.map((source) => {
        if (sourceRate === sampleRate) return source;
        const output = new Float32Array(frames);
        for (let index = 0; index < frames; index++) {
          const position = (index * sourceRate) / sampleRate;
          const left = Math.min(Math.floor(position), sourceFrames - 1);
          const right = Math.min(left + 1, sourceFrames - 1);
          output[index] = source[left] + (source[right] - source[left]) * (position - left);
        }
        return output;
      });
      this.targetMs = Math.max(40, Math.min(100, 40 + 3 * this.jitterMs));
      this.queue.push({ channels, frames, offset: 0, timestampUs });
      this.queuedFrames += frames;
      const maxFrames = sampleRate * 0.16;
      while (this.queuedFrames > maxFrames && this.queue.length) {
        const oldest = this.queue[0];
        const drop = Math.min(this.queuedFrames - maxFrames, oldest.frames - oldest.offset);
        oldest.offset += drop;
        this.queuedFrames -= drop;
        this.droppedFrames += drop;
        this.fadeFrames = Math.round(sampleRate * 0.005);
        if (oldest.offset >= oldest.frames) this.queue.shift();
      }
    };
  }

  reset() {
    this.queue = [];
    this.queuedFrames = 0;
    this.started = false;
    this.renderedFrames = 0;
    this.underflows = 0;
    this.droppedFrames = 0;
    this.rebuffers = 0;
    this.targetMs = 40;
    this.jitterMs = 0;
    this.syncRate = 1;
    this.lastArrival = undefined;
    this.lastTimestampUs = undefined;
    this.expectedTimestampUs = undefined;
    this.playoutTimestampUs = undefined;
    this.fadeFrames = Math.round(sampleRate * 0.005);
    this.lastSamples = [];
  }

  process(_, outputs) {
    const output = outputs[0];
    const outputFrames = output[0]?.length ?? 0;
    output.forEach((channel) => channel.fill(0));
    if (!this.started && this.queuedFrames >= (sampleRate * this.targetMs) / 1000)
      this.started = true;
    let written = 0;
    if (this.started) {
      const rate = Math.max(
        this.syncRate,
        this.queuedFrames > (sampleRate * (this.targetMs + 20)) / 1000 ? 1.01 : 0.98,
      );
      while (written < outputFrames && this.queue.length) {
        const chunk = this.queue[0];
        const left = Math.floor(chunk.offset);
        const right = Math.min(left + 1, chunk.frames - 1);
        const mix = chunk.offset - left;
        const fade = this.fadeFrames > 0 ? 1 / this.fadeFrames : 1;
        for (let channel = 0; channel < output.length; channel++) {
          const source = chunk.channels[Math.min(channel, chunk.channels.length - 1)];
          const sample = source[left] + (source[right] - source[left]) * mix;
          const value = (this.lastSamples[channel] ?? 0) * (1 - fade) + sample * fade;
          output[channel][written] = value;
          this.lastSamples[channel] = value;
        }
        if (this.fadeFrames > 0) this.fadeFrames--;
        const consumed = Math.min(rate, chunk.frames - chunk.offset);
        chunk.offset += consumed;
        this.queuedFrames = Math.max(0, this.queuedFrames - consumed);
        this.playoutTimestampUs = chunk.timestampUs + (chunk.offset * 1000000) / sampleRate;
        written++;
        if (chunk.offset >= chunk.frames) this.queue.shift();
      }
      if (written < outputFrames) {
        this.underflows += outputFrames - written;
        this.rebuffers++;
        this.started = false;
        this.fadeFrames = Math.round(sampleRate * 0.005);
        for (let channel = 0; channel < output.length; channel++) {
          for (let index = written; index < outputFrames; index++) {
            output[channel][index] =
              (this.lastSamples[channel] ?? 0) * Math.max(0, 1 - (index - written + 1) / 32);
          }
          this.lastSamples[channel] = 0;
        }
        this.playoutTimestampUs = undefined;
      }
      this.renderedFrames += written;
    }
    if (currentFrame % 2048 === 0) {
      this.port.postMessage({
        type: "stats",
        queued_frames: Math.round(this.queuedFrames),
        rendered_frames: this.renderedFrames,
        underflow_frames: this.underflows,
        dropped_frames: Math.round(this.droppedFrames),
        rebuffer_count: this.rebuffers,
        target_ms: this.targetMs,
        playout_timestamp_us: this.started ? this.playoutTimestampUs : undefined,
        context_time: currentTime + outputFrames / sampleRate,
      });
    }
    return true;
  }
}
registerProcessor("moqcast-audio-jitter", MoqcastAudioJitterProcessor);
