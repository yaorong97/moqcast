class MoqcastAudioJitterProcessor extends AudioWorkletProcessor {
  constructor() {
    super();
    this.queue = [];
    this.queuedFrames = 0;
    this.started = false;
    this.renderedFrames = 0;
    this.underflows = 0;
    this.droppedFrames = 0;
    this.port.onmessage = ({ data }) => {
      if (data.type === "reset") {
        this.queue = [];
        this.queuedFrames = 0;
        this.started = false;
        this.renderedFrames = 0;
        this.underflows = 0;
        this.droppedFrames = 0;
        return;
      }
      if (data.type === "trim_oldest") {
        let remaining = Math.max(0, data.frames ?? 0);
        while (remaining > 0 && this.queue.length) {
          const oldest = this.queue[0];
          const drop = Math.min(remaining, oldest.frames - oldest.offset);
          oldest.offset += drop;
          this.queuedFrames -= drop;
          this.droppedFrames += drop;
          remaining -= drop;
          if (oldest.offset >= oldest.frames) this.queue.shift();
        }
        return;
      }
      if (data.type !== "audio" || !data.channels?.length) return;
      const sourceChannels = data.channels.map((buffer) => new Float32Array(buffer));
      const sourceFrames = sourceChannels[0]?.length ?? 0;
      if (!sourceFrames) return;
      const sourceRate = data.sampleRate ?? sampleRate;
      const frames = Math.max(1, Math.round((sourceFrames * sampleRate) / sourceRate));
      const channels = sourceChannels.map((source) => {
        if (sourceRate === sampleRate) return source;
        const output = new Float32Array(frames);
        for (let index = 0; index < frames; index += 1) {
          const position = (index * sourceRate) / sampleRate;
          const left = Math.min(Math.floor(position), sourceFrames - 1);
          const right = Math.min(left + 1, sourceFrames - 1);
          const mix = position - left;
          output[index] = source[left] + (source[right] - source[left]) * mix;
        }
        return output;
      });
      if (!frames) return;
      this.queue.push({ channels, offset: 0, frames });
      this.queuedFrames += frames;

      const maxFrames = Math.round(sampleRate * 0.16);
      while (this.queuedFrames > maxFrames && this.queue.length) {
        const oldest = this.queue[0];
        const drop = Math.min(this.queuedFrames - maxFrames, oldest.frames - oldest.offset);
        oldest.offset += drop;
        this.queuedFrames -= drop;
        this.droppedFrames += drop;
        if (oldest.offset >= oldest.frames) this.queue.shift();
      }
    };
  }

  process(_, outputs) {
    const output = outputs[0];
    const outputFrames = output[0]?.length ?? 0;
    if (!this.started && this.queuedFrames >= Math.round(sampleRate * 0.04)) this.started = true;

    if (this.started) {
      let written = 0;
      while (written < outputFrames && this.queue.length) {
        const chunk = this.queue[0];
        const count = Math.min(outputFrames - written, chunk.frames - chunk.offset);
        for (let channel = 0; channel < output.length; channel += 1) {
          const source = chunk.channels[Math.min(channel, chunk.channels.length - 1)];
          output[channel].set(source.subarray(chunk.offset, chunk.offset + count), written);
        }
        chunk.offset += count;
        this.queuedFrames -= count;
        written += count;
        if (chunk.offset >= chunk.frames) this.queue.shift();
      }
      if (written < outputFrames) this.underflows += outputFrames - written;
      this.renderedFrames += written;
    }

    if (currentFrame % 2048 === 0) {
      this.port.postMessage({ type: "stats", queued_frames: this.queuedFrames, rendered_frames: this.renderedFrames, underflow_frames: this.underflows, dropped_frames: this.droppedFrames });
    }
    return true;
  }
}

registerProcessor("moqcast-audio-jitter", MoqcastAudioJitterProcessor);
