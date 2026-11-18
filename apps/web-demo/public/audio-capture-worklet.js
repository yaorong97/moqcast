class MoqcastAudioCaptureProcessor extends AudioWorkletProcessor {
  constructor() {
    super();
    this.channels = [];
    this.offset = 0;
  }
  process(inputs) {
    const input = inputs[0];
    if (!input?.length || !input[0]?.length) return true;
    const size = Math.round(sampleRate / 100);
    const channelCount = Math.min(2, input.length);
    if (this.channels.length !== channelCount) {
      this.channels = Array.from({ length: channelCount }, () => new Float32Array(size));
      this.offset = 0;
    }
    let read = 0;
    while (read < input[0].length) {
      if (this.offset === 0)
        this.timestampUs = Math.round(((currentFrame + read) * 1000000) / sampleRate);
      const count = Math.min(size - this.offset, input[0].length - read);
      this.channels.forEach((channel, index) =>
        channel.set(input[index].subarray(read, read + count), this.offset),
      );
      read += count;
      this.offset += count;
      if (this.offset === size) {
        const channels = this.channels.map((channel) => channel.buffer);
        this.port.postMessage(
          { channels, sampleRate, frames: size, timestampUs: this.timestampUs },
          channels,
        );
        this.channels = Array.from({ length: channelCount }, () => new Float32Array(size));
        this.offset = 0;
      }
    }
    return true;
  }
}
registerProcessor("moqcast-audio-capture", MoqcastAudioCaptureProcessor);
