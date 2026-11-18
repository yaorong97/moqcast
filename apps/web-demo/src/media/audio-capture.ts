/** PCM packet sent by public/audio-capture-worklet.js. */
type CapturePacket = {
  channels: ArrayBuffer[];
  frames: number;
  sampleRate: number;
  timestampUs: number;
};

/** Probe actual audio-track support; class presence alone is insufficient. */
export async function openAudioCapture(track: MediaStreamTrack) {
  if (typeof MediaStreamTrackProcessor !== "undefined") {
    let reader: ReadableStreamDefaultReader<AudioData> | undefined;
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      const processor = new MediaStreamTrackProcessor<AudioData>({ track });
      reader = processor.readable.getReader();
      const first = await Promise.race([
        reader.read(),
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => reject(new Error("audio processor did not produce data")), 1500);
        }),
      ]);
      if (first.done) throw new Error("audio capture ended");
      return { reader, first: first.value, processor, fallback: false, close: () => {} };
    } catch {
      const stale = reader;
      if (stale)
        void stale
          .cancel()
          .catch(() => undefined)
          .finally(() => stale.releaseLock());
    } finally {
      if (timer !== undefined) clearTimeout(timer);
    }
  }
  const context = new AudioContext({ latencyHint: "interactive" });
  let node: AudioWorkletNode | undefined;
  let source: MediaStreamAudioSourceNode | undefined;
  let controller: ReadableStreamDefaultController<AudioData> | undefined;
  let closed = false;
  const close = () => {
    if (closed) return;
    closed = true;
    track.removeEventListener("ended", close);
    node?.disconnect();
    source?.disconnect();
    try {
      controller?.close();
    } catch {
      /* The reader may already be cancelled. */
    }
    void context.close().catch(() => undefined);
  };
  try {
    await context.audioWorklet.addModule("/audio-capture-worklet.js");
    await context.resume();
    node = new AudioWorkletNode(context, "moqcast-audio-capture");
    source = context.createMediaStreamSource(new MediaStream([track]));
    const stream = new ReadableStream<AudioData>(
      {
        start(value) {
          controller = value;
        },
        cancel: close,
      },
      { highWaterMark: 2 },
    );
    node.port.onmessage = ({ data }: MessageEvent<CapturePacket>) => {
      if (closed || !controller || (controller.desiredSize ?? 0) <= 0) return;
      const channels = data.channels.map((buffer) => new Float32Array(buffer));
      const samples = new Float32Array(data.frames * channels.length);
      channels.forEach((channel, index) => samples.set(channel, index * data.frames));
      controller.enqueue(
        new AudioData({
          format: "f32-planar",
          sampleRate: data.sampleRate,
          numberOfFrames: data.frames,
          numberOfChannels: channels.length,
          timestamp: data.timestampUs,
          data: samples,
        }),
      );
    };
    source.connect(node);
    node.connect(context.destination); // Worklet output is silent; input is transferred as PCM.
    track.addEventListener("ended", close);
    const reader = stream.getReader();
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      const first = await Promise.race([
        reader.read(),
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => reject(new Error("audio worklet did not produce data")), 2000);
        }),
      ]);
      if (first.done) throw new Error("audio capture ended");
      return { reader, first: first.value, processor: undefined, fallback: true, close };
    } finally {
      if (timer !== undefined) clearTimeout(timer);
    }
  } catch (error) {
    close();
    throw error;
  }
}
