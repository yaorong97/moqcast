interface MediaStreamTrackProcessorInit<T extends VideoFrame | AudioData> {
  track: MediaStreamTrack;
}

declare class MediaStreamTrackProcessor<T extends VideoFrame | AudioData> {
  constructor(init: MediaStreamTrackProcessorInit<T>);
  readonly readable: ReadableStream<T>;
}

interface EncodedVideoChunkInit {
  type: EncodedVideoChunkType;
  timestamp: number;
  duration?: number;
  data: BufferSource;
}

type EncodedVideoChunkType = "key" | "delta";

declare class EncodedVideoChunk {
  constructor(init: EncodedVideoChunkInit);
  readonly byteLength: number;
  readonly timestamp: number;
  readonly duration: number | null;
  readonly type: EncodedVideoChunkType;
  copyTo(destination: BufferSource): void;
}

interface VideoEncoderConfig {
  codec: string;
  width: number;
  height: number;
  bitrate?: number;
  framerate?: number;
  latencyMode?: "quality" | "realtime";
}

interface VideoEncoderEncodeOptions {
  keyFrame?: boolean;
}

interface VideoEncoderInit {
  output: (chunk: EncodedVideoChunk) => void;
  error: (error: DOMException) => void;
}

declare class VideoEncoder {
  constructor(init: VideoEncoderInit);
  readonly encodeQueueSize: number;
  configure(config: VideoEncoderConfig): void;
  encode(frame: VideoFrame, options?: VideoEncoderEncodeOptions): void;
  flush(): Promise<void>;
  reset(): void;
  close(): void;
}

interface EncodedAudioChunkInit {
  type: EncodedAudioChunkType;
  timestamp: number;
  duration?: number;
  data: BufferSource;
}

type EncodedAudioChunkType = "key" | "delta";

declare class EncodedAudioChunk {
  constructor(init: EncodedAudioChunkInit);
  readonly byteLength: number;
  readonly timestamp: number;
  readonly duration: number | null;
  readonly type: EncodedAudioChunkType;
  copyTo(destination: BufferSource): void;
}

interface AudioEncoderConfig {
  codec: string;
  sampleRate: number;
  numberOfChannels: number;
  bitrate?: number;
}

interface AudioEncoderInit {
  output: (chunk: EncodedAudioChunk) => void;
  error: (error: DOMException) => void;
}

declare class AudioEncoder {
  readonly encodeQueueSize: number;
  constructor(init: AudioEncoderInit);
  configure(config: AudioEncoderConfig): void;
  encode(data: AudioData): void;
  flush(): Promise<void>;
  close(): void;
}

interface AudioDecoderConfig {
  codec: string;
  sampleRate: number;
  numberOfChannels: number;
}

interface AudioDecoderInit {
  output: (data: AudioData) => void;
  error: (error: DOMException) => void;
}

declare class AudioDecoder {
  readonly decodeQueueSize: number;
  constructor(init: AudioDecoderInit);
  configure(config: AudioDecoderConfig): void;
  decode(chunk: EncodedAudioChunk): void;
  flush(): Promise<void>;
  close(): void;
}

declare class WebTransport {
  constructor(url: string, options?: WebTransportOptions);
  readonly ready: Promise<void>;
  readonly closed: Promise<void>;
  readonly incomingUnidirectionalStreams: ReadableStream<ReadableStream<Uint8Array>>;
  readonly datagrams: WebTransportDatagramDuplexStream;
  createUnidirectionalStream(): Promise<WritableStream<Uint8Array>>;
  close(closeInfo?: WebTransportCloseInfo): void;
}

interface WebTransportDatagramDuplexStream {
  readonly readable: ReadableStream<Uint8Array>;
  readonly writable: WritableStream<Uint8Array>;
  readonly maxDatagramSize: number;
}

interface WebTransportOptions {
  allowPooling?: boolean;
  requireUnreliable?: boolean;
  congestionControl?: "default" | "throughput" | "low-latency";
  serverCertificateHashes?: WebTransportHash[];
}

interface WebTransportHash {
  algorithm: "sha-256";
  value: BufferSource;
}

interface WebTransportCloseInfo {
  closeCode?: number;
  reason?: string;
}
