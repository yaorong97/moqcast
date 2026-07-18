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

declare class WebTransport {
  constructor(url: string, options?: WebTransportOptions);
  readonly ready: Promise<void>;
  readonly closed: Promise<void>;
  readonly incomingUnidirectionalStreams: ReadableStream<ReadableStream<Uint8Array>>;
  createUnidirectionalStream(): Promise<WritableStream<Uint8Array>>;
  close(closeInfo?: WebTransportCloseInfo): void;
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
