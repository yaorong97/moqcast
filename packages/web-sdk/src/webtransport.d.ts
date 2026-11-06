declare class WebTransport {
  constructor(url: string, options?: WebTransportOptions);
  readonly ready: Promise<void>;
  readonly protocol: string;
  readonly closed: Promise<void>;
  readonly incomingUnidirectionalStreams: ReadableStream<
    ReadableStream<Uint8Array>
  >;
  readonly datagrams: WebTransportDatagramDuplexStream;
  createUnidirectionalStream(): Promise<WritableStream<Uint8Array>>;
  close(closeInfo?: WebTransportCloseInfo): void;
}

interface WebTransportDatagramDuplexStream {
  outgoingMaxAge?: number | null;
  outgoingMaxBufferedDatagrams?: number;
  outgoingHighWaterMark?: number;
  readonly readable: ReadableStream<Uint8Array>;
  readonly writable: WritableStream<Uint8Array>;
  readonly maxDatagramSize: number;
}

interface WebTransportOptions {
  protocols?: string[];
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
