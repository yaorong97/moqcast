interface BrowserDatagrams extends WebTransportDatagramDuplexStream {
  readonly readable: ReadableStream<Uint8Array>;
  readonly writable: WritableStream<Uint8Array>;
  outgoingMaxBufferedDatagrams?: number;
}

export interface BrowserBidirectionalStream extends WebTransportBidirectionalStream {
  readonly readable: ReadableStream<Uint8Array>;
  readonly writable: WritableStream<Uint8Array>;
}

/** The DOM definitions leave WebTransport stream payloads untyped. */
export interface BrowserWebTransport extends WebTransport {
  readonly protocol?: string;
  readonly incomingUnidirectionalStreams: ReadableStream<ReadableStream<Uint8Array>>;
  readonly datagrams: BrowserDatagrams;
  createBidirectionalStream(
    options?: WebTransportSendStreamOptions,
  ): Promise<BrowserBidirectionalStream>;
  createUnidirectionalStream(
    options?: WebTransportSendStreamOptions,
  ): Promise<WritableStream<Uint8Array>>;
}
