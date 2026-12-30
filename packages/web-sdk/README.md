# MoqCast Web SDK

**English** · [Simplified Chinese](README.zh-CN.md) · [Documentation](../../docs/README.md)

Use [`@moqcast/web-sdk`](src/index.ts) to create browser sessions, announce tracks and exchange MOQT draft-23 objects over WebTransport. Your application supplies encoded media, playback, queue management and reconnect logic. See the [Web Demo](../../apps/web-demo/src) for a complete implementation.

## Set up the workspace

This private npm workspace exports TypeScript source. Use a TypeScript-aware bundler and a [supported Node.js version](../../package.json) such as 20.19.x. From the repository root, install dependencies and generate types and validators from the checked-in schemas.

```sh
npm ci
npm run generate:protocol --workspace @moqcast/web-sdk
```

Run the [local services](../../docs/deployment/server.md#local-demo). Serve your page in a secure context with WebTransport, Web Streams and BigInt. Proxy `/v1/` and WebSocket upgrades at `/v1/ws` to Signaling on the page's origin, as in the [Web Demo](../../apps/web-demo/vite.config.ts). The media endpoint comes from Signaling. Camera access and WebCodecs are needed only if your application uses them.

## Create a client

Put the following three TypeScript blocks in one browser module. The publisher and viewer use separate sessions in the same room. Set the advertised codecs to match your application.

```ts
import {
  MoqCastBrowserClient, MOQ_DRAFT_VERSION, OPAQUE_OBJECT_FORMAT,
  signalingWebSocketUrl, wallClockTimestampUs,
  type ClientSignalingEvent, type CreateSessionRequest, type DecodedMoqtObject,
} from "@moqcast/web-sdk";

const client = new MoqCastBrowserClient({
  signalingBaseUrl: location.origin,
  signalingWsUrl: signalingWebSocketUrl(location.origin),
});
const room = { tenant_id: "demo", room_id: "live_123" };
const track = "camera/main/video";
const capabilities: CreateSessionRequest["capabilities"] = {
  transports: ["webtransport"],
  moq_draft: MOQ_DRAFT_VERSION,
  object_formats: [OPAQUE_OBJECT_FORMAT],
  media_protocols: ["moqt"],
  video_codecs: [
    { codec: "h264", width: 1280, height: 720, fps: 30, bitrate_bps: 1_000_000 },
  ],
  audio_codecs: [{ codec: "opus", sample_rate: 48_000, channels: 2 }],
  tracks: [],
};
```

## Publish a video track

`publishTrack` waits for the relay to accept the track. The separate `tracks.published` event makes it discoverable in the room catalog. Sending an object can also publish its track implicitly, but the catalog announcement is still the application's responsibility.

```ts
export async function startPublisher() {
  const session = await client.openSession({
    ...room, role: "publisher", user_id: "web_publisher",
    capabilities: { ...capabilities, tracks: [track] },
  });
  try {
    const signaling = await session.connectSignaling();
    const publisher = await session.openPublisher({
      videoDeltaTransportMode: "stream_first", writeTimeoutMs: 250,
    });
    await publisher.publishTrack(track);
    signaling.send({
      type: "tracks.published",
      tracks: [{ namespace: session.session.namespace, track, kind: "video", codec: "h264" }],
    } satisfies ClientSignalingEvent);

    return {
      sendKeyframe(payload: Uint8Array, groupId: bigint, captureTimestampUs: bigint) {
        return publisher.send({
          header: {
            track, groupId, objectId: 0n, priority: "video_keyframe",
            payloadKind: "encoded_video_chunk", captureTimestampUs,
            encodeTimestampUs: BigInt(wallClockTimestampUs()), sendTimestampUs: 0n,
          },
          payload,
        });
      },
      async close() {
        try { await publisher.close(); } finally { await session.close(); }
      },
    };
  } catch (error) {
    await session.close();
    throw error;
  }
}
```

Call `const source = await startPublisher()` and keep it open. For each keyframe, call `await source.sendKeyframe(bytes, groupId, captureTimestampUs)` with an H.264 Annex B access unit including SPS/PPS, a new increasing group ID and the capture time in Unix microseconds. Start each group at object `0n`. For delta frames, keep the group ID, increment the object ID and use `video_delta`. Call `await source.close()` when done.

## Subscribe to the publisher

```ts
export async function startViewer(onObject: (object: DecodedMoqtObject) => void) {
  const session = await client.openSession({
    ...room, role: "subscriber", user_id: "web_viewer",
    target_publisher_id: "web_publisher", capabilities,
  });
  try {
    const signaling = await session.connectSignaling();
    await signaling.snapshotReady;
    const subscriber = await session.openSubscriber({ onObject, onError: console.error });
    await subscriber.subscribeTrack(track);
    signaling.send({
      type: "video.keyframe.request", track, reason: "subscriber_join",
    } satisfies ClientSignalingEvent);
    return async () => {
      subscriber.close();
      await session.close();
    };
  } catch (error) {
    await session.close();
    throw error;
  }
}
```

After the publisher starts, call `const stop = await startViewer(console.log)`. Send a keyframe while the viewer is active. Replace `console.log` with a decoder and renderer for playback. The keyframe request is advisory. A continuous publisher should handle it via `signaling.onEvent` and ask its encoder for a fresh keyframe. Call `await stop()` when leaving.

`subscribeTrack` returns the track alias. It requests initial history with `FILL_PARAMETERS` and live delivery from Next Object. `onObject` receives media from streams, datagrams, fill and FETCH. Use `requestFetch` for explicit history requests and `onOpaqueObject` for raw objects. Use `openIndependentPublisher` and `openIndependentSubscriber` for paired audio on its own media connection, typically `microphone/main/audio`.

## Choose a delivery mode

| Media object | Transport |
| --- | --- |
| Video keyframe | Reliable subgroup stream |
| Video delta | Stream by default, datagram with `videoDeltaTransportMode: "datagram_first"` |
| Audio batch | Datagram |
| Media object too large for a datagram | Stream fallback |

`send` returns `transport`, `fallbackToStream` and `wireBytes` and passes the same result to `onSend`. Each reliable object gets its own unidirectional stream and FIN. `resetReliableTrackWriter` cancels in-flight sends for a track. The application decides when to expire queued objects or lower the encoding profile. Take limits from `session.session.selected.allowed_video_profiles` and policy from `session.session.congestion_policy`. Use `DEFAULT_CONGESTION_POLICY` for offline calculations or tests.

## Signaling and lifecycle

- `connectSignaling()` waits for the socket to open. `snapshotReady` waits for the first room snapshot. Register `onEvent`, `onClose` and `onError` handlers and call their returned unsubscribe functions during teardown.
- Pass flat `ClientSignalingEvent` objects to `send`. The SDK wraps them as `{ schema_version, type, payload }`. Incoming messages are validated and exposed as flat `SignalingEvent` objects.
- The session reuses its signaling socket and default media connection. Changing media roles replaces the default connection. Closing the session also closes independent connections and sends the session DELETE request. A 404 means the session is already gone.
- Handle `MoqCastClientError.code`. Check URLs and browser support for `configuration`, connectivity and timeouts for `network`, HTTP status for `http`, and schema or MOQT compatibility for `protocol`. Stop using a handle after `closed`.

## Protocol and diagnostics

- The [public entry point](src/index.ts) exports `Protocol*` wire types and generated validators for session requests and responses, client and server signaling messages, and relay stats. `parseSessionResponse`, `parseServerSignalingMessage` and `parseRelayStatsResponse` validate unknown JSON and return SDK views.
- Use `encodeAudioPayload` and `decodeAudioPayload` for audio batches, `latencySinceCaptureMs` for timing and `readWebTransportStats` for transport diagnostics. `MoqtStandard` exposes the lower-level draft-23 codecs for protocol work.
- For trusted telemetry, parse a relay snapshot and use `relayPressureForTrack` to inspect queue depth, dropped deltas and slow subscribers. Keep the relay token on the server. See [monitoring](../../docs/deployment/server.md#monitoring).

## Verify changes

After modifying Rust protocol types, run `npm run generate:protocol` from the repository root with Rust installed. Commit the updated [schemas](../../schemas/protocol/v1). The workspace regenerates `src/generated/` locally. With generated files present, check the SDK and run its [tests](test).

```sh
npm run build --workspace @moqcast/web-sdk
npm test --workspace @moqcast/web-sdk
```
