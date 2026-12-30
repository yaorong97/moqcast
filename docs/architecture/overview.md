# How a stream moves through MoqCast

**English** · [Chinese documentation](../zh-CN/README.md) · [Documentation](../README.md)

A single-node deployment runs two services. **Signaling** answers “Which tracks can I watch?” over HTTP and WebSocket. **Relay** delivers the encoded objects for those tracks over WebTransport. Both the Web Demo and the native CLI use this split, so either can watch a stream from the other.

## From camera to viewer

The diagram follows one video track. Each client opens its own signaling session and its own connection to Relay. The viewer in this example already knows the publisher ID.

```mermaid
sequenceDiagram
    participant P as Publisher
    participant S as Signaling
    participant R as Relay
    participant V as Viewer
    P->>S: POST /v1/session (publisher)
    S-->>P: Namespace, endpoint, token and ticket
    P->>S: Open WebSocket with ticket
    S-->>P: room.snapshot
    P->>R: WebTransport with token, SETUP, PUBLISH
    R-->>P: REQUEST_OK
    P->>S: tracks.published
    P->>R: Encoded video objects
    V->>S: POST /v1/session (subscriber, target publisher)
    S-->>V: Namespace, endpoint, token and ticket
    V->>S: Open WebSocket with ticket
    S-->>V: room.snapshot with the video track
    V->>R: WebTransport with token, SETUP, SUBSCRIBE
    R-->>V: SUBSCRIBE_OK
    R-->>V: Cached objects when available and live objects
    opt Viewer needs a fresh keyframe
        V->>S: video.keyframe.request
        S-->>P: Forward request to the selected publisher
        P->>R: New video group starting with a keyframe
        R-->>V: Keyframe and subsequent frames
    end
```

Publishing has two steps. A successful MOQT `PUBLISH` lets the publisher send objects to Relay. The WebSocket event `tracks.published` puts the track in the room catalog. If a publisher skips the second step, Relay can receive media while the viewer sees an empty catalog.

A viewer can use [catalog discovery](../protocol/signaling.md#choose-a-publisher) before creating a session. Two publishers can both have a track named `camera/main/video`. The viewer selects one by its tenant, room and publisher ID, then subscribes to the track by name. Audio travels on a separate track such as `microphone/main/audio`.

## Joining a live stream

A viewer joining between keyframes needs a point where decoding can start. The publisher begins a new video group at each keyframe. The viewer can request recent objects with its live subscription. Relay reads its local cache while live delivery continues, so the receiver may see objects out of order. It uses the group and object IDs to reorder them and discard duplicates.

If the cache lacks a usable keyframe, the viewer can request a fresh one through Signaling. Only the publisher can encode it. See the [MOQT profile](../protocol/moqt-profile.md#live-subscriptions-and-cache-reads) for cache boundaries and delivery rules.

## Feedback and monitoring

Relay gives each subscriber a bounded queue. A slow viewer can lose queued delta frames while other viewers continue receiving the stream. Signaling polls Relay's private stats endpoint and combines relay pressure with subscriber quality reports to inform publisher adaptation. The publisher decides how to adjust its encoder within the negotiated profiles.

The [Admin Console](../../apps/admin-console) reads `GET /v1/admin/overview` from Signaling with an admin token. It sees cached relay statistics. A stale snapshot can explain missing counters even while media is flowing. See [monitoring](../deployment/server.md#monitoring) for the checks to run.

## Where the code lives

| Component | Responsibilities |
| --- | --- |
| [Web Demo](../../apps/web-demo/src) and [Web SDK](../../packages/web-sdk/README.md) | The demo captures, encodes, decodes and renders media. The SDK handles sessions, signaling and MOQT object delivery. |
| [Native CLI](../../apps/cli/README.md) and [Rust client](../../crates/moqcast-client/src) | The CLI uses GStreamer on Linux and macOS. The client library manages signaling and media connections. |
| [Signaling](../../services/signaling/src) | Creates sessions, issues credentials, tracks room revisions and routes feedback. |
| [Relay](../../services/relay/src) | Accepts WebTransport connections, caches objects and forwards them to subscribers without decoding the payload. |
| [Core](../../crates/moqcast-core/src) and [Transport](../../crates/moqcast-transport/src) | Share protocol types, policy definitions and wire codecs across Rust components. The [schemas](../../schemas/README.md) also drive Web SDK validation. |

## Restart and recovery

The room registry can persist revision counters. Live sessions, published tracks and cached media belong to the running services. After a full restart, publishers create new sessions, publish their tracks and announce them again. Viewers refresh the catalog and resubscribe. Applications using the Web SDK handle [reconnection and cleanup](../../packages/web-sdk/README.md#signaling-and-lifecycle).

For service addresses, certificates and public routing, see the [deployment guide](../deployment/server.md).
