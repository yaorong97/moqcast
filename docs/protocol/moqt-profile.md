# MoqCast MOQT profile

**English** · [Simplified Chinese](../zh-CN/protocol/moqt-profile.md) · [Documentation](../README.md)

MoqCast implements the single-track publish, subscribe and cache-read paths of [MOQT draft-23](spec/moqt-draft-23/draft-ietf-moq-transport-23.txt) over WebTransport. It uses [LOC draft-05](spec/moqt-draft-23/draft-ietf-moq-loc-05.txt) for capture timestamps. This page describes the subset shared by the clients and Relay. It makes no claim of full draft conformance.

## Establish a connection

1. Use [Signaling](signaling.md#create-a-session) to negotiate `moq_draft: "draft-23"`, transport `webtransport`, object format `opaque` and media protocol `moqt`.
2. Connect to the returned endpoint with the media token. Offer only `moqt-23` as the WebTransport application protocol and check the negotiated value.
3. Exchange `SETUP` before publishing or subscribing. Upgrade the clients and Relay together. There is no draft-18 fallback or translation.

Open a separate bidirectional stream for each `PUBLISH`, `SUBSCRIBE` or standalone `FETCH`. Keep the publication and subscription streams open after acceptance. Send subscription updates on the existing subscription stream.

Control messages start with a variable-length integer type and a variable-length integer payload length, followed by the payload. The default payload limit is 65,535 bytes.

| Operation | Successful response | Effect |
| --- | --- | --- |
| `PUBLISH` | `REQUEST_OK` | Relay accepts objects for the named track. Announce it separately in the signaling catalog. |
| `SUBSCRIBE` | `SUBSCRIBE_OK` | The response supplies the track alias for live delivery and can report the largest known object. |
| `REQUEST_UPDATE` | `REQUEST_OK` | Relay applies updates in order and responds to each one. |
| Standalone `FETCH` | `REQUEST_OK` | Relay serves an explicit range from its local cache. The old `FETCH_OK` message is unused. |

Handle `REQUEST_ERROR` for rejected requests. At the end of delivery, the stream count in `PUBLISH_DONE` includes fill streams.

## Name a track

The application maps the session namespace to six ordered components. For the [signaling example](signaling.md#choose-a-publisher), the full name consists of the following two fields.

| Field | Value |
| --- | --- |
| Namespace | `["tenant", "demo", "room", "live_123", "publisher", "web_publisher"]` |
| Track name | `camera/main/video` |

The slashes belong to a single track name. Keep the full name for discovery and use the negotiated alias on its connection. A namespace contains at most 32 nonempty components. The track name must be nonempty and the full name is limited to 4,096 bytes. The wire codec treats these names as opaque bytes.

## Live subscriptions and cache reads

The Web SDK and the default native video subscription use two filters in the same `SUBSCRIBE` request.

- **Live delivery** uses `LOCATION_FILTER = Next Object`.
- **Cache fill** uses `FILL_PARAMETERS` with its own `LOCATION_FILTER = None` and ascending group order. It requests cached history through the Largest Object reported in `SUBSCRIBE_OK`. The native live bridge skips this fill.

Associate the initial fill stream with the `SUBSCRIBE` request ID. A later fill uses the ID of the `REQUEST_UPDATE` that requested it. Neither path sends a Joining FETCH. An empty fill opens no stream. A failed fill resets its stream and leaves the live subscription running. Canceling the subscription also resets an active fill.

Use `PAUSED` (`0x11`) with value `1` to pause and `0` to resume. Relay attempts a fill only when the request explicitly carries `FILL_PARAMETERS` and the resulting subscription is active. Resuming alone does not replay missed objects. The default `MAX_REQUEST_UPDATES = 0` places no limit on outstanding updates.

For a standalone `FETCH`, use an absolute location range. Endpoints are inclusive, so `EndObject = 0` includes only object zero in the final group. A relative filter returns `INVALID_RANGE`. Relay labels cache gaps and evictions as `Unknown` because it cannot infer whether the publisher ever produced those objects. It does not fetch missing data from an upstream relay.

## Media objects

Relay forwards opaque payloads and preserves unknown object properties. The bundled clients use H.264 Annex B video and batched Opus audio. Codec information comes from the signaling catalog. MoqCast does not automatically add a LOC `CODEC_STRING`.

Each video keyframe starts a group and travels on a reliable subgroup stream. Video deltas use streams by default with an optional datagram-first mode. Audio batches prefer datagrams. Objects too large for a datagram fall back to a stream. See the [Web SDK delivery modes](../../packages/web-sdk/README.md#choose-a-delivery-mode).

Object IDs are ordered within a group. Reorder and deduplicate by `(Group ID, Object ID)` within each track. A temporary gap can occur when live and cached objects arrive together. The receiver waits within a bounded window before skipping the gap.

| Property | Meaning | Unit |
| --- | --- | --- |
| `0x10` | LOC TIMESTAMP at capture | Microseconds since the Unix epoch |
| `0x3800` | MoqCast object duration | Microseconds |
| `0x3802` | MoqCast encode completion time | Microseconds since the Unix epoch |
| `0x3804` | MoqCast send time | Microseconds since the Unix epoch |

The last three properties are application-defined. Senders omit zero timestamps and omit `TIMESCALE`. Receivers use zero for absent timestamps and leave a missing duration unset. Relay ingest and fan-out times stay internal.

## Implementation limits and verification

Track discovery uses the [room catalog](signaling.md#choose-a-publisher). MOQT discovery, `SUBSCRIBE_TRACKS`, native QUIC transport, automatic redirect handling and the full draft timeout policy are outside the implemented subset. `MAX_FILTER_RANGES = 0` disables additional filter ranges. Nonempty range filters return `INVALID_FILTER`.

Compare the [Rust codec](../../crates/moqcast-transport/src/moqt), [Web codec](../../packages/web-sdk/src/moqt-standard.ts) and [Relay handlers](../../services/relay/src/moqt) against the [shared draft-23 vectors](../../tests/fixtures/moqt-standard-draft23.json). The [relay probe](../../tests/README.md#relay-probe-and-benchmarks) exercises MoqCast's own implementation. Interoperability with other implementations requires separate verification.
