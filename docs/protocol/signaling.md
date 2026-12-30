# Signaling protocol

**English** · [Simplified Chinese](../zh-CN/protocol/signaling.md) · [Documentation](../README.md)

Use HTTP to discover tracks and create a session, WebSocket to maintain the room catalog and exchange feedback, and WebTransport to send or receive media. The examples follow one publisher and one viewer in the same room. For a working browser client, see the [Web SDK examples](../../packages/web-sdk/README.md#create-a-client).

The [local deployment](../deployment/server.md#local-demo) exposes Signaling at `http://127.0.0.1:8080`. Browser applications can use the same-origin `/v1/` proxy. Use HTTPS and WSS for public deployments. Keep credentials and full connection URLs out of logs.

## Choose a publisher

Skip discovery if you already know the publisher ID. Otherwise, request the current room catalog before creating a subscriber session.

```http
GET /v1/catalog?tenant_id=demo&room_id=live_123
```

The response is a plain snapshot. For example, after the publisher announces one video track, the room might look like this.

```json
{
  "revision": 1,
  "tracks": [
    {
      "namespace": { "tenant_id": "demo", "room_id": "live_123", "publisher_id": "web_publisher" },
      "track": "camera/main/video",
      "kind": "video",
      "codec": "h264"
    }
  ]
}
```

Select a track and copy its `namespace.publisher_id` into `target_publisher_id`. Several publishers may use the same track name. An empty `tracks` array means there is currently nothing advertised in that room.

This endpoint creates no session and requires no session credential. If room membership is private, enforce access to the catalog at the gateway as well as access to session creation.

## Create a session

Send one `POST /v1/session` per client with `Content-Type: application/json`. The following [requests](../../schemas/protocol/v1/create-session-request.schema.json) use the local configuration, which trusts caller-supplied identities.

### Publisher

Use your own `user_id` and omit `target_publisher_id`. Advertise the video profiles the encoder can produce.

```json
{
  "schema_version": 1,
  "role": "publisher",
  "tenant_id": "demo",
  "room_id": "live_123",
  "user_id": "web_publisher",
  "capabilities": {
    "transports": ["webtransport"],
    "moq_draft": "draft-23",
    "object_formats": ["opaque"],
    "media_protocols": ["moqt"],
    "video_codecs": [
      { "codec": "h264", "width": 1280, "height": 720, "fps": 30, "bitrate_bps": 1000000 }
    ],
    "audio_codecs": [],
    "tracks": ["camera/main/video"]
  }
}
```

### Subscriber

Set `target_publisher_id` explicitly. If omitted in local mode, the namespace defaults to the caller's own user ID. Zeroes in the subscriber's video profile leave the decoder limits unspecified.

```json
{
  "schema_version": 1,
  "role": "subscriber",
  "tenant_id": "demo",
  "room_id": "live_123",
  "user_id": "web_viewer",
  "target_publisher_id": "web_publisher",
  "capabilities": {
    "transports": ["webtransport"],
    "moq_draft": "draft-23",
    "object_formats": ["opaque"],
    "media_protocols": ["moqt"],
    "video_codecs": [
      { "codec": "h264", "width": 0, "height": 0, "fps": 0, "bitrate_bps": 0 }
    ],
    "audio_codecs": [],
    "tracks": []
  }
}
```

### Identity and capability checks

- Tenant, room, user and target publisher IDs accept 1–256 ASCII letters, digits or characters from `._-:@`.
- Each capability list accepts up to 32 entries. Publisher video profiles require positive dimensions, frame rate and bitrate. The request limits are 16,384 pixels per dimension, 240 fps and 200,000,000 bit/s. Server policy can further restrict the accepted profiles.
- For audio, include a codec such as `{ "codec": "opus", "sample_rate": 48000, "channels": 2 }` in `audio_codecs`. The accepted ranges are 1–192,000 Hz and 1–16 channels.
- With `auth.session_creation_secret` configured, a [trusted gateway](../deployment/server.md#session-creation) must authenticate the caller and provide the creation secret and all four identity headers. These override the request body. Keep the creation secret on the gateway.

### Use the response

HTTP 200 returns a [session response](../../schemas/protocol/v1/create-session-response.schema.json) with `Cache-Control: no-store`. Keep each client's response separate.

| Field | How to use it |
| --- | --- |
| `schema_version`, `session_id` | Check version `1`. Use the session UUID for WebSocket setup and deletion. |
| `namespace` | Use the returned tenant, room and publisher identity for track names and announcements. A subscriber receives the target publisher's namespace. |
| `signaling_ticket` | Present once when opening the signaling WebSocket. |
| `endpoint`, `token` | Open WebTransport to the relay endpoint with this media token. Keep the token for session deletion. |
| `media_certificate_hash` | When present, use the 32 SHA-256 bytes for [local WebTransport certificate verification](../deployment/server.md#local-certificate-discovery). |
| `selected` | Check `transport`, `moq_draft`, `object_format`, `media_protocol` and the selected codecs. Choose a publisher video profile from `allowed_video_profiles`. |
| `congestion_policy` | Apply the returned adaptation thresholds. See the [default values](../../schemas/protocol/v1/congestion-policy.default.json). |

Signaling filters the offered profiles against its configured limits. If none survive, choose a lower profile and create a new session before publishing video. A successful HTTP response alone does not guarantee an acceptable video profile.

## Open the signaling WebSocket

Use the Signaling host with the corresponding `ws` or `wss` scheme. Encode both query values with a URL builder.

```http
GET /v1/ws?session_id=<session_id>&ticket=<signaling_ticket>
```

The server claims the ticket during the upgrade. Missing, mismatched or reused credentials return HTTP 401. After the upgrade, send one JSON envelope per text message. The [Web SDK](../../packages/web-sdk/README.md#signaling-and-lifecycle) wraps and unwraps these envelopes for you.

The first server event is `room.snapshot`. A publisher connecting to a new room can receive the following message.

```json
{
  "schema_version": 1,
  "type": "room.snapshot",
  "payload": { "revision": 0, "tracks": [] }
}
```

Replace the local catalog with each snapshot and record its revision. Apply subsequent `track.published` and `track.unpublished` deltas only when their revision exceeds the current value. Revisions can jump. A batch change or a lagging WebSocket receiver can trigger a fresh snapshot.

## Connect media and announce tracks

Open WebTransport using `endpoint`. Set the `token` query parameter to the media token. Subscribers also set `role=subscriber`. Offer `moqt-23`, verify the selected protocol and exchange MOQT `SETUP`. See the [MOQT profile](moqt-profile.md) for track naming and object delivery.

**Publisher.** Wait for Relay to accept `PUBLISH`, then send the following WebSocket message. Listing a track in the HTTP capabilities does not put it in the catalog.

```json
{
  "schema_version": 1,
  "type": "tracks.published",
  "payload": {
    "tracks": [
      {
        "namespace": { "tenant_id": "demo", "room_id": "live_123", "publisher_id": "web_publisher" },
        "track": "camera/main/video",
        "kind": "video",
        "codec": "h264"
      }
    ]
  }
}
```

**Subscriber.** Match the selected namespace and track in the catalog, send MOQT `SUBSCRIBE` to Relay and handle `SUBSCRIBE_OK`. To request a fresh keyframe, send the following message over WebSocket. Signaling forwards it to the bound publisher if the track is registered and the request is allowed.

```json
{
  "schema_version": 1,
  "type": "video.keyframe.request",
  "payload": { "track": "camera/main/video", "reason": "subscriber_join" }
}
```

### Event reference

| Direction | Event | Payload and effect |
| --- | --- | --- |
| Publisher → Signaling | `track.published`, `track.unpublished` | `track` contains one full catalog entry. A change produces a room delta. |
| Publisher → Signaling | `tracks.published`, `tracks.unpublished` | `tracks` contains full entries in the session namespace. A batch change produces one room snapshot. |
| Subscriber → Signaling → Publisher | `video.keyframe.request` | `track` is a name. Include `reason`. Signaling adds the publisher and requesting session IDs when forwarding. |
| Subscriber → Signaling | `subscriber.qoe.report` | Reports reception, decoding and playback quality for a track. |
| Publisher → Signaling | `publisher.telemetry.report` | Reports encoder and transport conditions. |
| Signaling → Publisher | `publisher.adaptation.request` | Identifies the track, target congestion state, source, reason and supporting measurements. |
| Signaling → Room | `room.snapshot` | Replaces the catalog with `revision` and `tracks`. |
| Signaling → Room | `track.published`, `track.unpublished` | Carries `revision` and the full `track` entry. |
| Signaling → Room | `session.closed` | Identifies the closed publisher session by `session_id` and `role`. |

Use the [client](../../schemas/protocol/v1/client-signaling-message.schema.json) and [server](../../schemas/protocol/v1/server-signaling-message.schema.json) schemas for exact payload fields. Invalid or unauthorized events can be ignored without an acknowledgment. Confirm catalog changes through snapshots and deltas.

## Close or reconnect

Stop sending media, close the WebTransport connections and release the session with its media token.

```http
DELETE /v1/session/<session_id>
Authorization: Bearer <token>
```

A successful deletion returns HTTP 200 with `ok`. Repeating the request with the same valid token also succeeds. Close the WebSocket as part of teardown. A dropped socket also triggers cleanup.

Signaling removes only the tracks owned by the departing publisher session and broadcasts their removal and `session.closed`. To reconnect, create a new session, obtain a fresh ticket and repeat publication or subscription.

## Troubleshooting

| Symptom | What to check |
| --- | --- |
| HTTP 400 | Check schema version, identifiers, draft, capabilities and codec limits. |
| HTTP 401 | Check the gateway credentials for creation, the one-time ticket for WebSocket upgrade or the media token for deletion. |
| HTTP 429 or WebSocket close code 1008 | Back off session creation or reduce the signaling message rate. |
| HTTP 503 | Check capacity and [Signaling readiness](../deployment/server.md#local-certificate-discovery), including certificate discovery in local deployments. |
| Oversized request or message | Keep HTTP request bodies and inbound WebSocket frames and messages within 64 KiB each. |
| Relay accepts media but discovery is empty | Verify that the publisher sent a catalog event with the exact namespace returned by Signaling. |
