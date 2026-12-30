# MoqCast

**English** · [Simplified Chinese](README.zh-CN.md)

[![CI](https://github.com/yaorong97/moqcast/actions/workflows/ci.yml/badge.svg)](https://github.com/yaorong97/moqcast/actions/workflows/ci.yml) [![Release](https://img.shields.io/github/v/release/yaorong97/moqcast)](https://github.com/yaorong97/moqcast/releases) [![License](https://img.shields.io/badge/license-Apache_2.0-blue)](LICENSE) [![MOQT](https://img.shields.io/badge/MOQT-draft--23-267774)](docs/zh-CN/protocol/moqt-profile.md)

MoqCast is a low-latency live streaming system built on Media over QUIC (MoQ). Publish a camera or share a screen from a browser, then watch the stream in another browser or with the native CLI.

The Rust backend separates room and session management from media delivery. The included Web Demo, TypeScript SDK and GStreamer clients use the same MOQT draft-23 transport.

[Quick start](#quick-start) · [How it works](#how-it-works) · [Clients](#clients) · [Documentation](docs/README.md)

## Quick start

Use Docker with Compose and a browser that supports WebTransport and WebCodecs with H.264 and Opus. Run the browser on the same machine as Docker. The local setup uses development credentials and publishes ports on the host. Only run it on a trusted network.

```sh
git clone https://github.com/yaorong97/moqcast.git
cd moqcast
docker compose up --build
```

Open the [Web Demo](http://127.0.0.1:5173) in a regular window and a private window.

1. **Publish.** In the regular window, set **Publisher ID** under **Stream settings** to `web_publisher` and click **Save**. Click **Publish**, allow camera and microphone access, and wait for `publishing`.
2. **Watch.** In the private window, keep the defaults and click **Watch**. Check that the status changes to `subscribing` and video plays in the main panel.
3. **Stop.** Click **Stop** in the viewer and **Release devices** in the publisher. Press Ctrl+C in the terminal to stop Compose.

To share a screen, set **Source** to **Screen share** before publishing. To inspect rooms, streams and relay queues, open the [Admin Console](http://127.0.0.1:5174), enter `local-dev-admin-secret` in **Admin token** and click **Connect**.

## How it works

```mermaid
flowchart LR
    P[Publisher] -->|Publish| R[Relay]
    R -->|Deliver tracks| V[Viewer]
    P <-->|HTTP / WebSocket| S[Signaling]
    S <-->|HTTP / WebSocket| V
    S -.->|Read stats| R
```

- **Signaling** creates sessions, checks permissions, maintains the room catalog and sends quality feedback to publishers.
- **Relay** forwards MOQT objects over WebTransport without decoding the media. It caches recent objects so a viewer joining midstream can request earlier frames.
- **Clients** capture, encode and play media. Publishers can adapt video quality using receiver feedback and relay queue pressure.

## Clients

| Client | Supported platforms | Features |
| --- | --- | --- |
| **Web** | Browsers with WebTransport and WebCodecs | Use the [Web Demo](apps/web-demo) to stream camera video, share a screen or watch a stream. Integrate publishing and subscriptions into your own app with the [Web SDK](packages/web-sdk/README.md). |
| **[Native CLI](apps/cli/README.md)** | [Linux](docs/platforms/linux.md) and [macOS](docs/platforms/macos.md) (Apple Silicon) | Publish and watch streams with GStreamer using `moqcast-publish` and `moqcast-watch`. |

[CLI packages](https://github.com/yaorong97/moqcast/releases) target Ubuntu 24.04 amd64. See the [installation guide](docs/deployment/linux-cli.md) for checksum verification and setup.

## Documentation

- [Documentation Index](docs/README.md)
- [Deployment Guide](docs/deployment/server.md)
- [Roadmap](docs/zh-CN/planning/roadmap.md) (Chinese)

## License

[Apache License 2.0](LICENSE)
