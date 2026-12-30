# MoqCast documentation

**English** · [简体中文](zh-CN/README.md) · [Project home](../README.md)

Start with the [local Web Demo](../README.md#quick-start) to publish and watch your first stream. The detailed guides linked below are in Simplified Chinese. The protocol specifications and source code are linked separately.

## Use and deploy MoqCast

| I want to… | Start here |
| --- | --- |
| Add streaming to a web app | [Web SDK](../packages/web-sdk/README.md) covers browser sessions, publishing, subscriptions and object delivery. The [Web Demo](architecture/web-demo.md) adds capture, codecs and playback. |
| Publish or watch from a terminal | [CLI usage](../apps/cli/README.md) covers both commands, TOML settings and browser interoperability. |
| Install or build a native client | [Ubuntu packages](deployment/linux-cli.md) · [Linux dependencies and devices](platforms/linux.md) · [Apple Silicon builds and permissions](platforms/macos.md) |
| Run the services | [Local Compose and certificates](deployment/server.md#本地部署测试) · [Public deployment](deployment/server.md#公网部署) · [Operations](deployment/server.md#运维手册) · [Monitoring](deployment/server.md#观测接口) |

## Understand a stream

1. Follow the [connection sequence diagrams](protocol/signaling-interactions.md) from session creation to media delivery. The [signaling reference](protocol/signaling.md) describes the REST endpoints, WebSocket events and credentials.
2. See how [Signaling](architecture/signaling.md) manages rooms and tracks, and how the [Relay](architecture/relay.md) caches and forwards objects to subscribers.
3. Read about [client responsibilities](architecture/client.md) and [congestion control](architecture/congestion-control.md) to see how feedback influences the publisher.

For the wire format, see the [MOQT profile](protocol/moqt-profile.md) and [media payload conventions](protocol/moqt-ecosystem-assessment.md). The repository includes the English texts of [MOQT draft-23](protocol/spec/moqt-draft-23/draft-ietf-moq-transport-23.txt) and [LOC draft-05](protocol/spec/moqt-draft-23/draft-ietf-moq-loc-05.txt).

The [target architecture](architecture/architecture-plan.md) describes the longer-term design. The [roadmap](planning/roadmap.md) tracks progress and priorities.

## Develop and test

| Task | Guide |
| --- | --- |
| Build and check a change | [Repository layout and development commands](architecture/repository.md) · [Test suites and prerequisites](../tests/README.md) |
| Change a protocol type | [Schema generation](../schemas/README.md) explains which generated files to commit. |
| Verify MOQT behavior | [Interoperability tests](testing/moqt-interoperability.md) explain the scope of the local probe and what independent verification requires. |
| Measure latency and recovery | [Browser and native tests under network impairment](testing/latency-automation.md) |
| Measure relay load | [In-process queue benchmark](testing/relay-queue-bench.md) · [End-to-end WebTransport benchmark](testing/relay-e2e-bench.md) |
| Document a field test | [Test report template](testing/public-test-record.md) · [August 2026 historical sample](testing/results/2026-08-16-public.md) |

## Keep the docs in sync

- Check protocol fields against the [Rust types](../crates/moqcast-core/src/protocol) and [generated schemas](../schemas/protocol/v1). See the [default congestion policy](../schemas/protocol/v1/congestion-policy.default.json) for thresholds.
- Check service settings against the [Signaling configuration](../services/signaling/src/config.rs), [Relay configuration](../services/relay/src/config.rs) and [YAML examples](../deploy/config). Compare the [local](../docker-compose.yml) and [public](../deploy/docker-compose.public.yml) Compose files for port mappings and mounts.
- Check test options against the [test runners](../tests/runners). Keep procedures in `docs/testing/` and dated results in `docs/testing/results/`. Historical results apply only to the recorded conditions.
- Update the relevant guides and tests alongside changes to protocols, configuration, endpoints or platform support.
