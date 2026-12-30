# MoqCast documentation

**English** · [Simplified Chinese](zh-CN/README.md) · [Project home](../README.md)

Start with the [local Web Demo](../README.md#quick-start) to publish and watch your first stream. The detailed guides below are in Simplified Chinese. The original MOQT and LOC specifications are in English.

## Use and deploy MoqCast

| I want to… | Start here |
| --- | --- |
| Add streaming to a web app | [Web SDK](../packages/web-sdk/README.md) covers browser sessions, publishing, subscriptions and object delivery. The [Web Demo](zh-CN/architecture/web-demo.md) adds capture, codecs and playback. |
| Publish or watch from a terminal | [CLI usage](../apps/cli/README.md) covers both commands, TOML settings and browser interoperability. |
| Install or build a native client | [Ubuntu packages](zh-CN/deployment/linux-cli.md) · [Linux dependencies and devices](zh-CN/platforms/linux.md) · [Apple Silicon builds and permissions](zh-CN/platforms/macos.md) |
| Run the services | The [deployment guide](zh-CN/deployment/server.md) covers local Compose, certificates, public deployment, operations and monitoring. |

## Understand a stream

1. Follow the [connection sequence diagrams](zh-CN/protocol/signaling-interactions.md) from session creation to media delivery. The [signaling reference](zh-CN/protocol/signaling.md) describes the REST endpoints, WebSocket events and credentials.
2. See how [Signaling](zh-CN/architecture/signaling.md) manages rooms and tracks, and how the [Relay](zh-CN/architecture/relay.md) caches and forwards objects to subscribers.
3. Read about [client responsibilities](zh-CN/architecture/client.md) and [congestion control](zh-CN/architecture/congestion-control.md) to see how feedback influences the publisher.

For the wire format, see the [MOQT profile](zh-CN/protocol/moqt-profile.md) and [media payload conventions](zh-CN/protocol/moqt-ecosystem-assessment.md). The repository includes the English texts of [MOQT draft-23](protocol/spec/moqt-draft-23/draft-ietf-moq-transport-23.txt) and [LOC draft-05](protocol/spec/moqt-draft-23/draft-ietf-moq-loc-05.txt).

The [target architecture](zh-CN/architecture/architecture-plan.md) describes the longer-term design. The [roadmap](zh-CN/planning/roadmap.md) tracks progress and priorities.

## Develop and test

| Task | Guide |
| --- | --- |
| Build and check a change | [Repository layout and development commands](zh-CN/architecture/repository.md) · [Test suites and prerequisites](../tests/README.md) |
| Change a protocol type | [Schema generation](../schemas/README.md) explains which generated files to commit. |
| Verify MOQT behavior | [Interoperability tests](zh-CN/testing/moqt-interoperability.md) explain the scope of the local probe and what independent verification requires. |
| Measure latency and recovery | [Browser and native tests under network impairment](zh-CN/testing/latency-automation.md) |
| Measure relay load | [In-process queue benchmark](zh-CN/testing/relay-queue-bench.md) · [End-to-end WebTransport benchmark](zh-CN/testing/relay-e2e-bench.md) |
| Document a field test | [Test report template](zh-CN/testing/public-test-record.md) · [August 2026 historical sample](zh-CN/testing/results/2026-08-16-public.md) |

## Keep the docs in sync

- Keep English guides under `docs/` and their Chinese counterparts under `docs/zh-CN/` using the same relative paths. Link to the Chinese guide when an English version is unavailable.
- Check protocol fields against the [Rust types](../crates/moqcast-core/src/protocol) and [generated schemas](../schemas/protocol/v1). See the [default congestion policy](../schemas/protocol/v1/congestion-policy.default.json) for thresholds.
- Check service settings against the [Signaling configuration](../services/signaling/src/config.rs), [Relay configuration](../services/relay/src/config.rs) and [YAML examples](../deploy/config). Compare the [local](../docker-compose.yml) and [public](../deploy/docker-compose.public.yml) Compose files for port mappings and mounts.
- Check test options against the [test runners](../tests/runners). Keep procedures in `docs/zh-CN/testing/` and dated results in `docs/zh-CN/testing/results/`. Historical results apply only to the recorded conditions.
- Update the relevant guides and tests alongside changes to protocols, configuration, endpoints or platform support.
