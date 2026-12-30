# MoqCast documentation

**English** · [Simplified Chinese](zh-CN/README.md) · [Project home](../README.md)

Start with the [local Web Demo](../README.md#quick-start) to publish and watch your first stream. The client, deployment, test runner and schema guides are available in English and Simplified Chinese.

## Use and deploy MoqCast

| I want to… | Start here |
| --- | --- |
| Add streaming to a web app | [Web SDK](../packages/web-sdk/README.md) covers browser sessions, publishing, subscriptions and object delivery. See the [Web Demo source](../apps/web-demo/src) for capture, codecs and playback. |
| Publish or watch from a terminal | [CLI usage](../apps/cli/README.md) covers both commands, TOML settings and browser interoperability. |
| Install or build a native client | [Ubuntu packages](deployment/linux-cli.md) · [Linux dependencies and devices](platforms/linux.md) · [Apple Silicon builds and permissions](platforms/macos.md) |
| Run the services | [Local Compose and certificates](deployment/server.md#local-demo) · [Run with Cargo](deployment/server.md#run-with-cargo) · [Public deployment](deployment/server.md#public-deployment) · [Monitoring](deployment/server.md#monitoring) |

## Understand a stream

The architecture guides, protocol commentary and roadmap are in Simplified Chinese.

1. Follow the [connection sequence diagrams](zh-CN/protocol/signaling-interactions.md) from session creation to media delivery. The [signaling reference](zh-CN/protocol/signaling.md) describes the REST endpoints, WebSocket events and credentials.
2. See how [Signaling](zh-CN/architecture/signaling.md) manages rooms and tracks, and how the [Relay](zh-CN/architecture/relay.md) caches and forwards objects to subscribers.
3. Read about [client responsibilities](zh-CN/architecture/client.md) and [congestion control](zh-CN/architecture/congestion-control.md) to see how feedback influences the publisher. The [Web Demo architecture](zh-CN/architecture/web-demo.md) describes the browser implementation.

For the wire format, see the [MOQT profile](zh-CN/protocol/moqt-profile.md) and [media payload conventions](zh-CN/protocol/moqt-ecosystem-assessment.md). The repository includes the English texts of [MOQT draft-23](protocol/spec/moqt-draft-23/draft-ietf-moq-transport-23.txt) and [LOC draft-05](protocol/spec/moqt-draft-23/draft-ietf-moq-loc-05.txt).

The [target architecture](zh-CN/architecture/architecture-plan.md) describes the longer-term design. The [roadmap](zh-CN/planning/roadmap.md) tracks progress and priorities.

## Develop and test

| Task | Guide |
| --- | --- |
| Build and check a change | [Test suites and prerequisites](../tests/README.md) · [Repository layout and development commands (Chinese)](zh-CN/architecture/repository.md) |
| Change a protocol type | [Schema generation](../schemas/README.md) explains which generated files to commit. |
| Verify MOQT behavior | [Interoperability tests (Chinese)](zh-CN/testing/moqt-interoperability.md) cover the local probe and independent verification. |
| Measure latency and recovery | [Browser and native tests under network impairment (Chinese)](zh-CN/testing/latency-automation.md) |
| Measure relay load | [In-process queue benchmark (Chinese)](zh-CN/testing/relay-queue-bench.md) · [End-to-end WebTransport benchmark (Chinese)](zh-CN/testing/relay-e2e-bench.md) |
| Document a field test | [Test report template (Chinese)](zh-CN/testing/public-test-record.md) · [August 2026 historical sample (Chinese)](zh-CN/testing/results/2026-08-16-public.md) |

## Keep the docs in sync

- Keep English guides under `docs/` and their Chinese counterparts under `docs/zh-CN/` using the same relative paths. Link to the Chinese guide when an English version is unavailable.
- Check protocol fields against the [Rust types](../crates/moqcast-core/src/protocol) and [generated schemas](../schemas/protocol/v1). See the [default congestion policy](../schemas/protocol/v1/congestion-policy.default.json) for thresholds.
- Check service settings against the [Signaling configuration](../services/signaling/src/config.rs), [Relay configuration](../services/relay/src/config.rs) and [YAML examples](../deploy/config). Compare the [local](../docker-compose.yml) and [public](../deploy/docker-compose.public.yml) Compose files for port mappings and mounts.
- Check test options against the [test runners](../tests/runners). Keep procedures in `docs/zh-CN/testing/` and dated results in `docs/zh-CN/testing/results/`. Historical results apply only to the recorded conditions.
- Update the relevant guides and tests alongside changes to protocols, configuration, endpoints or platform support.
