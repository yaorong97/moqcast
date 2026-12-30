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

1. Follow a video track from publisher to viewer in the [architecture overview](architecture/overview.md).
2. Use the [signaling reference](protocol/signaling.md) to discover tracks, create sessions and exchange WebSocket events.
3. Check the [MOQT profile](protocol/moqt-profile.md) for track naming, live subscriptions, cache reads and media timestamps. The repository includes [MOQT draft-23](protocol/spec/moqt-draft-23/draft-ietf-moq-transport-23.txt) and [LOC draft-05](protocol/spec/moqt-draft-23/draft-ietf-moq-loc-05.txt).

## Develop and test

| Task | Guide |
| --- | --- |
| Build and check a change | [Test suites and prerequisites](../tests/README.md#choose-a-suite) |
| Change a protocol type | [Schema generation](../schemas/README.md) explains which generated files to commit. |
| Measure latency and recovery | [Browser and native media](../tests/README.md#browser-and-native-media) · [Network impairment](../tests/README.md#network-impairment) |
| Check MOQT behavior and relay load | [Relay probe and benchmarks](../tests/README.md#relay-probe-and-benchmarks) |
| Review test results | [Reports and failures](../tests/README.md#reports-and-failures) |

## Keep the docs in sync

- Keep English guides under `docs/` and their Chinese counterparts under `docs/zh-CN/` using the same relative paths. List each guide in the index for its language. Use the language switcher at the top of each page to link between languages.
- Check protocol fields against the [Rust types](../crates/moqcast-core/src/protocol) and [generated schemas](../schemas/protocol/v1). See the [default congestion policy](../schemas/protocol/v1/congestion-policy.default.json) for thresholds.
- Check service settings against the [Signaling configuration](../services/signaling/src/config.rs), [Relay configuration](../services/relay/src/config.rs) and [YAML examples](../deploy/config). Compare the [local](../docker-compose.yml) and [public](../deploy/docker-compose.public.yml) Compose files for port mappings and mounts.
- Check test options against the [test runners](../tests/runners). Keep procedures in `docs/zh-CN/testing/` and dated results in `docs/zh-CN/testing/results/`. Historical results apply only to the recorded conditions.
- Update the relevant guides and tests alongside changes to protocols, configuration, endpoints or platform support.
