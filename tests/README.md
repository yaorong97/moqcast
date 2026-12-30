# Run the MoqCast tests

**English** · [Simplified Chinese](README.zh-CN.md) · [Documentation](../docs/README.md)

Run the [test runner](runtest.py) from the repository root with Python 3.10 or later. Start with `quick` for changes to Rust services, protocol types or web packages. It requires Rust, Cargo, npm and a [supported Node.js version](../package.json). It can run without GStreamer.

```sh
python3 tests/runtest.py quick
```

The web suite runs `npm ci` and [regenerates the protocol](../schemas/README.md). The Rust integration tests need permission to open loopback ports. To preview the full suite list without checking dependencies, running tests or creating a report directory, use the following command.

```sh
python3 tests/runtest.py all --dry-run
```

## Choose a suite

You can name several suites in one invocation. The runner removes duplicates and runs the suites in order. Run local media tests one at a time because they share service ports.

| Suite | Coverage | Requirements |
| --- | --- | --- |
| `quick` | Runs `infra`, `rust` and `web` | Python, Rust and the web toolchain |
| `infra` | Regression tests for the runner, analysis tools and cleanup | Python and a POSIX shell. Linux-specific tests skip on other platforms. |
| `rust` | Workspace tests except the CLI, including HTTP, WebSocket and QUIC integration | Rust and loopback networking |
| `web` | Protocol generation, SDK type checks, both frontend builds and SDK and Demo tests | Rust, Node.js and npm |
| `cli` | CLI unit and configuration tests | Rust and GStreamer development libraries. See [Linux](../docs/platforms/linux.md) or [macOS](../docs/platforms/macos.md). |
| `interop` | Web to CLI and CLI to Web with H.264 and Opus, including republishing | Linux, both toolchains, H.264-capable Chromium and GStreamer plugins |
| `e2e` | Healthy network baseline using the `clear` scenario | Web by default. Native media requires Linux and GStreamer. |
| `weak` | Network impairment scenarios, one run each by default | Same as `e2e`. The optional netem backend requires Linux. |
| `relay` | Internal MOQT probe, queue benchmark and WebTransport benchmark | Rust release build and loopback networking. Each benchmark defaults to 10 seconds. |
| `check` | [Local CI checks](../scripts/ci/check.sh), including formatting, Clippy, release builds and generated file checks | Rust with rustfmt and Clippy, Python, Node.js and npm. Runs without Docker. |
| `all` | `quick`, `cli`, `relay`, `interop`, then both clients' `e2e` and `weak` suites | Full Linux toolchain. Run `check` separately. |

Examples for individual changes and longer runs follow. Pick the command that matches your environment.

```sh
python3 tests/runtest.py rust cli
python3 tests/runtest.py interop
python3 tests/runtest.py e2e --client web
python3 tests/runtest.py weak --client native --backend netem --repeats 3
python3 tests/runtest.py relay --duration 30
python3 tests/runtest.py check
python3 tests/runtest.py all
```

The explicit suite names `e2e-web`, `e2e-native`, `weak-web` and `weak-native` also work. On macOS, select supported suites individually. The CLI runner can load the [official GStreamer environment](../macos-env.sh) when needed.

## Browser and native media

The runner builds and starts local services for `interop`, `e2e` and `weak`. Browser runs install the Chromium version selected by Playwright. Pass `--chromium /absolute/path/to/chromium` to use an existing executable. Install the browser's system dependencies and the required GStreamer plugins beforehand.

The [interop runner](runners/cli-web-smoke.py) uses synthetic video and audio. It needs elements including `videotestsrc`, `audiotestsrc`, `x264enc`, `h264parse`, `avdec_h264`, `opusenc` and `opusdec`. Each direction covers the initial publication and a second publication in the same room. A fresh viewer joins for the second publication, so the test does not exercise automatic recovery of the original viewer.

Native tests use `fakesink` by default to check delivery into the playback pipeline. Browser measurements include canvas rendering and the audio playback clock. Compare results at the same measurement point. For physical camera, display and speaker checks, use the [manual CLI and Web walkthrough](../apps/cli/README.md#diagnostics-and-interoperability).

## Network impairment

| Entry point | When to use it |
| --- | --- |
| [Web](runners/latency-e2e.sh) and [native](runners/latency-e2e-native.sh) latency runners | Test an existing deployment with your own impairment and cleanup hooks. |
| [Linux network namespace runner](weak-network/linux-weak-network-e2e.sh) | Apply timed uplink and downlink changes to an existing deployment. Requires sudo for veth and NAT setup. Clients in the same namespace share shaping. |
| [Single local scenario](weak-network/udp-weak-network-e2e.py) | Start isolated services and clients for one scenario with the UDP or netem backend. |
| [Local matrix](weak-network/weak-network-matrix.py) | Run scenarios, control modes and repetitions serially and collect a combined report. |

The default UDP proxy works with fewer privileges. Linux netem requires `unshare`, `ip`, `tc`, `ethtool` and working unprivileged user and network namespaces. Web `downlink400` requires per-browser isolation, so the Web UDP matrix omits it.

Record the backend and scenario parameters with each report. For example, the UDP `burst` scenario drops packets for 200 ms every 1,500 ms, while netem uses a Gilbert–Elliott model. The [timed scenarios](weak-network/scenarios) have their own parameters.

To run a selected native matrix directly, build the binaries first and choose a new output directory.

```sh
cargo build --locked -p moqcast-cli -p moqcast-relay -p moqcast-signaling --bins
python3 tests/weak-network/weak-network-matrix.py \
  --client native --backend udp --scenarios clear rate400 loss3 blackout \
  --modes enforced --repeats 3 --output .local/test-output/native-matrix
```

See the [latency and recovery guide](../docs/zh-CN/testing/latency-automation.md) (Chinese) for scenario definitions, slow-viewer isolation and pass criteria.

## Reports and failures

By default, each test run creates `.local/test-output/suite-<UTC timestamp>-<suffix>/` with `summary.json`, one log per suite and any suite-specific reports. Use `--output` to choose a directory that does not exist yet. Interop logs and results are under `interop/`.

- Missing tools or unsupported platforms fail before the suites run. If one suite fails, the runner continues with the others.
- Ctrl+C stops the active process group and preserves partial results. A failure or interruption returns a nonzero exit code.
- Standalone latency runs use `.local/test-output/latency-e2e/` for Web and `.local/test-output/native-latency/` for native. Set `MOQCAST_LATENCY_OUTPUT_DIR` to override the location.
- Git ignores local output. Include the revision, commands, environment and failures in any [published test report](../docs/zh-CN/testing/public-test-record.md) (Chinese).

## Test ownership and CI

Keep unit and integration tests with the component they exercise. Put shared Rust and Web vectors in [fixtures](fixtures/), orchestration in [runners](runners/), native analysis tools in [support](support/) and regression tests for these tools in [infra](infra/).

[GitHub Actions](../.github/workflows/ci.yml) checks Rust, Python tooling, generated schemas, SDK types and web tests. A separate image job starts the four containers and checks health, readiness, frontend pages and API proxies. Run CLI tests, browser end-to-end tests, network impairment tests and relay benchmarks separately. Optional Rust tests marked `#[ignore]` require explicit selection.

The [MOQT probe](../docs/zh-CN/testing/moqt-interoperability.md) exercises MoqCast's own implementations. The short [queue](../docs/zh-CN/testing/relay-queue-bench.md) and [WebTransport](../docs/zh-CN/testing/relay-e2e-bench.md) benchmarks are smoke tests. Use independent implementations for interoperability claims and representative workloads for capacity estimates. These three guides are in Simplified Chinese.
