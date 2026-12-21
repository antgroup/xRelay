# Linux build

Requirements: Linux, C++17 compiler, Git, CMake, Make or Ninja, Perl for
BoringSSL, `patch` and POSIX threads. The build compiles the pinned libconfig++
source with xRelay. Test scripts
require CMake/CTest 3.21 or newer, Python 3, OpenSSL CLI and `ss`.

For Ubuntu/Debian:

```bash
sudo apt-get update
sudo apt-get install build-essential cmake git perl patch openssl python3 iproute2
BUILD_MODE=release JOBS=4 RELAY_JOBS=4 ./build.sh
```

Go is not required by the current xRelay build or its tests: `build.sh`
builds only BoringSSL's `ssl` and `crypto` targets and does not build or run its
upstream test targets.
Install Go separately when running BoringSSL's Go-based tests/tools, building
BoringSSL in FIPS mode, or generating symbol-prefix headers. These are not part
of the default xRelay build.

The script initializes transport submodules and exports the pinned xquic source,
then builds BoringSSL, xquic and `build/relay`.
See the [dependency inventory](Dependencies.md) for exact revisions and license
notices.

The pinned xquic source is under `third_party/xquic`; exported sources
and libraries are under `build_deps/xquic-src` and `build_deps/xquic-build`.
Update the submodule gitlink to upgrade `alibaba/xquic`. `scripts/prepare_xquic.sh` checks
the pinned revision before reusing the exported sources. The build enables
upstream WebTransport with `XQC_ENABLE_WEBTRANSPORT=ON`.
The Relay transport library links the upstream static XQUIC archive.
The submodule tracks `main` for explicit updates; ordinary builds
use the exact recorded commit rather than automatically following the branch.
`scripts/prepare_libwebsockets.sh` prepares the public WS/WSS dependency under
`build_deps/libwebsockets-src`; CMake builds it with BoringSSL and SMP enabled.

`BUILD_MODE` accepts `debug` (default) and `release`; `ENABLE_ASAN=ON` instruments
Relay and xquic; BoringSSL is built without sanitizer instrumentation. Choose `JOBS` and `RELAY_JOBS` according to available memory. `--clean`
discards build caches. CMake resolves system libraries; use `CMAKE_PREFIX_PATH`
for an explicitly installed prefix. No bundled binary fallback is used.

## Tests

```bash
BUILD_TESTING=ON BUILD_MODE=debug ENABLE_ASAN=ON JOBS=4 RELAY_JOBS=4 ./build.sh
cmake --build build --target relay_lifecycle_tests --parallel 4
ctest --test-dir build -L unit-lifecycle --output-on-failure
./run_tests.sh unit
./run_tests.sh integration
python3 tests/integration/transport/RunTransportIntegration.py --node /path/to/node22
```

The smoke client shares production MoQ codecs and uses xquic directly. It does not
build or link XLink audio, video, QoS, curl or codec modules. Integration tests
start an isolated local Relay and validate actual payload delivery; a successful
compile or CONNECT response alone is insufficient.

The transport integration runner starts isolated two-worker WS and WSS servers
and checks both directions against a native QUIC client, including media,
Datagram, namespace, Fetch and BIDI payloads. It uses a temporary self-signed
certificate and checks the client and server exit status. The runner prints
its report directory. Pass `--report-dir` to specify an empty directory.
See [Transport threads](TransportThreads.md) for configuration and ownership.

`./scripts/run_ci.sh --integration` requires Node.js 22 on your path. The WS/WSS runner prints its
temporary report directory. Unit and QUIC/WebTransport reports go to `build_test_result`. No deployment or publication
is performed by these scripts.

### Draft-22 loopback test

Build with `BUILD_TESTING=ON` and run the following commands from the repository root.

```sh
cmake --build build --target relay_lifecycle_tests
ctest --test-dir build -R 'NativeQuicTest|NativeSetupAndIndependentRequestsOverQuic' --output-on-failure --no-tests=error
```

The tests start a local relay and two native QUIC clients using ALPN `moqt-22`. They cover PUBLISH and SUBSCRIBE, pause and resume, alias rewriting, object properties, datagrams and PUBLISH_DONE.

- SUBSCRIBE_NAMESPACE reports namespace suffixes. SUBSCRIBE_TRACKS delivers matching tracks on separate PUBLISH streams. When there is no local publisher, the relay routes SUBSCRIBE to namespace owners, preferring exact matches.
- TRACK_STATUS reports locally known tracks. FETCH forwards the requested group order to a connected publisher. The tests cover data arriving before FETCH_OK, cancellation and upstream errors.

## GitHub Actions

`.github/workflows/ci.yml` runs on pushes, pull requests and manual dispatch.
The source job checks MIT SPDX headers on every run and uses clang-format 22.1.1
on changed C/C++ lines. See [the format baseline](SourceStyle.md#format-baseline).
The build job installs Node.js 22 and the Linux packages listed above. With
`--integration`, it runs the native QUIC ↔ WS/WSS forwarding suite in both
directions, followed by the native QUIC and WebTransport integration suite.

The xquic submodule uses `https://github.com/alibaba/xquic.git` and pins the
reviewed commit containing WebTransport support. Both jobs use public source
dependencies. No secret or private-repository credential is configured in the workflow.

## Build metadata

`VERSION` is the release version source (currently `0.1.0`). Git builds record
the full current HEAD commit, with `-dirty` when tracked files have uncommitted
changes, and the UTC build time. Missing or invalid source metadata fails the
build.

Use a Git checkout for the ordinary `./build.sh` workflow: it initializes
submodules and exports their pinned sources. GitHub-generated source ZIP/tar
archives do not contain initialized submodule contents and are not standalone
build packages. Setting `XRELAY_GIT_SHA` does not provide those dependencies
or enable Git submodule operations.

The Docker build uses a source snapshot prepared from a Git checkout. Initialize
submodules and export xquic/libwebsockets as documented in [Docker build](build-with-docker.md),
then pass `XRELAY_GIT_SHA` as a build argument. Inside Docker, the build skips
Git submodule updates and source preparation because those inputs are already
present. This is the supported build path without Git metadata.
