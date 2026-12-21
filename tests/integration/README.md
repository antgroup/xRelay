# Relay end-to-end smoke tests

`stress_pubsub_client` uses the pinned `alibaba/xquic` revision and xRelay's
MoQ draft-22 codecs. See the [dependency versions and licenses](../../docs/Dependencies.md).

The two publish/subscribe smoke tests open separate publisher and subscriber connections for three tracks
named `audio`, `video`, and `data`. Once all three subscriptions succeed, the
publisher sends synthetic payloads at 20 objects per second. Each track uses
reliable unidirectional streams. The subscriber checks each object's sequence
number, length, and bytes. The sent and received counts must match exactly.
The synthetic audio and video payloads exercise forwarding.

```bash
./build.sh
RELAY_TEST_JOBS=2 ./run_tests.sh integration
```

CTest runs `integration.StressPubSubE2E` over native QUIC and
`integration.WebTransportPubSubE2E` over WebTransport. The WebTransport test
uses HTTP/3 extended CONNECT over `h3`. Each peer sends SETUP on its own
unidirectional control stream. Each request uses a separate bidirectional
stream. Media objects travel on unidirectional streams. The test also checks
the datagram's track and payload and waits for session-close callbacks on
the publisher and subscriber.
Two additional QUIC cases check late subscribers and PUBLISH_DONE across
overlapping subgroups, and FETCH cancellation followed by a new FETCH on the
same connection. The default runner starts an isolated two-shard Relay with
a temporary certificate. It also checks QUIC and WebTransport source-port
changes, cross-shard 0-RTT acceptance, and a full handshake with an old
ticket after restarting that Relay.

## Test a running relay

To use the [sample relay](../../docs/GettingStarted.md#start-the-relay) on
`127.0.0.1:8800`, keep it running and run this command from the repository
root in another terminal. This runs the four forwarding and lifecycle tests
and skips checks that require the runner to manage the relay.

```bash
RELAY_INTEGRATION_SERVER_PORT=8800 ./run_tests.sh integration
```

Look for `100% tests passed` in the CTest summary. The JUnit report is
`build_test_result/integration/TEST-relay-integration.xml`. CTest writes
the detailed output to `build/tests/integration/Testing/Temporary/LastTest.log`.

## Run the client separately

```bash
cmake -S tests/integration -B build/tests/integration
cmake --build build/tests/integration -j2
./build/tests/integration/stress_pubsub_client -a 127.0.0.1 -p 8800 -d 10
./build/tests/integration/stress_pubsub_client -w -a 127.0.0.1 -p 8800 -d 10
```

`-n` sets the namespace and `-t` sets the track prefix. The default namespace
includes the process ID. Use `-w` for WebTransport and supply a numeric IPv4
address. These tests use temporary self-signed certificates with certificate
identity verification disabled. A successful smoke run exits with status 0 and
prints `SELF_CHECK: PASS`.

CMake uses `build_deps/xquic-src`, `build_deps/xquic-build`, and
`third_party/boringssl/build` by default. Set `XQUIC_SOURCE_DIR`,
`XQUIC_BUILD_DIR`, or `BORINGSSL_ROOT` to use other builds of the public
dependencies. These tests exercise real network delivery using the repository's
own codecs. Use [the interoperability suite](../interop/README.md) to test
independent MoQ implementations.

Run `ENABLE_ASAN=ON ./run_tests.sh integration` to enable AddressSanitizer for
the client. Otherwise, the runner follows the sanitizer flags in the xquic
build cache. BoringSSL is built without sanitizer instrumentation. CTest uses
the process exit status, so sanitizer errors during teardown also fail the
test.

The [transport clients and runner](transport) test forwarding between WS/WSS
and native QUIC. See [validation](../../docs/Build.md#tests) for the command.
