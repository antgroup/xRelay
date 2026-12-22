# Getting started with xRelay

English | [简体中文](GettingStarted.zh-CN.md)

Start xRelay on Linux and use the bundled clients to verify delivery of audio, video and data tracks. Run the commands from a Git checkout so the build can fetch the pinned submodules.

## Build, start and verify

Build from a Git checkout on Linux with a C++17 compiler. The test commands
require CMake and CTest 3.21 or later. On Ubuntu or Debian, install the
development packages with:

```bash
sudo apt-get install build-essential cmake git perl patch openssl python3 iproute2
```

Clone the repository and enter its root directory.

```bash
git clone https://github.com/antgroup/xRelay.git
cd xRelay
```

From the repository root, build xRelay, create a local test certificate and
start native QUIC and WebTransport on `127.0.0.1:8800`. The sample disables WS/WSS.

```bash
./build.sh
./scripts/make_cert.sh
cd build
./relay --config ../etc/relay_example.cfg
```

`scripts/make_cert.sh` creates a short-lived self-signed certificate for local testing and
reuses an existing certificate and key. In a second terminal at the repository
root, verify publish and subscribe over both transports.

```bash
RELAY_INTEGRATION_SERVER_PORT=8800 ./run_tests.sh integration
```


The integration tests write logs to `build_test_result/integration`. When finished, press Ctrl+C in the relay terminal to stop the server.

## Live data track demo

Each client publishes a data track and follows its peer’s track. Every second, the native QUIC client sends a UTC timestamp and `this is quic client` on `demo/quic/data`. The WebSocket client sends a UTC timestamp and `this is ws client` on `demo/ws/data`. Use the Linux build from the steps above and Node.js 22.

Stop the relay from the previous step and restart it with WSS enabled from the same `build/` directory:

```bash
../scripts/make_cert.sh
./relay --config ../etc/relay_example.cfg --wsPort 8801
```

Open two client terminals in the repository root. Start them in either order. In one terminal, run the QUIC client:

```bash
node examples/data-track.js quic
```

In the other terminal, run the WSS client and trust the local test certificate:

```bash
NODE_EXTRA_CA_CERTS="$PWD/cert/certificate.pem" node examples/data-track.js ws
```

Once both peers connect, each terminal prints its own `sent` and the other peer’s `received` messages. Match objects across the two terminals by group, timestamp and text. Press Ctrl+C in each terminal to stop.

## Verify forwarding between QUIC and WebSocket

Build xRelay on Linux as described above and install Node.js 22 with `node` on your path. Run the following command from the repository root. The runner starts its own local relay instances and generates a temporary certificate, so you can keep the sample WS/WSS listener disabled.

```bash
python3 tests/integration/transport/RunTransportIntegration.py
```

The runner checks QUIC → WS, WS → QUIC, QUIC → WSS and WSS → QUIC. Each successful direction prints `PASS`. The final `result.json` is in the report directory printed by the runner.

## Command-line options and subscription order

`relay` accepts `--config <file>`, `--ip <udp-listen-address>`, `--port <udp-port>`,
`--wsPort <tcp-port>` and `--relayId <local-log-identifier>`. Relative certificate
and log paths are resolved against the process working directory.
The `--port` and `--wsPort` overrides accept integers in `0..65535`; `0`
disables the respective listener. Missing, malformed or out-of-range values
are rejected with exit code `2`.

FETCH reads objects from a connected publisher in ascending or descending group order. xRelay does not cache objects.

When responding to a relay-initiated Fetch, use the relay's original request
ID. Only the endpoint that initiated a Fetch can cancel it.

For a specific track, wait for publication to succeed before subscribing. Use
`SUBSCRIBE_TRACKS` to follow a prefix before its tracks are published. For a track with no known publisher, the relay tries publishers
that announced the exact namespace, or falls back to matching prefixes if
there is no exact match. By default the relay rejects the subscription when
no publisher is available. Set `RENDEZVOUS_TIMEOUT` in milliseconds to wait
for a publisher. The relay caps the wait at 10 seconds and returns `TIMEOUT`
if no publisher accepts.

## Draft-22 loopback test

Build with `BUILD_TESTING=ON` and run the following commands from the repository root.

```sh
cmake --build build --target relay_lifecycle_tests
ctest --test-dir build -R 'NativeQuicTest|NativeSetupAndIndependentRequestsOverQuic' --output-on-failure --no-tests=error
```

The tests start a local relay and two native QUIC clients using ALPN `moqt-22`. They cover PUBLISH and SUBSCRIBE, pause and resume, alias rewriting, object properties, datagrams and PUBLISH_DONE.

- SUBSCRIBE_NAMESPACE reports namespace suffixes. SUBSCRIBE_TRACKS delivers matching tracks on separate PUBLISH streams. When there is no local publisher, the relay routes SUBSCRIBE to namespace owners, preferring exact matches.
- TRACK_STATUS reports locally known tracks. FETCH forwards the requested group order to a connected publisher. The tests cover data arriving before FETCH_OK, cancellation and upstream errors.

## Client access and protocol versions

All three paths use [MOQT draft-22](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html). Each peer sends SETUP on its own unidirectional control stream. Each request uses a separate bidirectional stream. A session supports one direct subscription per track.

- `SUBSCRIBE` supports all six location filter types, including relative starts, inclusive ranges and Next Object. Each subscriber filters live objects independently. A lower start does not replay earlier objects.
- A subscription `REQUEST_UPDATE` can change forwarding, subscriber priority and the location filter together. The relay records priority without guaranteeing a scheduling order. Changes apply at object boundaries.
- The relay sends `REQUEST_UPDATE` with `FORWARD=0` when no established subscriber needs live objects. It keeps the publication open and sends `FORWARD=1` when demand resumes.
- A standalone `FETCH` goes to one publisher. The relay prefers the current track publisher, then a publisher that announced the exact namespace, then one that announced the longest matching prefix. It considers all prefixes announced by each active session. A `FETCH` does not start a live subscription. A `REQUEST_UPDATE` can change `SUBSCRIBER_PRIORITY` on the same FETCH stream.
- Use `TRACK_NAMESPACE_PREFIX` in a `REQUEST_UPDATE` to move a `SUBSCRIBE_NAMESPACE` or `SUBSCRIBE_TRACKS` request. The relay reports existing matches under the new prefix and keeps established track subscriptions open. Overlap with another request of the same type in the session ends the updated request with `PREFIX_OVERLAP`.
- If a publisher is replaced while a `SUBSCRIBE_TRACKS` client is still deciding whether to accept a `PUBLISH`, xRelay cancels the old request and sends a new `PUBLISH` for the matching track. A late response cannot trigger other `PUBLISH` messages.
- The relay passes `NEW_GROUP_REQUEST` upstream when subscribing. On an established track, it forwards new requests only when the publisher advertises `DYNAMIC_GROUPS=1` and suppresses redundant requests.
- xRelay advertises a limit of 64 filter ranges. Subscriptions and FETCH can filter by subgroup, object ID, publisher priority and numeric object properties. `SUBSCRIBE_TRACKS` can filter by numeric track properties.
- Set `INCLUDE_PROPERTIES=0` on SUBSCRIBE, TRACK_STATUS, FETCH or SUBSCRIBE_TRACKS to omit track properties in the response or matching PUBLISH messages. Property filters still apply.
- To request historical objects alongside live delivery, include `FILL_PARAMETERS` in a subscription or its update. Each fill uses the triggering request ID and ends at or before the largest known object. The stream count in `PUBLISH_DONE` includes both live subgroup streams and fill streams opened for the subscription. The publisher must be online. Fill waits up to 10 seconds by default. With `FILL_TIMEOUT=0`, the relay reports a timed-out gap for a known unavailable range without waiting upstream. A timeout resets only the fetch stream if an object is incomplete or the remaining gap cannot be encoded within the last group. Live delivery continues.
- Object delivery deadlines apply when sending headers, payloads and datagrams. The subgroup timer starts at FIN. On expiry, xRelay asks xquic to reset any remaining stream. For native QUIC and WebTransport, xquic rejects the reset if all data is already acknowledged. The stream close callback can arrive later.
- A control-stream GOAWAY drains the session. Clients reconnect and recreate requests. A request-stream GOAWAY affects just that request. A nonzero timeout lets the sender reset that stream with `GOING_AWAY` on expiry.
- xRelay reissues its own SUBSCRIBE and PUBLISH on the same session after the old stream closes. It retries a FETCH before forwarding its first object. Once delivery starts, it passes the hint downstream for standalone FETCH and lets an in-progress Fill finish or time out.
- Sessions still allow anonymous access. xRelay handles token framing and aliases with a 16 KiB cache per session. It does not verify identities or enforce access rules.

The table uses the sample UDP port and WebSocket path, with TCP port `8801` as an opt-in example.

| Access path | Endpoint and startup configuration | Recommended test client and verified scope |
| --- | --- | --- |
| Native QUIC | `moqt://<host>:8800` over UDP, ALPN `moqt-22`. Set `Transport.Quic.listenAddress` and `Transport.Quic.listenPort`, or use `--ip` and `--port`. | Use `stress_pubsub_client` to verify sequence numbers and payloads for audio, video and data objects. |
| WebTransport | `https://<host>:8800/moq` with HTTP/3 extended CONNECT over `h3`. Shares the UDP listener and TLS configuration with native QUIC. `/moq` is the path used by the smoke client. | Offer `"moqt-22"` in `WT-Available-Protocols` during CONNECT. Run `stress_pubsub_client -w` to check streams and datagrams. |
| WS/WSS | Enable the listener with `--wsPort 8801` for `wss://127.0.0.1:8801/ws`. Set `Transport.WebSocket.tls = false` to use `ws://` in local tests. | Use the bundled [JavaScript test client](../tests/integration/transport/WebSocketMoqClient.js) with Node.js 22 in the integration runner. Both directions between native QUIC and each of WS and WSS have been tested for media, datagrams, Namespace, Fetch and BIDI. |

WS and WSS require the `xlink-moq22-wss-v1` WebSocket subprotocol. This
xRelay adapter carries one binary envelope per WebSocket message. It uses
logical stream IDs for control and object data, with explicit FIN and reset
messages. MoQ datagrams are carried as binary messages over the same reliable
TCP connection. Complete MOQT SETUP before sending objects or datagrams. A
client must implement this mapping to use WS/WSS. See the [wire codec](../src/transport/websocket/WebSocketCodec.cpp).

Run the [aiomoqt interop tests](../tests/interop/README.md) over native QUIC and WebTransport.

## BIDI message routing

Broadcast and unicast stay within the same room and named channel.
Recipients must open that channel before receiving data.
The first accepted channel sets the member name for the connection.
A BIDI Namespace has at least two segments. The last identifies the member,
and the preceding segments form the room path, for example `room/alice` or
`tenant/app/room/alice`.

## Configuration and deployment

Clients connect directly and complete MoQ SETUP without a ticket. xRelay provides no client authentication or relay cascading. Namespaces, track names and BIDI member names are routing labels. Restrict network access to trusted clients.

Example: [etc/relay_example.cfg](../etc/relay_example.cfg).

| Section | Setting | Purpose |
| --- | --- | --- |
| Relay | id | Local log identifier |
| Relay | maxConnections / maxSessionResources | Connection limit / state-entry limit per Session; both default to 256 |
| Transport | certFile / certKey | TLS certificate and private key paths |
| Transport.Quic | listenAddress / listenPort | Shared UDP address and port for native QUIC and WebTransport |
| Transport.Quic | threads | QUIC workers. Set 0 for automatic selection, up to 16. |
| Transport.WebSocket | listenAddress / listenPort / path | TCP listen address, port and upgrade path. Port `0` disables WS/WSS. The default bind address is `127.0.0.1` and the default path is `/ws`. |
| Transport.WebSocket | tls | `true` (the sample default) selects WSS using `Transport.certFile` and `Transport.certKey`. `false` selects plain WS. |
| Transport.WebSocket | allowedOrigins | Exact list of allowed HTTP Origins. An empty list allows any Origin. |
| Transport.WebSocket | threads | WS/WSS threads. Set 0 for automatic selection, up to 32. |
| Transport.WebSocket | maxConnections | WS/WSS connection limit, default 1023. The global Relay limit also applies. |
| Transport.WebSocket | maxMessageBytes | Maximum size of one complete WebSocket message, including the envelope. Default 1 MiB, minimum 10 bytes. |
| Transport.WebSocket | maxPendingBytes | Pending bytes per connection, counted separately for send and receive. Default 2 MiB. Must be at least `maxMessageBytes`. |
| Transport.WebSocket | maxPendingMessages | Pending messages per connection in each direction, including empty messages. Default 128, minimum 2. |
| Transport.WebSocket | maxStreams | Maximum concurrent streams per connection, counting locally and remotely opened streams together. Default 256, minimum 1. |
| Transport.WebSocket | maxStreamPendingBytes | Pending bytes per stream in each direction. Default 256 KiB, minimum 1 byte. |
| Transport.WebSocket | timeoutSecs | Timeout for the handshake, an incomplete incoming message or a stalled write. Default 30 seconds, range 1–3600. |
| Log | dir / keepDays / maxFiles | Log directory, retention in days (≥ 0) and file limit (≥ 1). Setting `keepDays = 0` disables age-based cleanup. The file limit still applies. |
| Log | relayLevel / xquicLevel | Relay accepts levels 0–6 and xquic accepts 1–5. |

Enter byte limits as integer byte counts. For example, 1 MiB is `1048576`.

Unknown settings, incorrect types and out-of-range values stop startup. The error identifies the setting and line number. After startup, check the summary for the effective `Relay.id`, listener addresses and thread counts after command-line overrides.

When upgrading, copy your settings into the new example. The relay requires `Relay`, `Transport` and `Transport.Quic`. Configurations using the old top-level `QServer` section will fail to start. `Transport.WebSocket` and `Log` are optional.

Set listener addresses explicitly for deployment and restrict network access to
trusted clients. Set `Transport.WebSocket.allowedOrigins` to the exact trusted origins when
enabling browser access. Configuration and TLS files are read at startup. Restart
the relay after replacing the certificate and key.

For containers, see the [Docker guide](build-with-docker.md). For unit tests and ASan commands, see [Linux build and tests](Build.md#tests).
