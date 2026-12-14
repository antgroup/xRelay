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

Standalone, Relative Joining and Absolute Joining Fetch use a publisher connected to the same relay. xRelay does not cache objects.

When responding to a relay-initiated Fetch, use the relay's original request
ID. Only the endpoint that initiated a Fetch can cancel it.

For a specific track, wait for publication to succeed before subscribing. A
namespace subscription can be established first and receive later local
publications. For a track with no known publisher, the relay tries publishers
that announced the exact namespace, or falls back to matching prefixes if
there is no exact match. A subscription is rejected if all selected publishers
fail. A Fetch requires a known track publisher.

## Client access and protocol versions

The first release (`0.1.0`) negotiates [MOQT draft-14](https://datatracker.ietf.org/doc/html/draft-ietf-moq-transport-14)
on all three access paths. The client must offer `0xff00000e` in `CLIENT_SETUP`.
The relay ignores unrecognized SETUP parameters.

xRelay implements a subset of draft-14.
Known gaps include `TRACK_STATUS`, authorization tokens, request-credit
enforcement, and per-subscriber object filtering by location.

The table uses the sample UDP port and WebSocket path, with TCP port `8801` as an opt-in example.

| Access path | Endpoint and startup configuration | Recommended test client and verified scope |
| --- | --- | --- |
| Native QUIC | `moqt://<host>:8800` over UDP, ALPN `moq-00`. Set `QServer.listenAddress` and `QServer.listenPort`, or use `--ip` and `--port`. | Start with the bundled draft-14 `stress_pubsub_client`. The smoke test checks sequence numbers and exact payloads for audio, video and Data objects. The raw QUIC interoperability suite also covers control messages with pinned draft-14 builds of Cloudflare `moq-rs`, `aiomoqt` and Meta `moxygen`, plus object forwarding with the OpenMOQ test runner. |
| WebTransport | `https://<host>:8800/moq` with HTTP/3 extended CONNECT over `h3`. Shares the UDP listener and TLS configuration with native QUIC. `/moq` is the path used by the smoke client. | The bundled draft-14 `stress_pubsub_client -w` checks streamed objects and a datagram. Chrome 157 was also verified for CONNECT, MoQ draft-14 SETUP, and session close. |
| WS/WSS | Enable the listener with `--wsPort 8801` for `wss://127.0.0.1:8801/ws`. Set `WebSocket.tls = false` to use `ws://` in local tests. | Use the bundled draft-14 [JavaScript test client](../tests/integration/transport/WebSocketMoqClient.js) with Node.js 22 in the integration runner. Both directions between native QUIC and each of WS and WSS have been tested for media, datagrams, Namespace, Fetch and BIDI. |

WS and WSS require the `xlink-moq14-wss-v1` WebSocket subprotocol. This
xRelay adapter carries one binary envelope per WebSocket message. It uses
logical stream IDs for control and object data, with explicit FIN and reset
messages. MoQ datagrams are carried as binary messages over the same reliable
TCP connection. Complete MOQT SETUP before sending objects or datagrams. A
client must implement this mapping to use WS/WSS. See the [wire codec](../src/quic_server/websocket/WebSocketCodec.cpp).

Draft-14 preserves the existing relay's protocol baseline and has repeatable
interop tests against independent implementations. The external targets for
this release are the draft-14 client builds pinned in the
[interop configuration](../tests/interop/docker-compose.yml). For later drafts,
the plan is to select a version shared by the target clients, verify setup,
publish/subscribe and object forwarding for each advertised transport, and
list the supported drafts, client builds and transports in the release notes.
Clients that offer only newer drafts cannot complete MOQT SETUP with `0.1.0`.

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
| QServer | listenAddress / listenPort | Shared UDP address and port for native QUIC and WebTransport |
| QServer | certFile / certKey | TLS certificate and private key paths |
| WebSocket | listenAddress / listenPort / path | TCP listen address, port and upgrade path. Port `0` disables WS/WSS. The sample binds to `127.0.0.1` and uses path `/ws`. |
| WebSocket | tls | `true` (the sample default) selects WSS using `QServer.certFile` and `QServer.certKey`. `false` selects plain WS. |
| WebSocket | allowedOrigins | Exact list of allowed HTTP Origins. An empty list allows any Origin. |
| Relay | relayId | Local log identifier |
| Relay | logDir / logKeepTime / logMaxCount | Local log directory and retention policy |
| Relay | logRelayLevel / logXquicLevel | Log levels |
| Relay | maxConnections / maxSessionResources | Connection limit / state-entry limit per Session; both default to 256 |

Set listener addresses explicitly for deployment and restrict network access to
trusted clients. Set `WebSocket.allowedOrigins` to the exact trusted origins when
enabling browser access. Configuration and TLS files are read at startup. Restart
the relay after replacing the certificate and key.

For containers, see the [Docker guide](build-with-docker.md). For unit tests and ASan commands, see [Linux build and tests](Build.md#tests).
