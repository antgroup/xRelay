# WebSocket fallback

When a client cannot use native QUIC or WebTransport, it can connect to xRelay over WebSocket (WS/WSS).
xRelay does not switch transports automatically. The client must select a WebSocket endpoint and
implement [xRelay’s subprotocol](#client-requirements) for carrying MoQ streams and datagrams.

## Live data track demo

A native QUIC client and a secure WebSocket (WSS) client exchange timestamped messages through xRelay
once a second. Each client publishes a data track and subscribes to tracks under the other client’s namespace prefix.

### Prerequisites

- [Build xRelay on Linux](Build.md) with `./build.sh`. This also builds the native QUIC helper used by the
  [example clients](../examples/data-track.js).
- Install Node.js. The example uses the built-in `WebSocket` API when available and loads `undici` otherwise.
  On Ubuntu 24.04, run `sudo apt-get install nodejs node-undici` (omit `sudo` as root).
- Make sure UDP port `8800` and TCP port `8801` are available. If the relay from the quick start is still running, stop it first.

Open three terminals on the same machine, each at the repository root.

### Start the relay

In **terminal 1**, create or reuse a local test certificate and start xRelay. The
[sample configuration](../etc/relay_example.cfg) enables native QUIC on UDP port `8800`.
Adding `--wsPort 8801` enables WSS on TCP port `8801` for this run.

```bash
./scripts/make_cert.sh
cd build
./relay --config ../etc/relay_example.cfg --wsPort 8801
```

Leave the relay running. You can start the clients in either order.

### Start the QUIC client

In **terminal 2**, connect to `127.0.0.1:8800` and publish `demo/quic/data`.

```bash
node examples/data-track.js quic
```

### Start the WSS client

In **terminal 3**, connect to `wss://127.0.0.1:8801/ws` and publish `demo/ws/data`.
The `ws` argument selects the WebSocket client, which uses WSS by default.
`NODE_EXTRA_CA_CERTS` tells Node.js to trust the relay’s local test certificate.

```bash
NODE_EXTRA_CA_CERTS="$PWD/cert/certificate.pem" node examples/data-track.js ws
```

### Observe the messages

Once both clients are running, match a `sent` line in each terminal with the corresponding `received`
line in the other. The group number, object ID, UTC timestamp and text should match in both directions.

**QUIC client (terminal 2)**

```text
received group=1 object=0 "2026-12-22T03:19:47.174Z this is ws client"
sent group=2 object=0 "2026-12-22T03:19:47.813Z this is quic client"
```

**WSS client (terminal 3)**

```text
sent group=1 object=0 "2026-12-22T03:19:47.174Z this is ws client"
received group=2 object=0 "2026-12-22T03:19:47.813Z this is quic client"
```

Each client numbers its own groups. A client that connects later may miss the first messages.
Press Ctrl+C in each client terminal, then in terminal 1 to stop the relay.

## Connecting your own client

### WebSocket endpoint

Choose a URL that matches the relay’s [WebSocket settings](Configuration.md#websocket-settings).
Use the relay’s hostname, TCP port and upgrade path. Port `0` disables the listener.

With `tls = true` (the default), use `wss://` and make sure the client trusts the relay’s certificate.
To test plain WS locally, set `tls = false` in `Transport.WebSocket` and restart the relay with
`--wsPort 8801`. Pass the `ws://` URL explicitly when starting the example client from the repository root.

```bash
node examples/data-track.js ws ws://127.0.0.1:8801/ws
```

For browser clients, check that the page’s origin is allowed by `Transport.WebSocket.allowedOrigins`.
See [Deployment considerations](Configuration.md#deployment-considerations) for network access restrictions.

### Client requirements

1. Request the `xlink-moq22-wss-v1` subprotocol during the WebSocket handshake and verify that the relay selects it.
2. Use binary WebSocket messages to carry MoQ streams and datagrams.
3. Exchange `SETUP` messages as described in [MoQ session setup](Protocol.md#session-setup) before publishing or subscribing.

Each binary WebSocket message carries one envelope. Logical stream IDs distinguish control, request and
data streams on the same connection.

- `STREAM` carries bytes for a logical stream. `STREAM_FIN` ends the sender’s side of the stream and
  can carry the last bytes or an empty payload.
- `RESET` identifies the stream to reset and carries a reason code.
- `DATAGRAM` carries a MoQ datagram over the same reliable TCP connection as the streams.
- `PING` carries a timestamp that the peer echoes in `PONG`.

See the [JavaScript test client](../tests/integration/transport/WebSocketMoqClient.js) and
[WebSocket codec](../src/transport/websocket/WebSocketCodec.cpp) for the encoding details.

## Verify forwarding between QUIC and WebSocket

This optional integration test checks forwarding in both directions for QUIC ↔ WS and QUIC ↔ WSS.
It covers media, datagrams, namespace discovery, Fetch and BIDI. The runner starts its own relays
and generates a temporary certificate, so you can run it independently of the demo.

After [building xRelay on Linux](Build.md), run the following command from the repository root
with Node.js 22, Python 3 and OpenSSL installed.

```bash
python3 tests/integration/transport/RunTransportIntegration.py
```

The runner prints the report directory and a result for each of the four directions. It also checks
that the relays shut down cleanly. A successful run exits with code `0` and sets the top-level
`status` in the report directory’s `result.json` to `"PASS"`.
