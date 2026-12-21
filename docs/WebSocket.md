# WebSocket fallback

Use xRelay’s WebSocket adapter when a client cannot connect over native QUIC or WebTransport. The [sample configuration](../etc/relay_example.cfg) disables WS/WSS by default. Enable the listener on the relay and select a WebSocket endpoint in the client. Switching transports is not automatic.

## Live data track demo

A native QUIC client and a WSS client each publish a data track and subscribe to the other’s track. Every second, the QUIC client sends a UTC timestamp and `this is quic client` on `demo/quic/data`. The WSS client sends a UTC timestamp and `this is ws client` on `demo/ws/data`.

[Build xRelay on Linux](GettingStarted.md) and install Node.js 22. Stop any relay using UDP port `8800`. Open three terminals at the repository root.

**Terminal 1 — Relay.** Create or reuse the local test certificate and start xRelay with WSS enabled on TCP port `8801`.

```bash
./scripts/make_cert.sh
cd build
./relay --config ../etc/relay_example.cfg --wsPort 8801
```

**Terminal 2 — Native QUIC client.** Connect to `127.0.0.1:8800`.

```bash
node examples/data-track.js quic
```

**Terminal 3 — WSS client.** Trust the local test certificate and connect to `wss://127.0.0.1:8801/ws`.

```bash
NODE_EXTRA_CA_CERTS="$PWD/cert/certificate.pem" node examples/data-track.js ws
```

You can start the clients in either order. Once both connect, compare a `sent` line in one terminal with the corresponding `received` line in the other. The group number, timestamp and text should match in both directions. Press Ctrl+C in each terminal to stop.

## Listener configuration

The `Transport.WebSocket` section of the [sample configuration](../etc/relay_example.cfg) controls the TCP listener. Port `0` disables it. Use `--wsPort 8801` for the demo. Set `tls = false` only for local tests over `ws://`.

xRelay does not authenticate clients. Restrict network access to trusted clients and set `allowedOrigins` for browser access. See [WebSocket settings](Configuration.md#websocket-settings) for all limits and defaults.

## Client requirements

Use the `xlink-moq22-wss-v1` subprotocol and complete [MoQ SETUP](Clients.md#transports-and-protocol-version) before sending objects or datagrams. Clients must implement xRelay’s mapping of MoQ streams and datagrams to WebSocket messages.

Each binary message carries one envelope. Logical stream IDs identify control and object streams, with separate messages for FIN and reset. MoQ datagrams travel as binary messages over the same reliable TCP connection. See the [wire codec](../src/transport/websocket/WebSocketCodec.cpp) and [JavaScript test client](../tests/integration/transport/WebSocketMoqClient.js).

## Verify forwarding between QUIC and WebSocket

After building xRelay on Linux, make sure `node` runs Node.js 22 and run this command from the repository root. The runner starts isolated relays and generates a temporary certificate, so the sample listener can stay disabled.

```bash
python3 tests/integration/transport/RunTransportIntegration.py
```

The runner checks media, datagrams, Namespace, Fetch and BIDI in both directions between native QUIC and each of WS and WSS. Look for `PASS` in all four directions and `result.json` in the report directory printed by the runner.
