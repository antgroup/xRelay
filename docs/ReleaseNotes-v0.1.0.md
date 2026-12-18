# xRelay v0.1.0

xRelay's first public release provides Media over QUIC object forwarding and
BIDI application message routing. Publishers and subscribers connect to the same
relay instance.

## Features

- Publish, subscribe and forward objects by namespace and track. Namespace
  subscriptions can discover publications as they arrive.
- Use Standalone Fetch, Relative Joining Fetch and Absolute Joining Fetch with
  publishers connected to the same relay instance.
- Exchange bidirectional application messages via the xRelay BIDI extension.
- Connect over native QUIC, WebTransport, or the xRelay WS/WSS adapter.

## Client compatibility

All transports negotiate [MoQ Transport draft-14](https://datatracker.ietf.org/doc/html/draft-ietf-moq-transport-14).
Clients must offer `0xff00000e` in `CLIENT_SETUP`.

xRelay implements a subset of draft-14.
Known gaps include `TRACK_STATUS`, authorization tokens, request-credit
enforcement, and per-subscriber object filtering by location.

| Transport | Client coverage |
| --- | --- |
| Native QUIC | The bundled `stress_pubsub_client` checks object delivery. The pinned `moq-rs`, `aiomoqt` and `moxygen` clients cover control messages, and the OpenMOQ test runner covers object forwarding. |
| WebTransport | The bundled client checks streamed objects and datagrams. Chrome 157 was checked for CONNECT, MoQ SETUP and clean session close. |
| WS/WSS | The bundled Node.js 22 client checks forwarding in both directions between WS/WSS and native QUIC. WebSocket clients must implement the `xlink-moq14-wss-v1` subprotocol. |

See the [draft-14 client access guide](https://github.com/antgroup/xRelay/blob/c02b73491528611f750c34351996bb7c3d439d9e/docs/GettingStarted.md#client-access-and-protocol-versions)
and the [pinned interop client builds](https://github.com/antgroup/xRelay/blob/c02b73491528611f750c34351996bb7c3d439d9e/tests/interop/docker-compose.yml).

## Build and deploy

Build from a Git checkout using the [Linux build guide](Build.md). The
[Docker build guide](build-with-docker.md) covers `linux/amd64`.

This release forwards objects within a single relay and accepts connections
without client authentication. Operators control network access. See the
[security policy](../SECURITY.md) for private vulnerability reports.
