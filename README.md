# xRelay

English | [简体中文](README.zh-CN.md)

[![Platform: Linux](https://img.shields.io/badge/platform-Linux-blue)](docs/Build.md)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

xRelay is a [Media over QUIC](https://datatracker.ietf.org/doc/html/draft-ietf-moq-transport-22) relay. Built with C++17 and [xquic](https://github.com/alibaba/xquic), it supports native QUIC, WebTransport and WebSocket (WS/WSS) connections.

## Quick start

Follow the [Getting Started guide](docs/GettingStarted.md) to install dependencies, build and run xRelay on Linux, and complete your first publish/subscribe exchange with two native QUIC clients.

## Features

- **Publish and subscribe.** Publishers send audio, video or data on a named track. xRelay forwards objects to clients subscribed to that track.
- **Track discovery.** Clients can subscribe to a namespace prefix to discover both existing tracks and those published later.
- **Object fetching.** Clients can request a range of objects from a connected publisher using MoQ Fetch.
- **Bidirectional messaging.** The xRelay BIDI extension supports unicast and broadcast between clients that have opened the same named channel in a room.

xRelay implements a subset of MoQ Transport draft-22. [Interoperability tests](tests/interop/README.md) use `aiomoqt` to verify session setup, namespace discovery, publish/subscribe and object delivery over native QUIC and WebTransport. Over native QUIC, xRelay also tests interoperability with `moq-go`, OpenMOQ’s `moqx` and Meta’s `moxygen`. Separate integration tests cover the xRelay WebSocket adapter for WS/WSS.

## Interoperability

See the [draft-22 matrix](docs/Interoperability.md) for results by client and transport, known limitations and instructions for running the matrix locally.

## Architecture

xRelay separates network I/O from MoQ routing. Transport workers send and receive data, decode MoQ control messages and media objects, and pass the resulting events to the application reactor via Transport. There, the MoQ layer maintains the list of subscribers for each track and forwards media objects to the corresponding downstream sessions.

- **QuicServer and WebSocketServer.** QuicServer manages native QUIC and WebTransport connections, while WebSocketServer manages WS/WSS connections.
- **Transport.** Transport dispatches incoming events to MoQ sessions on the application reactor and queues outgoing data on the corresponding transport workers.
- **MoQ layer.** This layer manages MoQ sessions and matches subscriptions to published tracks by namespace and track name.

![xRelay architecture showing how signaling and media move between transport workers and the MoQ relay](docs/xrelay-architecture.drawio.png)

## Roadmap

- **Container images.** Publish versioned xRelay images to GitHub Container Registry (GHCR) so users can start xRelay directly with Docker.
- **Performance benchmarks.** Publish reproducible benchmarks that measure object forwarding throughput and resource usage at different subscriber counts.
- **Large-scale relay networking.** Discover source relays through a shared control plane and forward MoQ objects between xRelay nodes.

## Documentation

**Protocol and transports**

- [Review supported MoQ features and limitations](docs/Protocol.md)
- [Use WebSocket when native QUIC and WebTransport are unavailable](docs/WebSocket.md)

**Deployment**

- [Configure listening addresses and TLS](docs/Configuration.md)
- [Build and run xRelay with Docker](docs/build-with-docker.md)

**Testing**

- [Verify object forwarding with the bundled test client](tests/integration/README.md)
- [Test interoperability with other MoQ implementations](tests/interop/README.md)

**Development**

- [Build xRelay and run tests on Linux](docs/Build.md)
- [Learn how transport threads dispatch events to the application reactor](docs/TransportThreads.md)

## Contributing

See the [contribution guide](CONTRIBUTING.md) for development and testing, and the [security policy](SECURITY.md) to report a vulnerability privately.

## License

xRelay is released under the [MIT License](LICENSE). Third-party components listed in the [dependency inventory](docs/Dependencies.md) retain their own licenses.
