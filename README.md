# xRelay

English | [简体中文](README.zh-CN.md)

[![Platform: Linux](https://img.shields.io/badge/platform-Linux-blue)](docs/Build.md)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

xRelay is a [Media over QUIC](https://datatracker.ietf.org/doc/html/draft-ietf-moq-transport-14) relay. Built with C++17 and [xquic](https://github.com/alibaba/xquic), it supports native QUIC, WebTransport and WebSocket (WS/WSS) connections.

Publishers and subscribers can use different transports for the same audio, video or data track. In the [live data track demo](docs/GettingStarted.md#live-data-track-demo), a native QUIC client and a WebSocket client subscribe to each other’s tracks and exchange timestamped messages every second.

**[Verify your first publish/subscribe exchange on Linux](docs/GettingStarted.md)** · [Start a relay with Docker](docs/build-with-docker.md) · [Check client compatibility](docs/GettingStarted.md#client-access-and-protocol-versions)

## Features

- **Publish and subscribe.** Publish audio, video or data on a named track. xRelay forwards objects to clients subscribed to that track.
- **Track discovery.** Clients can subscribe to a namespace prefix to discover existing and newly published tracks.
- **Object fetching.** Clients can request a range of objects from a connected publisher using MoQ Fetch.
- **Bidirectional messaging.** The xRelay BIDI extension supports unicast and broadcast between clients that have opened the same named channel in a room.

xRelay implements a subset of MoQ Transport draft-14. Interoperability tests verify control messages with Cloudflare’s `moq-rs`, `aiomoqt` and Meta’s `moxygen`, and object forwarding with the OpenMOQ test suite. All interoperability tests run over native QUIC.

## Architecture

xRelay separates transport I/O from MoQ routing.

- **QServer and WebSocketServer.** QServer manages native QUIC and WebTransport connections, while WebSocketServer manages WS/WSS connections. Each transport worker handles network I/O for its assigned connections.
- **QService.** QService dispatches incoming events to MoQ sessions on the application reactor and queues outgoing data on the corresponding transport workers.
- **MoQ layer.** This layer manages MoQ sessions, matches subscriptions to published tracks by namespace and track name, and forwards objects to downstream sessions.

![xRelay architecture showing how signaling and media move between transport workers and the MoQ relay](docs/xrelay-architecture.drawio.png)

## Roadmap

- **MoQ Transport draft-22.** Upgrade the protocol and verify session setup, publish/subscribe, and object forwarding with independent MoQ clients.
- **Ready-to-run container images.** Publish versioned xRelay runtime images to GitHub Container Registry (GHCR) so users can start xRelay directly with Docker.
- **Performance benchmarks.** Publish reproducible benchmarks for object forwarding throughput and resource usage as the number of subscribers grows.
- **Large-scale relay networking.** Discover source relays through a shared control plane and forward MoQ objects between xRelay nodes.

## Documentation

- [Configuration and deployment](docs/GettingStarted.md#configuration-and-deployment) — listeners, TLS and access controls. Deploy behind a trusted network boundary because xRelay accepts clients without authentication.
- [Interoperability tests](tests/interop/README.md) — control messages and object forwarding with independent MoQ implementations.
- [Transport threads](docs/TransportThreads.md) — connection ownership, queues and dispatch.

## Contributing

See the [contribution guide](CONTRIBUTING.md) for development and testing, and the [security policy](SECURITY.md) to report a vulnerability privately.

## License

xRelay is released under the [MIT License](LICENSE). Third-party components listed in the [dependency inventory](docs/Dependencies.md) retain their own licenses.
