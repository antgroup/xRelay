# xRelay

> **Development branch (P2).** Native QUIC uses `moqt-22` for SETUP and independent request streams. Requests currently return `NOT_SUPPORTED`. Native object forwarding and the QUIC ↔ WebSocket demo are unavailable on this branch. WebTransport and WS/WSS still use draft-14. The draft-14 examples below apply to `main`.

English | [简体中文](README.zh-CN.md)

[![Platform: Linux](https://img.shields.io/badge/platform-Linux-blue)](docs/Build.md)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

xRelay is a [Media over QUIC](https://datatracker.ietf.org/doc/html/draft-ietf-moq-transport-14) relay. A publisher can send a video track over native QUIC and a subscriber can receive that same track through xRelay’s WebSocket adapter. [Try the live QUIC ↔ WebSocket data track demo](docs/GettingStarted.md#live-data-track-demo)

Built with C++17 and [xquic](https://github.com/alibaba/xquic), xRelay accepts native QUIC, WebTransport and WS/WSS connections.

**[Verify your first publish/subscribe exchange on Linux](docs/GettingStarted.md)** · [Start a relay with Docker](docs/build-with-docker.md) · [Check client compatibility](docs/GettingStarted.md#client-access-and-protocol-versions)

## Features

- **Publish and subscribe.** Publish audio, video or data on a named track. xRelay forwards objects to clients subscribed to that track.
- **Discover and fetch.** Follow a namespace prefix to discover existing and newly published tracks. Use Fetch to request a range of objects from a connected publisher.
- **Exchange application messages.** Alongside media, the xRelay BIDI extension supports unicast and broadcast between clients that have opened the same named channel in a room.

xRelay implements a subset of MoQ Transport draft-14. Over native QUIC, interoperability tests cover control messages with Cloudflare’s `moq-rs`, `aiomoqt` and Meta’s `moxygen`, and object forwarding with the OpenMOQ test suite.

## Architecture

Transport workers decode MoQ control messages and media objects. QService delivers these events to the application Reactor, where xRelay matches publications with subscribers and forwards objects to downstream sessions.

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

xRelay is released under the [MIT License](LICENSE). See the [dependency inventory](docs/Dependencies.md) for third-party licenses.
