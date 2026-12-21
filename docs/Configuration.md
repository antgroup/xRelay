# Configuration and deployment

Clients connect directly and complete MoQ SETUP without a ticket. xRelay provides no client authentication or relay cascading. Namespaces, track names and BIDI member names are routing labels. Restrict network access to trusted clients.

## Command-line options

Start `./relay` from `build/`. Command-line settings override the configuration file.

`relay` accepts `--config <file>`, `--ip <udp-listen-address>`, `--port <udp-port>`,
`--wsPort <tcp-port>` and `--relayId <local-log-identifier>`. Relative certificate
and log paths are resolved against the process working directory.
The `--port` and `--wsPort` overrides accept integers in `0..65535`. Set a port
to `0` to disable its listener. Missing, malformed or out-of-range values
are rejected with exit code `2`.

## Configuration file

Start with the [sample configuration](../etc/relay_example.cfg).

| Section | Setting | Purpose |
| --- | --- | --- |
| Relay | id | Local log identifier |
| Relay | maxConnections / maxSessionResources | Connection limit / state-entry limit per Session. Both default to 256 |
| Transport | certFile / certKey | TLS certificate and private key paths |
| Transport.Quic | listenAddress / listenPort | Shared UDP address and port for native QUIC and WebTransport |
| Transport.Quic | threads | QUIC workers. Set 0 for automatic selection, up to 16. |
| Log | dir / keepDays / maxFiles | Log directory, retention in days (≥ 0) and file limit (≥ 1). Setting `keepDays = 0` disables age-based cleanup. The file limit still applies. |
| Log | relayLevel / xquicLevel | Relay accepts levels 0–6 and xquic accepts 1–5. |

Unknown settings, incorrect types and out-of-range values stop startup. The error identifies the setting and line number. After startup, check the summary for the effective `Relay.id`, listener addresses and thread counts after command-line overrides.

## WebSocket settings

The [WebSocket fallback guide](WebSocket.md) shows how to enable the listener and test it with a native QUIC client.

| Section | Setting | Purpose |
| --- | --- | --- |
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

Enter byte limits as integer byte counts. For example, 1 MiB is `1048576`.

## Deployment and upgrades

When upgrading, copy your settings into the new example. The relay requires `Relay`, `Transport` and `Transport.Quic`. Configurations using the old top-level `QServer` section will fail to start. `Transport.WebSocket` and `Log` are optional.

Set listener addresses explicitly for deployment and restrict network access to
trusted clients. Set `Transport.WebSocket.allowedOrigins` to the exact trusted origins when
enabling browser access. Configuration and TLS files are read at startup. Restart
the relay after replacing the certificate and key.

For containers, see the [Docker guide](build-with-docker.md). For unit tests and ASan commands, see [Linux build and tests](Build.md#tests).
