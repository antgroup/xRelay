# Configuration and deployment

## Start with the sample configuration

After [building xRelay on Linux](Build.md), run these commands from the repository root to create or
reuse a local test certificate and start the relay with the [sample configuration](../etc/relay_example.cfg).

```bash
./scripts/make_cert.sh
cd build
./relay --config ../etc/relay_example.cfg
```

Check the startup summary. The `[QUIC]` line should show `listen=127.0.0.1:8800` for both native QUIC
and WebTransport. The `[WebSocket] disabled` line confirms that the WS/WSS listener is off.

When you run `./relay` from `build/` without `--config`, it looks for `../etc/relay.cfg`.
To use your own settings, copy `../etc/relay_example.cfg` to `../etc/relay.cfg` and edit the copy.

## Configuration file

The file uses libconfig syntax. The `Relay`, `Transport` and `Transport.Quic` groups are required,
even if the QUIC listener is disabled. `Transport.WebSocket` and `Log` are optional. xRelay rejects
unknown settings, incorrect types and out-of-range values at startup and reports the setting and line number.

xRelay resolves relative paths in `--config`, `Transport.certFile`, `Transport.certKey` and `Log.dir`
from the directory where you start the relay.

The tables show the defaults xRelay uses when you omit a setting. Both listener ports default to
`0`, so the relay can start without accepting connections. The sample explicitly sets the UDP port to `8800`.

### Relay

| Setting | Default | Description |
| --- | --- | --- |
| `id` | `"standalone"` | Relay identifier shown in the startup summary. |
| `maxConnections` | `256` | Maximum concurrent connections across all transports. Minimum `1`. |
| `maxSessionResources` | `256` | Per-session resource limit covering publications, subscriptions, namespace requests, Fetch operations and pending requests. Minimum `1`. |

### Transport

Native QUIC, WebTransport and WSS share the TLS certificate and private key in `Transport`.
Set both paths when enabling any of these transports.

| Setting | Default | Description |
| --- | --- | --- |
| `certFile` | `""` | TLS certificate file. The sample uses `../cert/certificate.pem`. |
| `certKey` | `""` | Matching private key file. The sample uses `../cert/certificate.key`. |

### QUIC and WebTransport

`Transport.Quic` controls the shared UDP listener for native QUIC and WebTransport.

| Setting | Default | Description |
| --- | --- | --- |
| `listenAddress` | `"127.0.0.1"` | Local IPv4 address to bind. |
| `listenPort` | `0` | UDP port from `1` to `65535`. Set `0` to disable both transports. |
| `threads` | `0` | Number of QUIC workers (`1`–`16`). With `0`, xRelay uses one worker per available CPU, up to 16. |

### WebSocket settings

`Transport.WebSocket` controls a separate TCP listener. See the [WebSocket fallback guide](WebSocket.md)
to enable WSS and exchange messages with a native QUIC client.

| Setting | Default | Description |
| --- | --- | --- |
| `listenAddress` | `"127.0.0.1"` | Local address to bind. |
| `listenPort` | `0` | TCP port from `1` to `65535`. Set `0` to disable WS/WSS. |
| `path` | `"/ws"` | WebSocket upgrade path. Must start with `/`. |
| `tls` | `true` | Use WSS with the certificate and key from `Transport`. Set `false` for plain WS. |
| `allowedOrigins` | `()` | An empty list allows any origin. With a nonempty list, the client must send an `Origin` header that exactly matches an entry. |
| `threads` | `0` | Number of WS/WSS workers (`1`–`32`). With `0`, xRelay uses one worker per available CPU, up to 32. |
| `maxConnections` | `1023` | Maximum concurrent WS/WSS connections, from `1` to `1023`. The global `Relay.maxConnections` limit also applies. |
| `maxMessageBytes` | `1048576` | Maximum bytes per complete message, including the envelope. Minimum `10`. |
| `maxPendingBytes` | `2097152` | Pending bytes per connection in each direction. Must be at least `maxMessageBytes`. |
| `maxPendingMessages` | `128` | Pending messages per connection in each direction, including empty messages. Minimum `2`. |
| `maxStreams` | `256` | Concurrent streams per connection, counting both locally and remotely opened streams. Minimum `1`. |
| `maxStreamPendingBytes` | `262144` | Pending bytes per stream in each direction. Minimum `1`. |
| `timeoutSecs` | `30` | Timeout in seconds for a handshake, incomplete incoming message or stalled write. Range `1`–`3600`. |

Enter byte limits as integers. For example, `1048576` is 1 MiB.

### Logging

The `Log` group controls log output and retention.

| Setting | Default | Description |
| --- | --- | --- |
| `dir` | `"../log"` | Directory for relay and QUIC logs. |
| `keepDays` | `15` | Retention in days (minimum `0`). Setting `0` disables age-based cleanup. The file count limit still applies. |
| `maxFiles` | `35` | Maximum number of relay and QUIC log files to retain in total. Minimum `1`. |
| `relayLevel` | `2` | Relay log level. `0` trace, `1` debug, `2` info, `3` warn, `4` error, `5` critical, `6` off. |
| `xquicLevel` | `5` | xquic engine log level. `1` debug, `2` info, `3` stats, `4` warn, `5` error. The QUIC log file excludes debug messages. |

## Command-line overrides

xRelay validates the configuration file before applying command-line overrides. To try a different
UDP port without editing the file, stop the relay with Ctrl+C and restart it from `build/`.

```bash
./relay --config ../etc/relay_example.cfg --port 9000
```

| Option | Effect |
| --- | --- |
| `--config <file>` | Select the configuration file. The default is `../etc/relay.cfg`. |
| `--ip <address>` | Override `Transport.Quic.listenAddress` for UDP only. |
| `--port <port>` | Override `Transport.Quic.listenPort` for native QUIC and WebTransport. |
| `--wsPort <port>` | Override `Transport.WebSocket.listenPort` for WS/WSS. |
| `--relayId <id>` | Override `Relay.id`. |

Both port options accept integers from `0` to `65535`. A value of `0` disables the corresponding listener.
A missing, malformed or out-of-range port value causes xRelay to exit with code `2`.
Check the startup summary for the effective relay ID, listener addresses and worker counts.

## Deployment considerations

- **Network access.** xRelay does not authenticate clients. Bind each listener to the intended interface
  and restrict network access to trusted clients. For browser access, set `Transport.WebSocket.allowedOrigins`
  to the exact origins you trust, for example `("https://app.example.com")`.
- **TLS certificates.** Set `Transport.certFile` and `Transport.certKey` to the paths of your deployment’s
  TLS certificate and matching private key.
- **Applying changes.** xRelay reads the configuration and TLS files at startup. Restart the relay
  after editing the configuration or replacing the certificate or private key.

For container deployments, see the [Docker guide](build-with-docker.md).
