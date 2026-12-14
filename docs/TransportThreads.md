# Transport threads

xRelay keeps session, namespace and track state on one application reactor.
QUIC connections and WebSocket connections stay on their transport owner threads.
QService commands use connection IDs and copy payloads before enqueueing them.
Application code must not retain transport pointers. Connection and lifecycle
callbacks run on the application reactor. Transport owners query
`QServiceObserver::moqStreamLimit()` synchronously, so the implementation must
read immutable or thread-safe state. A successful asynchronous send confirms
queue admission. Delivery requires confirmation from the peer.

The application Reactor processes connection creation, data, and destruction
in queue order. `MoqRelay::onConnectionCreate` retains a session and returns a
weak reference to its `QConnectionObserver` interface. QService resolves that
reference when dispatching each event, so queued work cannot keep a session
alive. It removes the binding before calling `MoqRelay::onConnectionDestroy`
and releases the connection ID after the callback returns.

`QServer.quicThreads` selects 1–16 QUIC workers. Zero selects the available CPU
count, capped at 16. The shared UDP receiver routes server-issued connection
IDs to their originating engine, including after a peer changes its source port.
For packets without a recognized server-issued ID it hashes the peer address
and port. QUIC and WebTransport share the server workers. Outgoing QUIC
connections use a separate client Reactor.

`WebSocket.listenPort = 0` disables WS/WSS. A positive TCP port enables the
listener. `tls = true` uses the QServer certificate and key. `serviceThreads`
selects 1–32 service threads; zero chooses the available CPU count, capped at 32.
The subprotocol is `xlink-moq22-wss-v1`. The default path is `/moq`. The [sample configuration](../etc/relay_example.cfg)
sets `/ws` and binds to `127.0.0.1` when enabled.
`allowedOrigins` is an exact allowlist; an empty list disables Origin filtering.
xRelay does not authenticate clients.

Each QUIC owner queue and the application queue charges payload bytes plus a
task overhead against a 16 MiB budget. Connection teardown has separately
reserved capacity. WS additionally bounds each connection's pending bytes,
message count and stream buffers. Exhaustion rejects admission or closes the
affected connection; it must not leave truncated application data in service.

Shutdown first joins delayed-task producers, then stops transport intake and
owners, drains destruction callbacks, and finally releases the application
reactor. Keep the service observer alive until `QService::stop()` returns.

The [integration suite](../tests/integration/README.md) validates native QUIC
and WebTransport. Its JavaScript client and native QUIC helper cover payload
delivery between WS/WSS and QUIC in both directions. The suite checks transport
behavior and payload delivery.
