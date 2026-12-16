# Transport threads

xRelay keeps session, namespace and track state on one application reactor.
QUIC connections and WebSocket connections stay on their transport owner threads.
Transport commands use connection IDs and copy payloads before enqueueing them.
Application code must not retain transport pointers. Connection and lifecycle
callbacks run on the application reactor. Transport owners query
`TransportObserver::moqStreamLimit()` synchronously, so the implementation must
read immutable or thread-safe state. A successful asynchronous send confirms
queue admission. Delivery requires confirmation from the peer.

The application Reactor processes connection creation, data, and destruction
in queue order. `Relay::onConnectionCreate` retains a session and returns a
weak reference to its `ConnectionObserver` interface. Transport resolves that
reference when dispatching each event, so queued work cannot keep a session
alive. It removes the binding before calling `Relay::onConnectionDestroy`
and releases the connection ID after the callback returns.

`Transport.Quic.threads` selects 1–16 QUIC workers. Zero selects the available CPU
count, capped at 16. The shared UDP receiver routes server-issued connection
IDs to their originating engine, including after a peer changes its source port.
For packets without a recognized server-issued ID it hashes the peer address
and port. QUIC and WebTransport share the server workers. Outgoing QUIC
connections use a separate client Reactor.

`Transport.WebSocket.listenPort = 0` disables WS/WSS. A positive TCP port enables the
listener. `tls = true` uses `Transport.certFile` and `Transport.certKey`. `Transport.WebSocket.threads`
selects 1–32 service threads; zero chooses the available CPU count, capped at 32.
The subprotocol is `xlink-moq22-wss-v1`. When enabled, the listener defaults to `127.0.0.1` and path `/ws`, as in the [sample configuration](../etc/relay_example.cfg).
`allowedOrigins` is an exact allowlist; an empty list disables Origin filtering.
xRelay does not authenticate clients.

Each QUIC owner queue and the application queue charges payload bytes plus a
task overhead against a 16 MiB budget. Connection teardown has separately
reserved capacity. WS additionally bounds each connection's pending bytes,
message count and stream buffers. Exhaustion rejects admission or closes the
affected connection; it must not leave truncated application data in service.

Shutdown first joins delayed-task producers, then stops transport intake and
owners, drains destruction callbacks, and finally releases the application
reactor. Keep the service observer alive until `Transport::stop()` returns.

The [integration suite](../tests/integration/README.md) validates native QUIC
and WebTransport. Its JavaScript client and native QUIC helper cover payload
delivery between WS/WSS and QUIC in both directions. The suite checks transport
behavior and payload delivery.
