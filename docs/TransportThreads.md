# Transport threads

xRelay keeps session, namespace and track state on one application reactor.
QUIC connections and WebSocket connections stay on their transport owner threads.
Transport commands use connection IDs. After checking the inbound publication,
`Connection` copies each subgroup object fragment out of the parser buffer once.
The application event and downstream writes share that immutable payload.
Each queued write still counts the full fragment size against its own budget.
QUIC and WebTransport streams retain the same fragment while awaiting activation
or write readiness. Each stream advances its own offset and charges the full
retained fragment until completion or close. WebSocket framing can still copy bytes.
Application code must not retain transport pointers. Connection and lifecycle
callbacks run on the application reactor. Transport owners query
`TransportObserver::moqStreamLimit()` synchronously, so the implementation must
read immutable or thread-safe state. A successful asynchronous send confirms
queue admission. Delivery requires confirmation from the peer.

## From the transport owner to the application Reactor

The [architecture diagram](xrelay-architecture.drawio.png) shows two callback
paths. On the transport owner thread, `Connection` uses the codecs in
`MoqCodec` to decode MoQ messages and media. `Transport` queues events for
the application Reactor.

```text
Application Reactor
  TransportObserver  → Relay     (connection creation, destruction and connect errors)
  ConnectionObserver → Session   (messages, stream events and media)
```

The application Reactor processes connection creation, data, and destruction
in queue order. `Relay::onConnectionCreate` retains a session and returns a
weak reference to its `ConnectionObserver` interface. Transport resolves that
reference when dispatching each event, so queued work cannot keep a session
alive. It removes the binding before calling `Relay::onConnectionDestroy`
and releases the connection ID after the callback returns.

For example, an incoming `SUBSCRIBE` follows this path on the application Reactor.

```text
Session::onMoqMessage → handleRequest → onSubscribe
  → Relay::onSubscribe → NamespaceTree::addTrackSubscriber → Track::addSubscriber
```

The codec and relay share `moq::Subscribe`, `moq::Publish`, `moq::Fetch` and
their responses. The transport owner and `RequestManager` both check
responses with `moq::isResponseTo`. On the application Reactor the pending
request determines which response handler runs. An update acknowledgement can only
complete an update after the initial response has arrived.

For a `SUBSCRIBE_TRACKS` request, both existing and newly published tracks
use the originating request ID. `RequestManager` keeps that ID while the
`PUBLISH` is pending. After acceptance, `Session` retains it for retries.
A failed offer can only send `PUBLISH_SKIPPED` on its original stream.
`Track` identifies each subscriber by session and request ID and uses
`viaNamespace` to distinguish namespace subscriptions from direct ones.
The session enforces draft-22 limits on duplicate subscriptions and
overlapping prefixes.

When a namespace publisher is needed, the relay creates an upstream `SUBSCRIBE`
with the track name, priority, group order and new group request. For `FETCH`,
it forwards the track name, priority, group order, location filter and fill
timeout. The relay evaluates authorization and range filters on the downstream
hop. It resolves a relative start once when opening the fetch, so later objects
cannot change the lower bound used to validate `FETCH_OK`.

Each `Session` owns one `RequestManager` on the application Reactor. The
manager assigns request IDs, checks duplicates, binds streams, matches responses
and coalesces updates. A successful initial response releases the pending
request and its deduplication key. The stream stays bound for later messages,
so a delayed response timer cannot close an accepted request.

`Session` schedules timers, validates message contents and performs transport
I/O. Timer callbacks run on the application Reactor before touching request
state. `Session` calls `Relay` through `SessionSignalObserver` for routing
across sessions. `Relay` owns the shared `NamespaceTree`. Once a subgroup is
bound to a `Track`, `Session` forwards its media events directly to that track.
`BizSession` handles the peer's Biz streams within the same session.

## Transport workers and listeners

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

## Queue limits and shutdown

The application Reactor groups outgoing QUIC commands from object header and
payload callbacks by owner across the current queue batch. At the end of the
batch it submits each remaining group in order with one queue notification.
Other commands, including synchronous queries, stream opens and connection
closes, flush earlier commands for that owner first.

Raw QUIC stream writes use xquic's default send behavior. The owner drives
the engine after each submitted fanout group for H3-backed writes.

Consecutive receive tasks on an owner share a 32 KiB datagram budget.
The owner calls `xqc_engine_finish_recv` before the next datagram would
exceed that budget, before a non-receive task, or at the end of the queue
turn. This also applies when draining on shutdown. Receive processing can
drive other active connections on the same engine.
Each producer signals its own submission even if the queue already contains work.

Within one xquic send callback, the Linux server groups consecutive datagrams
of the same size for the same peer using UDP GSO (`UDP_SEGMENT`). A group may
end in one shorter datagram. Single datagrams and GSO groups share one
`sendmmsg` call. The callback reports the accepted prefix in datagrams to
xquic. No packets are held for the next callback.

Each QUIC owner queue and the application queue charges payload bytes plus a
task overhead against a 16 MiB budget. Connection teardown has separately
reserved capacity. WS/WSS also applies [per-connection and per-stream limits](GettingStarted.md#configuration-and-deployment).
A full queue can reject a write or close the connection. Exceeding the
per-stream receive budget resets the affected stream.

Shutdown first joins delayed-task producers, then stops transport intake and
owners, drains destruction callbacks, and finally releases the application
reactor. Keep the `TransportObserver` alive until `Transport::stop()` returns.

The [integration suite](../tests/integration/README.md) validates native QUIC
and WebTransport. Its JavaScript client and native QUIC helper cover payload
delivery between WS/WSS and QUIC in both directions. The suite checks transport
behavior and payload delivery.
