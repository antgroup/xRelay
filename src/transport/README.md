# Transport service

`transport` provides connections, streams, and datagrams over native QUIC,
WebTransport, and WS/WSS, along with the Reactor event loop. The application
sends and receives data through `Transport` using connection and stream IDs.
See [Transport.h](Transport.h) for the interface.

## Modules and threads

| Module | Responsibility |
| --- | --- |
| `Transport` | Sets up transport owner threads, dispatches commands by connection ID, and posts observer callbacks to the application Reactor |
| `QuicServer` / `QuicClient`, `quic/` | QUIC and WebTransport engines, connections, and streams |
| `websocket/` | WS/WSS listener, protocol codec, and connection state |
| `reactor/` | Event loop, task queues, and timers |
| `Connection` / `Stream` | Manage connection and stream state on the owner thread. `Connection` selects the parser for incoming data. |
| [`MoqCodec`](../protocol/MoqCodec.h) | Encode and decode MoQ messages, object headers and datagrams. |
| `TransportObserver` | `Relay` receives connection lifecycle events and outgoing connection errors. |
| `ConnectionObserver` | Each `Session` receives its connection's stream, datagram and decoded MoQ events. |

The application Reactor uses a condition-variable queue and manages session, namespace, and track state. Each
QUIC/WebTransport or WS/WSS connection keeps its state on its transport owner
thread. Keep `Connection*` pointers within the transport layer on that thread.
Each QUIC server shard and the outgoing QUIC client run on separate Reactors.
Connection IDs encode the shard in the high 16 bits and a local slot (1–1023)
in the low 16 bits. A slot becomes reusable after the terminal callback returns.
On Linux the UDP intake in `io/UdpServer` reads up to 32 packets per `recvmmsg` call. A server-issued
12-byte CID identifies the owning engine after the first flight, including after
a peer changes its UDP address. All engines of one service instance share the
TLS ticket key generated at startup.

Native QUIC uses the negotiated ALPN. WebTransport selects an application
protocol for each CONNECT request. WS/WSS uses the adapter subprotocol.
`kMoqProtocol` maps these identifiers to the one supported version, draft-22.
`Connection` passes that version to the application Reactor by value at
creation. The connection and its `Session` each use a `moq::Codec` for the
same version. Mutable decoding state stays on each stream.

On the transport owner, `Connection` routes stream bytes to
`MoqControlStream::process`, `MoqRequestStream::process` or `MoqMediaStream::process`.
Control and request streams each use a `MessageDecoder` and check message order.
The versioned `Codec` reads the same frame header for complete and fragmented
messages and sets the maximum send buffer size. For a local MoQ request,
`Session::openRequest` supplies the request type when opening the stream.
The owner checks the initial response against that type before delivering it.
A GOAWAY hint leaves the response pending.

On native QUIC, request bytes can arrive before the peer's SETUP, even in
the same packet. The owner queues SETUP first, then decodes buffered requests
in stream arrival order, preserving fragments and FIN. All early requests on
one connection share a byte budget of `Codec::maxMessageSize()`. A stream that
exceeds the remaining budget is reset. Closing a stream releases its bytes.
The first buffered request starts a 30-second deadline for the batch. The
idle scan resets any requests still waiting when it observes expiry.

Media streams use `SubgroupDecoder` or `FetchDecoder`. `Connection` decodes object
datagrams directly. `Connection` copies each accepted subgroup object fragment
into a read-only `SharedPayload`. `TransportImpl` queues a reference with the
event. Each downstream write retains that same payload and charges its full
size against the destination queue until the task runs or is discarded.
QUIC streams use one FIFO for writes before activation and during flow control.
A partially written shared fragment keeps its own per-stream offset and counts
in full against the stream and connection limits until it leaves the FIFO.
Borrowed data is copied only if the stream must retain it.

On the application Reactor, `Session::onMoqMessage` dispatches SETUP,
GOAWAY and request messages. `Session` uses `RequestManager` to match
responses to request streams and calls `Relay` through `SessionSignalObserver`
for cross-session routing. See the [SUBSCRIBE example](../../docs/TransportThreads.md#from-the-transport-owner-to-the-application-reactor).

`Transport` uses the connection ID to resolve the observer when a queued event
runs. Subgroup and FETCH callbacks receive a `MediaStreamContext` with the
stream ID and the setup state at receipt. `Session` checks the stream and
forwards each event directly to the bound `Track`. A subgroup stays bound to
the publication that opened it, even if the alias is reused. FETCH responses
use the receive direction, and write completions use the send direction.
Datagram alias lookup runs in queue order so it can observe a preceding
publication.

Each downstream connection encodes its datagrams and owns its subgroup and
FETCH send streams. A FETCH decoder resolves incoming deltas before filtering.
The sender encodes each retained header from that stream's own history.
Range ends advance the location and preserve the last object's priority and
subgroup. Payload bytes pass through unchanged.

Application code uses the IDs supplied by the connection and stream callbacks. Callback
data pointers are valid for the duration of the callback. Copy the data before
using it asynchronously.

## Transport interface

| Interface | Behavior |
| --- | --- |
| `Transport::create(cfg)`, `start()` | Create and start the service. The caller releases the instance. |
| `connect(connCfg)` | Start a connection and return its ID. An observer callback reports the result. |
| `openStream(connId, type, requestType)` | Reserve an ID and queue the open operation. Supply `requestType` for local MoQ requests. Omit it for unidirectional or raw streams. |
| `sendStream(connId, streamId, data, size, end)` | Send stream data. Set `end` to finish the send direction. |
| `sendDatagram(connId, data, size)` | Send a datagram. |
| `getConnStats(connId, callback)` | Take a snapshot on the connection owner and post it to the application Reactor. |
| `runInReactor(task)` | Run a business task on the application Reactor using the application queue budget for cross-thread work. |
| `closeStream(connId, streamId)`, `closeConnection(connId)` | Request closure of a stream or connection. |
| `setSessionReady(connId)` | Mark the application session as ready. |
| `updateCert(cert, key)` | Update the certificate on the application Reactor. A call from another thread reports queue admission. |
| `stop()` | Stop accepting tasks and shut down the transport owners and application Reactor. |

Set `TransportConfig::obs` to a `TransportObserver` for connection creation,
destruction, and outgoing connection errors. Its `onConnectionCreate(connId, type, version)`
returns a `std::weak_ptr<ConnectionObserver>`. The application retains the
corresponding shared pointer. In xRelay, `Relay` owns the sessions.

The connection observer receives stream, datagram and typed MoQ callbacks.
Transport locks its weak reference when the queued event runs. An empty or
expired reference skips the event. `TransportObserver` still receives
`onConnectionDestroy(connId)` before the ID can be reused.

Send calls copy borrowed data or retain a shared subgroup payload. Success confirms queue
admission. Handle return values and closure callbacks, and verify delivery at
the receiver. Keep the `TransportObserver` alive until `stop()` returns.

WS stream write failure resets that stream. WS datagrams above the admission
limit are rejected before queueing. A datagram that reaches the owner and
fails to send causes a connection close. Certificate replacement stops at the
first failed QUIC shard before updating WSS.

## Configuration and validation

`TransportConfig` contains the QUIC listen address, port, certificate, ALPN,
`quicThreads`, and `websocket` settings. Set `listenPort = 0` to disable the
QUIC server and `websocket.listenPort = 0` to disable the WS/WSS listener.
The WS/WSS path, TLS, Origin, and queue limits are defined in
[WebSocketConfig.h](websocket/WebSocketConfig.h). See the
[quick start](../../docs/GettingStarted.md) for build and startup instructions.

Run these commands from the repository root:

```bash
./scripts/run_ci.sh --integration
python3 tests/integration/transport/RunTransportIntegration.py --node /path/to/node22
```

The CI script includes end-to-end tests for native QUIC and WebTransport. The
transport runner checks payload forwarding in both directions between WS/WSS
and QUIC. CI reports are saved in `build_test_result`. The transport runner
prints its report directory. Use `--report-dir` to specify a directory.
With a Relay configured for two QUIC threads, these checks exercise live source-port
changes and a resumed MoQ SETUP on a different engine:

```bash
client=build/tests/integration/stress_pubsub_client
python3 tests/integration/transport/TestNatRebinding.py --client "$client" --port 8800
python3 tests/integration/transport/TestNatRebinding.py --client "$client" --port 8800 --webtransport
"$client" -a 127.0.0.1 -p 8800 -r
```
