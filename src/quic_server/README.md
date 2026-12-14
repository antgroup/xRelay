# Transport service

`quic_server` provides connections, streams, and datagrams over native QUIC,
WebTransport, and WS/WSS, along with the Reactor event loop. The application
sends and receives data through `QService` using connection and stream IDs.
See [QService.h](QService.h) for the interface.

## Modules and threads

| Module | Responsibility |
| --- | --- |
| `QService` | Sets up transport owner threads, dispatches commands by connection ID, and posts observer callbacks to the application Reactor |
| `QServer` / `QClient`, `xquic/` | QUIC and WebTransport engines, connections, and streams |
| `websocket/` | WS/WSS listener, protocol codec, and connection state |
| `reactor/` | Event loop, task queues, and timers |
| `MConnection` / `MStream` | Connection state and shared stream operations on the transport owner thread |

The application Reactor uses a condition-variable queue and manages session, namespace, and track state. Each
QUIC/WebTransport or WS/WSS connection keeps its state on its transport owner
thread. Keep `MConnection*` pointers within the transport layer on that thread.
Each QUIC server shard and the outgoing QUIC client run on separate Reactors.
Connection IDs encode the shard in the high 16 bits and a local slot (1–1023)
in the low 16 bits. A slot becomes reusable after the terminal callback returns.
On Linux the UDP intake in `io/UdpServer` reads up to 32 packets per `recvmmsg` call. A server-issued
12-byte CID identifies the owning engine after the first flight, including after
a peer changes its UDP address. All engines of one service instance share the
TLS ticket key generated at startup.

`MConnection` parses control messages, subgroup and FETCH streams, and object
datagrams on the transport owner. Its `MoqIngressObserver`, implemented by
`QServiceImpl`, moves each decoded control message into the application queue
and copies borrowed payloads. The queue charges each event against its budget.

On the application Reactor, `QService::dispatchSignal` calls the connection
observer's `acceptSignal(stream, beforeSetup)` once per message. If accepted,
it invokes the typed handler directly, for example `MoqSession::onUnSubscribe(message)`.
Only the transport ingress interface receives `MoqSignalInfo`.
Request errors also carry their MoQ message type. The session asks `MoqRelay`
to route subscriptions.

`QService` uses the connection ID to resolve the observer when a queued event
runs. Subgroup and FETCH callbacks receive a `MediaStreamContext` with the
stream ID and the setup state at receipt. `MoqSession` checks the stream and
forwards each event directly to the bound `Track`. A subgroup stays bound to
the publication that opened it, even if the alias is reused. FETCH responses
use the receive direction, and write completions use the send direction.
Datagram alias lookup runs in queue order so it can observe a preceding
publication.

Each downstream connection encodes its datagrams and owns its subgroup and
FETCH send streams. Object ID deltas belong to the outgoing stream. Application
code uses the IDs supplied by the connection and stream callbacks. Callback
data pointers are valid for the duration of the callback. Copy the data before
using it asynchronously.

## QService interface

| Interface | Behavior |
| --- | --- |
| `QService::create(cfg)`, `start()` | Create and start the service. The caller releases the instance. |
| `connect(connCfg)` | Start a connection and return its ID. An observer callback reports the result. |
| `openStream(connId, type)` | Reserve an ID and queue the open operation. Stream callbacks report the outcome. |
| `sendStream(connId, streamId, data, size, end)` | Send stream data. Set `end` to finish the send direction. |
| `sendDataGram(connId, data, size)` | Send a datagram. |
| `getConnStats(connId, callback)` | Take a snapshot on the connection owner and post it to the application Reactor. |
| `runInReactor(task)` | Run a business task on the application Reactor using the application queue budget for cross-thread work. |
| `closeStream(connId, streamId)`, `closeConnection(connId)` | Request closure of a stream or connection. |
| `setSessionReady(connId)` | Mark the application session as ready. |
| `updateCert(cert, key)` | Update the certificate on the application Reactor. A call from another thread reports queue admission. |
| `stop()` | Stop accepting tasks and shut down the transport owners and application Reactor. |

Set `QServiceConfig::obs` to a `QServiceObserver` for connection creation,
destruction, and outgoing connection errors. Its `onConnectionCreate(connId, type)`
returns a `std::weak_ptr<QConnectionObserver>`. The application retains the
corresponding shared pointer. In xRelay, `MoqRelay` owns the sessions.

The connection observer receives stream, datagram and typed MoQ callbacks.
QService locks its weak reference when the queued event runs. An empty or
expired reference skips the event. The service observer still receives
`onConnectionDestroy(connId)` before the ID can be reused.

Send calls copy and enqueue the data. A successful call confirms queue
admission. Handle return values and closure callbacks, and verify delivery at
the receiver. Keep the service observer alive until `stop()` returns.

WS stream write failure resets that stream. WS datagrams above the admission
limit are rejected before queueing. A datagram that reaches the owner and
fails to send causes a connection close. Certificate replacement stops at the
first failed QUIC shard before updating WSS.

## Configuration and validation

`QServiceConfig` contains the QUIC listen address, port, certificate, ALPN,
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
