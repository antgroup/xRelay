# Connecting to xRelay

## Transports and protocol version

All three transports use [MOQT draft-22](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html). Each peer sends SETUP on its own unidirectional control stream. Each request uses a separate bidirectional stream. A session supports one direct subscription per track.

The table uses the sample UDP port and WebSocket path, with TCP port `8801` as an opt-in example.

| Access path | Endpoint and startup configuration | Recommended test client and verified scope |
| --- | --- | --- |
| Native QUIC | `moqt://<host>:8800` over UDP, ALPN `moqt-22`. Set `Transport.Quic.listenAddress` and `Transport.Quic.listenPort`, or use `--ip` and `--port`. | Use `stress_pubsub_client` to verify sequence numbers and payloads for audio, video and data objects. |
| WebTransport | `https://<host>:8800/moq` with HTTP/3 extended CONNECT over `h3`. Shares the UDP listener and TLS configuration with native QUIC. `/moq` is the path used by the smoke client. | Offer `"moqt-22"` in `WT-Available-Protocols` during CONNECT. Run `stress_pubsub_client -w` to check streams and datagrams. |
| [WS/WSS](WebSocket.md) | Enable the listener with `--wsPort 8801` for `wss://127.0.0.1:8801/ws`. Set `Transport.WebSocket.tls = false` to use `ws://` in local tests. | Use the bundled [JavaScript test client](../tests/integration/transport/WebSocketMoqClient.js) with Node.js 22 in the integration runner. Both directions between native QUIC and each of WS and WSS have been tested for media, datagrams, Namespace, Fetch and BIDI. |

See the [forwarding tests](../tests/integration/README.md) for the test client commands. Run the [aiomoqt interop tests](../tests/interop/README.md) over native QUIC and WebTransport.

## Publishing and subscribing

A track is identified by its namespace and name. For example, the [QUIC demo](GettingStarted.md#how-it-works) uses the name `data` in two different namespaces. A publisher sends `PUBLISH` and waits for `REQUEST_OK`. Once publication succeeds, a subscriber can send `SUBSCRIBE` with the same namespace and track name and wait for `SUBSCRIBE_OK`. To discover future tracks, use `SUBSCRIBE_TRACKS`.

If the track has no known publisher, the relay first tries publishers that announced the exact namespace. It checks matching prefixes only when there is no exact match. By default the relay rejects the subscription when no publisher is available. Set `RENDEZVOUS_TIMEOUT` in milliseconds to wait for a publisher. The relay caps the wait at 10 seconds and returns `TIMEOUT` if no publisher accepts.

- `SUBSCRIBE` supports all six location filter types, including relative starts, inclusive ranges and Next Object. Each subscriber filters live objects independently. A lower start does not replay earlier objects.
- A subscription `REQUEST_UPDATE` can change forwarding, subscriber priority and the location filter together. The relay records priority without guaranteeing a scheduling order. Changes apply at object boundaries.
- The relay passes `NEW_GROUP_REQUEST` upstream when subscribing. On an established track, it forwards new requests only when the publisher advertises `DYNAMIC_GROUPS=1` and suppresses redundant requests.

## Track discovery

Use `SUBSCRIBE_NAMESPACE` to discover namespace suffixes, or `SUBSCRIBE_TRACKS` to receive matching tracks on separate `PUBLISH` streams. `TRACK_STATUS` reports tracks known to this relay.

- Use `TRACK_NAMESPACE_PREFIX` in a `REQUEST_UPDATE` to move a `SUBSCRIBE_NAMESPACE` or `SUBSCRIBE_TRACKS` request. The relay reports existing matches under the new prefix and keeps established track subscriptions open. Overlap with another request of the same type in the session ends the updated request with `PREFIX_OVERLAP`.
- If a publisher is replaced while a `SUBSCRIBE_TRACKS` client is still deciding whether to accept a `PUBLISH`, xRelay cancels the old request and sends a new `PUBLISH` for the matching track. A late response cannot trigger other `PUBLISH` messages.

## Fetch and Fill

FETCH reads objects from a connected publisher in ascending or descending group order. xRelay does not cache objects.

When responding to a relay-initiated Fetch, use the relay's original request ID. Only the endpoint that initiated a Fetch can cancel it.

- A standalone `FETCH` goes to one publisher. The relay prefers the current track publisher, then a publisher that announced the exact namespace, then one that announced the longest matching prefix. It considers all prefixes announced by each active session. A `FETCH` does not start a live subscription. A `REQUEST_UPDATE` can change `SUBSCRIBER_PRIORITY` on the same FETCH stream.
- To request historical objects alongside live delivery, include `FILL_PARAMETERS` in a subscription or its update. Each fill uses the triggering request ID and ends at or before the largest known object. The publisher must be online. Fill waits up to 10 seconds by default. With `FILL_TIMEOUT=0`, the relay reports a timed-out gap for a known unavailable range without waiting upstream. A timeout resets only the fetch stream if an object is incomplete or the remaining gap cannot be encoded within the last group. Live delivery continues.

## Filters and delivery deadlines

- xRelay advertises a limit of 64 filter ranges. Subscriptions and FETCH can filter by subgroup, object ID, publisher priority and numeric object properties. `SUBSCRIBE_TRACKS` can filter by numeric track properties.
- Set `INCLUDE_PROPERTIES=0` on SUBSCRIBE, TRACK_STATUS, FETCH or SUBSCRIBE_TRACKS to omit track properties in the response or matching PUBLISH messages. Property filters still apply.
- Object delivery deadlines apply when sending headers, payloads and datagrams. The subgroup timer starts at FIN. On expiry, xRelay asks xquic to reset any remaining stream. For native QUIC and WebTransport, xquic rejects the reset if all data is already acknowledged. The stream close callback can arrive later.

## GOAWAY and retries

- A control-stream GOAWAY drains the session. Clients reconnect and recreate requests. A request-stream GOAWAY affects just that request. A nonzero timeout lets the sender reset that stream with `GOING_AWAY` on expiry.
- xRelay reissues its own SUBSCRIBE and PUBLISH on the same session after the old stream closes. It retries a FETCH before forwarding its first object. Once delivery starts, it passes the hint downstream for standalone FETCH and lets an in-progress Fill finish or time out.

## BIDI message routing

Broadcast and unicast stay within the same room and named channel.
Recipients must open that channel before receiving data.
The first accepted channel sets the member name for the connection.
A BIDI Namespace has at least two segments. The last identifies the member,
and the preceding segments form the room path, for example `room/alice` or
`tenant/app/room/alice`.

## Access control

Sessions still allow anonymous access. xRelay handles token framing and aliases with a 16 KiB cache per session. It does not verify identities or enforce access rules.

See [configuration and deployment](Configuration.md) for listener settings and network access restrictions.
