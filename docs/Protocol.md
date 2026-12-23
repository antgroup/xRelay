# MoQ protocol support

xRelay implements a subset of [MoQ Transport draft-22](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html)
over native QUIC and WebTransport. It also provides a WebSocket fallback and a [BIDI extension](#bidi-message-routing)
for bidirectional messaging.

## Transport bindings

Native QUIC and WebTransport share a UDP listener and TLS certificate. The [sample configuration](../etc/relay_example.cfg)
uses `127.0.0.1:8800` for both. The [forwarding tests](../tests/integration/README.md) and
[aiomoqt interoperability tests](../tests/interop/README.md#aiomoqt) cover both transports.

### Native QUIC

Connect to `moqt://127.0.0.1:8800` and negotiate `moqt-22` using ALPN. The
[demo client](../examples/data-track.js) uses its own `quic://host:port` syntax for the optional endpoint argument.

### WebTransport

Use HTTP/3 (`h3`) extended CONNECT and offer `"moqt-22"` in `WT-Available-Protocols`. With the sample
configuration and the test client’s `/moq` path, the endpoint is `https://127.0.0.1:8800/moq`.

The CONNECT request supplies the path and authority. xRelay closes the session if the client also sends
`PATH` or `AUTHORITY` in MoQ `SETUP`.

### WebSocket fallback

Clients that cannot use native QUIC or WebTransport can use xRelay’s [WebSocket adapter](WebSocket.md).
It maps MoQ streams and datagrams to binary WS/WSS messages using the `xlink-moq22-wss-v1` subprotocol.
The sample configuration disables this listener. Add `--wsPort 8801` to the
[relay startup command](WebSocket.md#live-data-track-demo) to enable `wss://127.0.0.1:8801/ws`.

## Session setup

Each peer opens a unidirectional control stream and sends `SETUP` as its first message. The requester
opens a separate bidirectional stream for each new request. Responses and `REQUEST_UPDATE` messages use
that same stream.

xRelay processes authorization tokens and their aliases with a 16 KiB cache per session. It does not
authenticate clients or enforce access rules. See [Deployment considerations](Configuration.md#deployment-considerations)
for network access restrictions.

## Publishing and subscribing

A namespace and a track name together identify a track. For example, `demo/alice/data` identifies the
track named `data` in the namespace `["demo", "alice"]`.

- **Publish a track.** The publisher sends `PUBLISH`. xRelay replies with `REQUEST_OK` when it accepts the track.
- **Subscribe by name.** A subscriber that knows the full track name sends `SUBSCRIBE`. xRelay confirms the
  subscription with `SUBSCRIBE_OK`. A session can have one direct subscription per track.

Once the subscription is active, xRelay forwards new objects on subgroup streams or as datagrams.

If the track has no current publisher, xRelay looks for publishers that sent `PUBLISH_NAMESPACE` for
the exact namespace. If it finds none, it tries publishers that announced matching namespace prefixes.
The first publisher to accept the subscription becomes the track’s publisher.

By default, xRelay returns `DOES_NOT_EXIST` when no publisher is available. To wait for a publisher, set
`RENDEZVOUS_TIMEOUT` in milliseconds on `SUBSCRIBE`. xRelay caps the wait at 10 seconds and returns
`TIMEOUT` if the request is still pending when the timer expires.

A `REQUEST_UPDATE` can change forwarding, subscriber priority and the location filter together. Changes
take effect at object boundaries. xRelay records priority without guaranteeing a scheduling order.

When no established subscriber needs live objects, xRelay sends the publisher a `REQUEST_UPDATE`
with `FORWARD=0`. It keeps the publication open and sends `FORWARD=1` when demand resumes.

xRelay passes `NEW_GROUP_REQUEST` upstream when subscribing. On an established track, it suppresses
redundant requests and forwards new ones only if the publisher advertises `DYNAMIC_GROUPS=1`.

## Track discovery

A client can discover tracks by namespace prefix without knowing their full names.

- `SUBSCRIBE_NAMESPACE` reports namespace suffixes under the requested prefix.
- `SUBSCRIBE_TRACKS` matches existing and newly published tracks under the prefix. xRelay acknowledges
  the prefix with `REQUEST_OK` and sends a separate `PUBLISH` for each matching track from another client.
  The subscriber accepts a track by replying to that `PUBLISH` with `REQUEST_OK`. As in the
  [QUIC demo](GettingStarted.md#how-it-works), no separate `SUBSCRIBE` is needed.
- `TRACK_STATUS` queries the status of a named track known to xRelay.

To change the prefix of a `SUBSCRIBE_NAMESPACE` or `SUBSCRIBE_TRACKS` request, send a `REQUEST_UPDATE`
with `TRACK_NAMESPACE_PREFIX`. xRelay reports existing matches under the new prefix and keeps established
track subscriptions open. If the new prefix overlaps another request of the same type in the session,
xRelay ends the updated request with `PREFIX_OVERLAP`.

If the publisher changes while a client is deciding whether to accept a track, xRelay cancels the pending
`PUBLISH` and sends a new one. A late response to the old request cannot trigger another `PUBLISH`.

## Fetch and Fill

xRelay retrieves objects from a connected publisher in ascending or descending group order. It does not cache objects.

**Standalone Fetch.** Use `FETCH` to request a range of objects independently of a live subscription.
xRelay selects one publisher. It prefers the current track publisher, then a publisher that announced
the exact namespace, then one that announced the longest matching prefix.

The publisher replies with `FETCH_OK` on the request stream and sends objects on a separate unidirectional
stream. Its `FETCH_HEADER` carries the request ID that xRelay assigned on the publisher’s session.
The requester can change `SUBSCRIBER_PRIORITY` with `REQUEST_UPDATE` on the request stream. Only the
requester can cancel the Fetch.

**Fill.** Include `FILL_PARAMETERS` in a subscription or its update to retrieve earlier objects alongside
live delivery. Fill requires forwarding to be enabled and the publisher’s largest object location to be
known. Each Fill uses the triggering request ID and covers a fixed range ending at or before that location.
The stream count in `PUBLISH_DONE` includes both live subgroup streams and Fill streams opened for
that subscription.

The Fill timeout defaults to 10 seconds, the maximum xRelay allows. With `FILL_TIMEOUT=0`, xRelay
reports a gap for the known missing range without sending an upstream `FETCH`. If a timeout interrupts
an object or the remaining gap cannot be encoded in the last group, xRelay resets the Fill stream.
Live delivery continues.

## Filters and delivery deadlines

- **Location filters.** `SUBSCRIBE` supports all six location filter types, including relative starts,
  inclusive ranges and Next Object. Filters apply independently to each subscriber. An earlier start
  location alone does not replay objects.
- **Range filters.** xRelay advertises a limit of 64 ranges. Subscriptions and `FETCH` can filter by
  subgroup, object ID, publisher priority and numeric object properties. `SUBSCRIBE_TRACKS` can also
  filter by numeric track properties.
- **Track properties.** Set `INCLUDE_PROPERTIES=0` on `SUBSCRIBE`, `TRACK_STATUS`, `FETCH` or
  `SUBSCRIBE_TRACKS` to omit track properties from responses or matching `PUBLISH` messages.
  Property filters still apply.
- **Delivery deadlines.** Object deadlines apply to headers, payloads and datagrams. The subgroup
  timer starts at FIN. When it expires, xRelay asks the transport to reset any remaining stream.

## GOAWAY and retries

A `GOAWAY` on the control stream drains the session. Clients reconnect and recreate their requests.

A `GOAWAY` on a request stream leaves the session open. A nonzero timeout lets the sender reset that
stream with `GOING_AWAY` when the timeout expires.

- If a publisher sends `GOAWAY` on its own `PUBLISH` stream, xRelay forwards it to the established
  subscribers of that track.
- After the old stream closes, xRelay can reissue its own `SUBSCRIBE` or `PUBLISH` request on the same session.
- xRelay retries a `FETCH` only before forwarding the first object. Once delivery starts, it passes
  `GOAWAY` downstream for a standalone Fetch and lets an in-progress Fill finish or time out.

## xRelay extensions

### BIDI message routing

BIDI is an xRelay extension for unicast and broadcast messages. Both peers advertise version `3` in
`SETUP` option `0xB0`. The client then sends `OPEN` on a dedicated bidirectional stream and waits for
`OPEN_OK` before sending data.

A BIDI namespace consists of a room path and a member name. The first channel that xRelay accepts sets
the member name for the connection. Clients specify the channel name separately.

For example, `team/alice` and `team/bob` can exchange messages once both open the `chat` channel in
room `team`. Alice can address `bob` directly or use `*` to broadcast to all other members who have
opened `chat` in that room.
