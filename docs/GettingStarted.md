# Getting started with xRelay

English | [简体中文](GettingStarted.zh-CN.md)

Start a local relay and connect two clients, Alice and Bob, over native QUIC. Each client sends a greeting every second and displays the messages it receives from the other.

## Prerequisites

Use three terminals on the same Linux machine. We recommend Ubuntu 24.04 LTS (x86_64), the environment used in CI.

On Ubuntu or Debian, install the build tools, OpenSSL and Node.js for the [example clients](../examples/data-track.js). If you’re running as root in a container, omit `sudo`.

```bash
sudo apt-get update
sudo apt-get install build-essential cmake git perl patch openssl python3 iproute2 nodejs
```

## Build xRelay

In **terminal 1**, clone the repository and build xRelay. If you already have a checkout, run `./build.sh` from its root.

```bash
git clone https://github.com/antgroup/xRelay.git
cd xRelay
./build.sh
```

The script fetches the pinned submodules and builds both the relay and the native QUIC helper used by the clients.

## Start the relay

In **terminal 1**, create a self-signed certificate for local testing and start the relay. The script reuses an existing valid certificate and key.

```bash
./scripts/make_cert.sh
cd build
./relay --config ../etc/relay_example.cfg
```

With the [sample configuration](../etc/relay_example.cfg), the relay listens on `127.0.0.1:8800` (UDP). Leave it running.

## Exchange messages over QUIC

Open **terminals 2 and 3** in the `xRelay` repository root. You can start the clients in either order.

### Start Alice

In **terminal 2**, run Alice’s client. You’ll see `sent` lines even before Bob joins.

```bash
node examples/data-track.js quic alice
```

### Start Bob

In **terminal 3**, run Bob’s client.

```bash
node examples/data-track.js quic bob
```

### Observe the messages

Once both clients are connected, match each `sent` line in one terminal with a `received` line in the other. The group number, object ID, timestamp and text should match.

**Alice’s terminal**

```text
sent group=3 object=0 "2026-12-21T04:50:04.919Z Hello from alice"
received group=2 object=0 "2026-12-21T04:50:05.888Z Hello from bob"
```

**Bob’s terminal**

```text
received group=3 object=0 "2026-12-21T04:50:04.919Z Hello from alice"
sent group=2 object=0 "2026-12-21T04:50:05.888Z Hello from bob"
```

In this demo, each greeting is a single MoQ object in a new group. Each client numbers its groups starting at 1, while the object ID is always 0. A client that joins late receives new messages only, so its first `received` line may start after group 1.

Press Ctrl+C in each client terminal, then in terminal 1 to stop the relay.

## How it works

A namespace and a track name together identify a track. In this demo, `demo/alice/data` is shorthand for the track named `data` in the namespace `["demo", "alice"]`.

| Client | Published track | Subscription prefix | Accepted track |
| --- | --- | --- | --- |
| Alice | `demo/alice/data` | `demo/bob` | `demo/bob/data` |
| Bob | `demo/bob/data` | `demo/alice` | `demo/alice/data` |

Alice connects first. She uses [`SUBSCRIBE_TRACKS`](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-3.6) to subscribe to tracks under `demo/bob`, then publishes `demo/alice/data` and starts sending greetings.

When Bob connects, he subscribes to tracks under `demo/alice`. Once xRelay confirms his request with `REQUEST_OK`, the two exchanges in the `par` block can proceed independently.

- **Bob to Alice.** When Bob publishes his track, xRelay sends `PUBLISH demo/bob/data` to Alice.
- **Alice to Bob.** Alice’s track is already available, so xRelay sends `PUBLISH demo/alice/data` to Bob.

In this demo, each client accepts the other client’s `data` track by replying to `PUBLISH` with `REQUEST_OK`. No separate `SUBSCRIBE` is needed. xRelay then forwards new greetings on that track.

```mermaid
sequenceDiagram
    participant A as Alice
    participant R as xRelay
    participant B as Bob

    A->>R: SUBSCRIBE_TRACKS demo/bob
    R-->>A: REQUEST_OK
    A->>R: PUBLISH demo/alice/data
    R-->>A: REQUEST_OK

    B->>R: SUBSCRIBE_TRACKS demo/alice
    R-->>B: REQUEST_OK

    par Bob sends data to Alice
        B->>R: PUBLISH demo/bob/data
        R->>A: PUBLISH demo/bob/data
        R-->>B: REQUEST_OK
        A-->>R: REQUEST_OK<br/>(Alice accepts Bob’s track)
        B->>R: Hello from bob (group 2)
        R->>A: Hello from bob (group 2)
    and Alice sends data to Bob
        R->>B: PUBLISH demo/alice/data
        B-->>R: REQUEST_OK<br/>(Bob accepts Alice’s track)
        A->>R: Hello from alice (group 3)
        R->>B: Hello from alice (group 3)
    end
```

## Next steps

- [Explore xRelay’s protocol support](Protocol.md), including direct subscriptions, track discovery, Fetch and the BIDI extension.
- [Try the WebSocket fallback](WebSocket.md) with a QUIC client and a WSS client.
- [Configure and deploy xRelay](Configuration.md).
- [Build and run xRelay with Docker](build-with-docker.md).
- [Test audio, video and data forwarding](../tests/integration/README.md).
- [Check interoperability with other MoQ implementations](../tests/interop/README.md).
