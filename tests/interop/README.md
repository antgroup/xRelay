# Draft-22 interoperability

English | [简体中文](README.zh-CN.md)

## aiomoqt

Run [aiomoqt](https://github.com/gmarzot/aiomoqt) against a [local xRelay](../../docs/GettingStarted.md). The script connects to the loopback address over native QUIC and WebTransport on the same UDP port. It disables certificate verification for the local test certificate.

Use Ubuntu 24.04 with Python 3.12 and `python3-venv`. From the repository root, run

```bash
python3 -m venv /tmp/xrelay-interop
source /tmp/xrelay-interop/bin/activate
python -m pip install --only-binary=:all: aiomoqt==0.14.1 aiopquic==0.7.1
./tests/interop/run.sh 8800
```

Each transport runs ten cases. FETCH and JOIN retrieve historical objects from a live publisher. The other cases cover SETUP, a 500 ms rendezvous timeout with no publisher, namespace publication, routed subscriptions, namespace discovery, direct track publication, delivery of five objects on a published track and delivery of 15 objects across three groups.

A nonzero exit, timeout, skipped case, missing TAP success line or missing `moqt-22` session fails the run. Reports go to `build_test_result/interop` by default. Set `RELAY_INTEROP_REPORT_DIR` to change the directory.

## Native QUIC with Docker

On Linux amd64 with Docker, run the three additional clients against the same local UDP port.

```bash
./tests/interop/run-quic.sh 8800
```

The script uses host networking and pulls the linux/amd64 images by digest. It runs [moq-go](https://github.com/floatdrop/moq-go) (8 cases), [moqx](https://github.com/openmoq/moqx) (7) and [moxygen](https://github.com/facebookexperimental/moxygen) (7). The pinned moq-go client offers only `moqt-22`. The other two clients use `--versions=22` and must report draft-22 for every case. Each client has a 180-second timeout, including the image pull. The runner checks the TAP plan and every expected case, and writes a separate `<client>-moqt.tap` in the same report directory.

The Docker workflow builds one runtime image. After the bundled client reports `SELF_CHECK: PASS`, both scripts test the same container (32 native QUIC cases and 10 WebTransport cases). The [WebSocket integration runner](../../docs/GettingStarted.md#verify-forwarding-between-quic-and-websocket) covers the xRelay WS/WSS adapter separately.
