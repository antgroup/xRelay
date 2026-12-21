# Build xRelay with Docker

The Dockerfile builds and packages xRelay for Linux on AMD64.

## Publish a draft-22 image

In the `antgroup/xRelay` repository, open **Actions → Docker smoke and
interoperability → Run workflow**. Select the draft-22 revision to publish
and enable **Publish the tested draft-22 image to GHCR**. Pushes and manual
runs with the option unchecked only run the tests.

After the smoke and interoperability checks pass, the workflow pushes the
same image to `ghcr.io/antgroup/xrelay` as `sha-<full-commit-sha>` and then
updates `moq22`. Use the digest printed by Docker to pin an interop run.
The workflow uses the repository's `GITHUB_TOKEN` with `packages: write`.
For public interop runs, check the package visibility after the first
publication and verify that an anonymous pull succeeds.

## Prepare dependencies

From the repository root, initialize the submodules and export the pinned xquic
and libwebsockets sources before building the image. All source dependencies
come from public repositories. See the [dependency inventory](Dependencies.md).

```bash
git submodule update --init \
  third_party/boringssl \
  third_party/xquic \
  third_party/gtest \
  third_party/libwebsockets \
  third_party/libconfig

./scripts/prepare_xquic.sh
./scripts/prepare_libwebsockets.sh
```

## Build the image

```bash
source_sha="$(git rev-parse HEAD)"
if ! git diff-index --quiet HEAD --; then
  source_sha="${source_sha}-dirty"
fi

docker build \
  --build-arg XRELAY_GIT_SHA="${source_sha}" \
  --platform linux/amd64 \
  --target runtime \
  -t xrelay:local \
  .
```

The root [VERSION](../VERSION) file supplies the release version. The build
argument supplies the source revision because the Docker context excludes
`.git`. The `-dirty` suffix indicates uncommitted changes to tracked files.
Build from a Git checkout with the dependencies prepared as shown above.
GitHub-generated source archives omit the submodule contents.

The runtime image includes `relay` and `stress_pubsub_client`. xRelay and
third-party license notices are in `/opt/xrelay/licenses/`. Ubuntu package
copyright files are in `/usr/share/doc/`.

## Run the relay

```bash
docker run --rm \
  --platform linux/amd64 \
  --name xrelay \
  -p 127.0.0.1:8800:8800/udp \
  -v xrelay-cert:/opt/xrelay/cert \
  -v xrelay-log:/opt/xrelay/log \
  xrelay:local --ip 0.0.0.0 --port 8800 --wsPort 0
```

This command exposes QUIC and WebTransport on the host's loopback interface
and disables WS/WSS. On first startup, the container generates a short-lived,
self-signed test certificate in the certificate volume. For deployment,
supply your own configuration and certificates and set the intended network
access explicitly.

## Enable WSS for local testing

Copy the [sample configuration](../etc/relay_example.cfg) to `etc/relay.cfg`.
In that copy, set `Transport.WebSocket.listenAddress` to `0.0.0.0` for the container's
network interface and set `Transport.WebSocket.listenPort` to `8801`. Keep `Transport.WebSocket.tls`
enabled. Run the command above with these additional Docker options before the
image name:

```bash
-p 127.0.0.1:8801:8801/tcp \
-v "$PWD/etc/relay.cfg:/opt/xrelay/etc/relay.cfg:ro"
```

Remove the `--wsPort 0` argument so the relay uses the configured TCP port.
Connect to `wss://localhost:8801/ws` with a client that trusts the certificate.

## Run the smoke test

Keep the relay running. In a second terminal, use the same image and join the
relay container's network namespace.

```bash
docker run --rm \
  --platform linux/amd64 \
  --network container:xrelay \
  --entrypoint /opt/xrelay/bin/stress_pubsub_client \
  xrelay:local \
  -a 127.0.0.1 \
  -p 8800 \
  -d 10 \
  -n tenantId_test/appId_test/smoke/uid_test \
  -t smoke
```

The client publishes and subscribes to audio, video and reliable data tracks
over QUIC. A successful run exits with status zero and prints `SELF_CHECK: PASS`.
