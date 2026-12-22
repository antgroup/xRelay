# MoQT draft-22 interoperability

English | [简体中文](Interoperability.zh-CN.md)

Using the latest result for each combination, **13/14 passed on native QUIC and 7/14 on WebTransport, for 20/28 overall**.

| Transport | Passed | Failed | Unsupported by client | Not run |
|---|---:|---:|---:|---:|
| Native QUIC | 13 | 0 | 1 | 1 |
| WebTransport | 7 | 6 | 1 | 1 |

Totals include unsupported combinations and exclude those that did not run.

## Client results

Cells show **passed / executed** checks. Bold counts indicate failures. Skips are listed separately.

| Client | Native QUIC | WebTransport |
|---|---:|---:|
| aiomoqt | 37/37 | 37/37 |
| imquic | 7/7 | **0/1** |
| moq-dev-js | Unsupported | 8/8 |
| moq-dev-rs | 6/6 (2 skipped) | 6/6 (2 skipped) |
| moq-go | 8/8 | **0/8** |
| moq-mbt | 37/37 | Unsupported |
| moqlivemock | 6/6 | **0/6** |
| moqx | 7/7 | **0/7** |
| moqxr | Not run | Not run |
| moxygen | 7/7 | **0/7** |
| stitcher-moq | 5/5 (2 skipped) | 5/5 (2 skipped) |
| stitcher-moq-media | 11/11 | 11/11 |
| moq-net-media-ts | 21/21 | 21/21 |
| xquic-client | 40/40 | 40/40 |
| quic-zig | 18/18 | **17/18** |

## WebTransport failures

| Client | Stage | Observation |
|---|---|---|
| moqx, moxygen | HTTP/3 SETTINGS | The initial stream count of `2^62 − 1` exceeded xquic’s `2^60` limit. The connection closed with `H3_SETTINGS_ERROR`. |
| moq-go | CONNECT | The client sent `webtransport`. xquic expected `webtransport-h3` for WebTransport draft-16. |
| moqlivemock | CONNECT | The client reported `H3_MESSAGE_ERROR` with the legacy token enabled. No separate handshake trace was available. |
| imquic | Session setup | `setup-only` failed. The cause remains unconfirmed. |
| quic-zig | Namespace retention | `publish-namespace-multi-publisher-retention` timed out. The cause remains unconfirmed. |

## Test environment
The moq-mbt native QUIC result comes from xRelay `e8d9559`. All other entries come from the [2026-12-21 matrix](https://github.com/WeiStaring/moq-interop-runner/actions/runs/50789393818) on `e7d3df4`.


The runner built xRelay from source on Ubuntu 24.04 (AMD64). Each client defines its own scenarios. Counts include nested TAP checks for media clients. Some clients stop on the first error.

The tested moq-dev-js client only supported WebTransport. The moq-mbt client required native QUIC. The local moqxr image was unavailable.

The run used runner commit `79ccb0c`, which adds only a GitHub Actions workflow to the `d1aa059` revision used below. The report uses `target_version: draft-18` for classification. All 30 combinations specify `draft-22` in the `version` field.

## Run the matrix locally

Use Linux AMD64 with Git, Bash, Docker with Compose and Buildx, jq and OpenSSL. First [build xRelay as `xrelay:local`](build-with-docker.md#prepare-dependencies) at the revision you want to test. In a fresh directory, run the following commands. The pinned fork contains the xRelay adapter.

```bash
git clone https://github.com/WeiStaring/moq-interop-runner.git
cd moq-interop-runner
git checkout --detach d1aa059ade0f500d769e9543deee9a755433d2b2
sed '1s|^FROM .*|FROM xrelay:local|' adapters/xrelay/Dockerfile.relay |
  docker build --pull=false -t xrelay-interop:latest -f - adapters/xrelay
./generate-certs.sh ./certs
jq -r '.implementations[] | select(.draft_versions | index("draft-22")) |
  .roles.client.docker.image // empty' implementations.json |
  grep '^ghcr.io/' | sort -u | while read -r image; do
    docker pull "$image" || echo "Unavailable: $image" >&2
  done
./run-interop-tests.sh --docker-only --relay xrelay
```

Add `--client aiomoqt` to the last command to test one client on both endpoints. Inspect `results/*/summary.json` and the adjacent client logs. Record the xRelay commit and client image digests with each report. Client tags can change, so a later run may exercise different versions.

## Related documentation

The [moq-interop-runner](https://github.com/englishm/moq-interop-runner) matrix tests native QUIC and WebTransport. For xRelay's supported features and connection settings, see [Client access](GettingStarted.md#client-access-and-protocol-versions). The [repository tests](../tests/interop/README.md) cover a separate set of scenarios.
