# Dependency provenance

The server uses public `alibaba/xquic` and BoringSSL sources. xRelay enables
the upstream native WebTransport implementation with `XQC_ENABLE_WEBTRANSPORT=ON`.

| Dependency | Pinned source / provenance |
| --- | --- |
| xquic | `https://github.com/alibaba/xquic.git`, branch `main`, pinned `5d440dde4123dd68c3add34dfd1f0924d8764d78`, Apache-2.0 |
| WebTransport | Native HTTP/3 implementation in the pinned xquic source. See [the upstream WebTransport notes](https://github.com/alibaba/xquic/blob/5d440dde4123dd68c3add34dfd1f0924d8764d78/harness/spec/webtransport/protocol.md). |
| BoringSSL | `https://github.com/google/boringssl.git`, `b6eec48a579eff1abe70ce6d480a017d6ca3a32c`; retain upstream license |
| libwebsockets | Public `warmcat/libwebsockets`, v5.1.0 (`5f39aa483715b813f4d85a692fcb361b5d8d0c1b`), MIT and upstream notices. |
| GoogleTest | Public `google/googletest`, release-1.12.1 (`58d77fa8`); tests only |
| libconfig++ | [hyperrealm/libconfig](https://github.com/hyperrealm/libconfig/tree/a211339ea575bb1253e3e24eee47089249f6bda1), v1.8.3 (`a211339ea575bb1253e3e24eee47089249f6bda1`), LGPL-2.1-or-later. Built as a static library for the relay configuration parser. |
| pthread | System threading library |
| spdlog / bundled fmt | Vendored spdlog 1.15.2 / fmt 11.1.4 headers; included LICENSE and fmt notices retained |
| cJSON / CJsonObject | Bwar/CJsonObject `v1.5.1`, pinned `5189529075e5992226f19164428114630b0b77c4`. Four source files match upstream after line-ending and trailing-whitespace normalization. xRelay retains the [source provenance](../third_party/json/ORIGIN.md), [Bwar MIT license](../third_party/json/LICENSE.CJsonObject) and Dave Gamble's notices in the cJSON source files. |

`scripts/prepare_xquic.sh` exports the exact gitlink into `build_deps/xquic-src`.
`.xrelay-source` records the upstream revision. The pinned source includes
the fixes for [TLS ticket key rotation](https://github.com/alibaba/xquic/pull/1313)
and [cached transport parameter parsing](https://github.com/alibaba/xquic/pull/1322).
The smoke client uses xquic and Relay's MoQ codecs directly.

The [interoperability tests](../tests/interop/README.md) use aiomoqt and
aiopquic pinned in the [Docker workflow](../.github/workflows/docker-smoke.yml).
The [native QUIC runner](../tests/interop/run-quic.sh) pins the linux/amd64
client images for moq-go, moqx and moxygen by SHA-256 digest.

`scripts/prepare_libwebsockets.sh` exports the pinned source into
`build_deps/libwebsockets-src` and records its revision in `.xrelay-source`.
WS/WSS links against the same BoringSSL as QUIC/WebTransport.

The project uses the [MIT license](../LICENSE). Third-party sources retain
their own licenses and copyright notices. Preserve the applicable upstream notices
when distributing source or binaries.

For dependency upgrades, select a published upstream commit, update the submodule
gitlink and this inventory, then validate builds and real QUIC and WebTransport
delivery from a fresh checkout.
