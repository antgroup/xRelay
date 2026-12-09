# syntax=docker/dockerfile:1.7

ARG UBUNTU_VERSION=22.04

FROM ubuntu:${UBUNTU_VERSION} AS build-env

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y --no-install-recommends \
        build-essential \
        ca-certificates \
        cmake \
        git \
        liblzma-dev \
        ninja-build \
        openssl \
        perl \
        pkg-config \
        python3 \
        zlib1g-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /workspace/xRelay


FROM build-env AS dependencies

ARG BUILD_MODE=release
ARG BUILD_JOBS=4

WORKDIR /src

COPY build.sh ./
COPY third_party/boringssl ./third_party/boringssl
COPY build_deps/xquic-src ./build_deps/xquic-src
COPY build_deps/libwebsockets-src ./build_deps/libwebsockets-src
COPY third_party/gtest ./third_party/gtest

# Git metadata and credentials are intentionally excluded from the image.
# Validate the pre-populated submodules before invoking the canonical build.
RUN test "$(uname -m)" = "x86_64" \
    || (echo "xRelay's initial Docker build supports linux/amd64 only" >&2; exit 1)

RUN test -f third_party/boringssl/CMakeLists.txt \
    && test -f build_deps/xquic-src/CMakeLists.txt \
    && test -f build_deps/libwebsockets-src/CMakeLists.txt \
    && test -f third_party/gtest/CMakeLists.txt \
    || (echo "Required submodules are missing; initialize them before docker build" >&2; exit 1)

RUN SKIP_SUBMODULE_UPDATE=1 \
    SKIP_XQUIC_PREPARE=1 \
    SKIP_LWS_PREPARE=1 \
    BUILD_SCOPE=dependencies \
    BUILD_MODE="${BUILD_MODE}" \
    JOBS="${BUILD_JOBS}" \
    ./build.sh


FROM dependencies AS builder

ARG BUILD_MODE=release
ARG RELAY_BUILD_JOBS=4
ARG XRELAY_GIT_SHA

COPY . .
# The build context contains the unconfigured xquic header. Restore the feature
# flags generated for the xquic archive in the dependencies stage.
COPY --from=dependencies /src/build_deps/xquic-src/include/xquic/xqc_configure.h \
    /src/build_deps/xquic-src/include/xquic/xqc_configure.h

RUN python3 docker/CollectLicenses.py /src/build_deps/runtime-licenses

RUN SKIP_SUBMODULE_UPDATE=1 \
    SKIP_XQUIC_PREPARE=1 \
    SKIP_LWS_PREPARE=1 \
    BUILD_SCOPE=relay \
    BUILD_MODE="${BUILD_MODE}" \
    RELAY_JOBS="${RELAY_BUILD_JOBS}" \
    RELAY_BUILD_TARGET=relay \
    XRELAY_GIT_SHA="${XRELAY_GIT_SHA}" \
    ./build.sh

RUN cmake -S tests/integration -B build/tests/integration \
    && cmake --build build/tests/integration \
        --target stress_pubsub_client \
        --parallel "${RELAY_BUILD_JOBS}"


FROM ubuntu:${UBUNTU_VERSION} AS runtime

ENV DEBIAN_FRONTEND=noninteractive
ENV LD_LIBRARY_PATH=/opt/xrelay/lib

RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates \
        libstdc++6 \
        openssl \
        zlib1g \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system xrelay \
    && useradd --system --gid xrelay --home-dir /opt/xrelay xrelay \
    && mkdir -p /opt/xrelay/bin /opt/xrelay/build /opt/xrelay/cert \
        /opt/xrelay/etc /opt/xrelay/lib /opt/xrelay/log \
    && chown -R xrelay:xrelay /opt/xrelay

COPY --from=builder /src/build_deps/runtime-licenses /opt/xrelay/licenses/
COPY --from=builder /src/build/relay /opt/xrelay/bin/relay
COPY --from=builder /src/build/src/quic_server/libQService.so /opt/xrelay/lib/


COPY --from=builder /src/build/tests/integration/stress_pubsub_client /opt/xrelay/bin/
COPY --from=builder --chmod=644 /src/etc/relay_example.cfg /opt/xrelay/etc/relay.cfg
COPY --chmod=755 docker/entrypoint.sh /usr/local/bin/xrelay-entrypoint

USER xrelay
WORKDIR /opt/xrelay/build

EXPOSE 8800/udp

ENTRYPOINT ["xrelay-entrypoint"]
CMD ["--ip", "0.0.0.0", "--port", "8800"]
