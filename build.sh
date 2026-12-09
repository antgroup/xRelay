#!/bin/bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR"

# ===== Default parameters =====
BUILD_DIR=build
CPU_JOBS=$(nproc 2>/dev/null || echo 4)
JOBS=${JOBS:-${CPU_JOBS}}
DEFAULT_RELAY_JOBS=${CPU_JOBS}
if [ "${DEFAULT_RELAY_JOBS}" -gt 8 ]; then
    DEFAULT_RELAY_JOBS=8
fi
RELAY_JOBS=${RELAY_JOBS:-${DEFAULT_RELAY_JOBS}}
RELAY_BUILD_TARGET=${RELAY_BUILD_TARGET:-all}
XQUIC_BUILD_TARGETS=${XQUIC_BUILD_TARGETS:-xquic-static}
BUILD_SCOPE=${BUILD_SCOPE:-all}
BUILD_MODE=${BUILD_MODE:-debug}
BUILD_TESTING=${BUILD_TESTING:-OFF}
ENABLE_ASAN=${ENABLE_ASAN:-OFF}
CLEAN_BUILD=false

usage() {
    cat <<USAGE
Usage: $0 [--clean]

By default, reuse all CMake build trees for an incremental build.

Options:
  --clean     Remove Relay, BoringSSL, and xquic build trees first
  -h, --help  Show this help

Environment:
  BUILD_MODE  debug (default) or release
  BUILD_TESTING  ON to configure lifecycle tests (default: OFF)
  ENABLE_ASAN   ON to enable AddressSanitizer (default: OFF)
  JOBS        BoringSSL/xquic parallel jobs (default: nproc)
  RELAY_JOBS  Relay parallel jobs (default: min(nproc, 8))
  RELAY_BUILD_TARGET
              CMake target to build (default: all)
  XQUIC_BUILD_TARGETS
              Space-separated xQUIC targets (default: xquic-static)
  BUILD_SCOPE all (default), dependencies, or relay
  SKIP_SUBMODULE_UPDATE
              Set to 1 when required submodules are already populated
  SKIP_XQUIC_PREPARE
              Set to 1 for a pre-generated build_deps/xquic-src snapshot (Docker)
  SKIP_LWS_PREPARE
              Set to 1 for a pre-generated build_deps/libwebsockets-src snapshot
USAGE
}

while [ $# -gt 0 ]; do
    case "$1" in
        --clean)
            CLEAN_BUILD=true
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            echo "Unknown argument: $1" >&2
            usage >&2
            exit 2
            ;;
    esac
    shift
done

case "${BUILD_SCOPE}" in
    all|dependencies|relay)
        ;;
    *)
        echo "Invalid BUILD_SCOPE: ${BUILD_SCOPE} (expected all, dependencies, or relay)" >&2
        exit 2
        ;;
esac

if [ "${CLEAN_BUILD}" = true ]; then
    echo "[CLEAN] Removing Relay and third-party build trees"
    rm -rf -- \
        "${SCRIPT_DIR}/${BUILD_DIR}" \
        "${SCRIPT_DIR}/third_party/boringssl/build" \
        "${SCRIPT_DIR}/build_deps/xquic-build" \
        "${SCRIPT_DIR}/build_deps/libwebsockets-build"
fi

# ===== Step 0: Fetch required submodules =====
echo ""
if [ "${SKIP_SUBMODULE_UPDATE:-0}" = "1" ]; then
    echo "[0/4] Skipping git submodule update (using populated source tree)."
else
    echo "[0/4] Updating git submodules..."
    git submodule update --init third_party/boringssl third_party/xquic third_party/libwebsockets third_party/libconfig
    case "${BUILD_TESTING^^}" in
        ON|1|YES|TRUE) git submodule update --init third_party/gtest ;;
    esac
fi
if [ "${SKIP_XQUIC_PREPARE:-0}" = "1" ]; then
    test -f build_deps/xquic-src/.xrelay-source \
        && [[ "$(cat build_deps/xquic-src/.xrelay-source)" =~ ^[0-9a-f]{40}$ ]] \
        && test -f build_deps/xquic-src/include/xquic/xqc_webtransport.h \
        || { echo "Exported xquic source is missing or stale; run ./scripts/prepare_xquic.sh first" >&2; exit 1; }
else
    ./scripts/prepare_xquic.sh
fi

if [ "${SKIP_LWS_PREPARE:-0}" = "1" ]; then
    test -f build_deps/libwebsockets-src/.xrelay-source || { echo "Prepared libwebsockets source missing" >&2; exit 1; }
else
    ./scripts/prepare_libwebsockets.sh
fi

case "${BUILD_MODE,,}" in
    release)
        CMAKE_BUILD_TYPE="Release"
        BORINGSSL_C_FLAGS="-fPIC -O2 -DNDEBUG"
        BORINGSSL_CXX_FLAGS="-fPIC -O2 -DNDEBUG"
        ;;
    debug)
        CMAKE_BUILD_TYPE="Debug"
        BORINGSSL_C_FLAGS="-fPIC"
        BORINGSSL_CXX_FLAGS="-fPIC"
        ;;
    *) echo "BUILD_MODE must be debug or release" >&2; exit 2 ;;
esac

if [ "${BUILD_SCOPE}" = "all" ] || [ "${BUILD_SCOPE}" = "dependencies" ]; then
# ===== Step 1: Incrementally build third-party dependencies (BoringSSL + xquic) =====
echo ""
echo "[1/4] Configuring and building third_party dependencies (incremental)..."

# Incrementally build BoringSSL.
cmake -S third_party/boringssl -B third_party/boringssl/build \
      -DBUILD_SHARED_LIBS=0 \
      -DCMAKE_C_FLAGS="${BORINGSSL_C_FLAGS}" \
      -DCMAKE_CXX_FLAGS="${BORINGSSL_CXX_FLAGS}" \
      -DCMAKE_BUILD_TYPE="${CMAKE_BUILD_TYPE}"
cmake --build third_party/boringssl/build --parallel "$JOBS" --target ssl crypto
echo "  -> boringssl done."

# Incrementally build xquic.
XQUIC_SANITIZER_FLAGS=""
case "${ENABLE_ASAN^^}" in
    ON|1|YES|TRUE) XQUIC_SANITIZER_FLAGS="-fsanitize=address -fno-omit-frame-pointer" ;;
esac
cmake -S build_deps/xquic-src -B build_deps/xquic-build \
      -DSSL_TYPE=boringssl \
      -DSSL_PATH="$SCRIPT_DIR/third_party/boringssl" \
      -DSSL_INC_PATH="$SCRIPT_DIR/third_party/boringssl/include" \
      -DSSL_LIB_PATH="$SCRIPT_DIR/third_party/boringssl/build/libssl.a;$SCRIPT_DIR/third_party/boringssl/build/libcrypto.a" \
      -DCMAKE_BUILD_TYPE="$CMAKE_BUILD_TYPE" \
      -DCMAKE_POSITION_INDEPENDENT_CODE=ON \
      -DCMAKE_C_FLAGS="$XQUIC_SANITIZER_FLAGS" \
      -DCMAKE_CXX_FLAGS="$XQUIC_SANITIZER_FLAGS" \
      -DCMAKE_SHARED_LINKER_FLAGS="$XQUIC_SANITIZER_FLAGS" \
      -DCMAKE_EXE_LINKER_FLAGS="$XQUIC_SANITIZER_FLAGS" \
      -DXQC_ENABLE_TESTING=OFF \
      -DXQC_ENABLE_WEBTRANSPORT=ON \
      -DXQC_SUPPORT_SENDMMSG_BUILD=ON \
      -DXQC_ENABLE_EVENT_LOG=ON \
      -DXQC_ENABLE_BBR2=ON \
      -DXQC_ENABLE_RENO=ON \
      -DXQC_ENABLE_FEC=ON \
      -DXQC_ENABLE_PKM=ON \
      -DXQC_ENABLE_XOR=ON \
      -DXQC_ENABLE_RSC=ON
read -r -a XQUIC_TARGETS <<< "${XQUIC_BUILD_TARGETS}"
cmake --build build_deps/xquic-build --parallel "$JOBS" --target "${XQUIC_TARGETS[@]}"

echo "  -> xquic done."
fi

if [ "${BUILD_SCOPE}" = "dependencies" ]; then
    echo "  -> dependency-only build complete."
    exit 0
fi

# ===== Step 2: Configure CMake =====
echo ""
echo "[2/4] Running cmake..."

cmake -B "$BUILD_DIR" -S . -DCMAKE_BUILD_TYPE="$CMAKE_BUILD_TYPE" \
      -DBUILD_TESTING="$BUILD_TESTING" -DENABLE_ASAN="$ENABLE_ASAN"

# ===== Step 3: Build =====
echo ""
echo "[3/4] Building Relay target: $RELAY_BUILD_TARGET"
cmake --build "$BUILD_DIR" \
      --target "$RELAY_BUILD_TARGET" \
      --parallel "$RELAY_JOBS"


echo ""
echo "=========================================="
echo " Build complete!"
echo "=========================================="
echo "  target:        $RELAY_BUILD_TARGET"
if [ -f "$BUILD_DIR/relay" ]; then
    echo "  relay:         $BUILD_DIR/relay"
fi

echo "  jobs:          deps=$JOBS relay=$RELAY_JOBS"
echo "=========================================="
