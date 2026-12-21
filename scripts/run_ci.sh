#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
if [ "$#" -gt 1 ] || { [ "$#" -eq 1 ] && [ "$1" != "--integration" ]; }; then
    echo "Usage: $0 [--integration]" >&2
    exit 2
fi

export BUILD_TESTING=ON
export BUILD_MODE=${BUILD_MODE:-debug}
export ENABLE_ASAN=${ENABLE_ASAN:-ON}
export JOBS=${JOBS:-2}
export RELAY_JOBS=${RELAY_JOBS:-$JOBS}
export RELAY_TEST_JOBS=${RELAY_TEST_JOBS:-$JOBS}

./build.sh
cmake --build build --target relay_lifecycle_tests --parallel "$RELAY_JOBS"
ctest --test-dir build -L unit-lifecycle --output-on-failure --no-tests=error
./run_tests.sh unit

if [ "${1:-}" = "--integration" ]; then
    node --test tests/integration/transport/WebSocketMoqClientTest.js
    python3 tests/integration/transport/RunTransportIntegration.py
    ./run_tests.sh integration
fi
