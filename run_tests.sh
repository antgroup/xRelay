#!/usr/bin/env bash

set -euo pipefail

root=$(cd "$(dirname "$0")" && pwd)
scope=${1:-}
jobs=${RELAY_TEST_JOBS:-$(nproc)}
report_root=${RELAY_TEST_REPORT_ROOT:-${root}/build_test_result}

integration_build_dir=${RELAY_INTEGRATION_BUILD_DIR:-${root}/build/tests/integration}
integration_report_dir=${RELAY_INTEGRATION_REPORT_DIR:-${report_root}/integration}
integration_server_addr=${RELAY_INTEGRATION_SERVER_ADDR:-127.0.0.1}
integration_server_port=${RELAY_INTEGRATION_SERVER_PORT:-}
integration_duration=${RELAY_INTEGRATION_DURATION:-10}
integration_relay_bin=${root}/build/relay
integration_relay_pid=
integration_runtime_dir=
integration_relay_log=

cleanup_integration_relay() {
    local test_status=$?
    local server_status=0
    if [ -n "${integration_relay_pid}" ]; then
        if kill -0 "${integration_relay_pid}" 2>/dev/null; then
            kill "${integration_relay_pid}" 2>/dev/null || true
        fi
        wait "${integration_relay_pid}" || server_status=$?
        if [ "$server_status" -ne 0 ]; then
            echo "Relay exited with status ${server_status}; see ${integration_relay_log}" >&2
            if [ "$test_status" -eq 0 ]; then
                test_status=$server_status
            fi
        fi
    fi
    # Preserve runtime files and propagate server sanitizer/teardown failures.
    exit "$test_status"
}

trap cleanup_integration_relay EXIT
trap 'exit 130' INT TERM

usage() {
    cat <<USAGE
Usage: $0 <unit|integration|all>

  unit         Build and run GTest unit tests with ASAN and coverage
  integration  Build and run raw QUIC and WebTransport MoQ E2E tests
  all          Run unit tests first, then integration tests

Common environment variables:
  RELAY_TEST_JOBS                     default: nproc
  RELAY_TEST_REPORT_ROOT              default: build_test_result

Unit environment variables:
  CODE_WORKSPACE                      default: repository root
  RELAY_TEST_BUILD_DIR                default: build/tests/unit under CODE_WORKSPACE
  RELAY_UNIT_REPORT_DIR               default: gtest under RELAY_TEST_REPORT_ROOT

Integration environment variables:
  RELAY_INTEGRATION_SERVER_ADDR      default: 127.0.0.1
  RELAY_INTEGRATION_SERVER_PORT      existing Relay port; unset starts a local
                                     Relay on a dynamically allocated port
  RELAY_INTEGRATION_DURATION         default: 10
  RELAY_INTEGRATION_BUILD_DIR        default: build/tests/integration
  RELAY_INTEGRATION_REPORT_DIR       default: build_test_result/integration

The test starts a local Relay with a direct QUIC listener and no client authentication.
USAGE
}

if [ $# -ne 1 ]; then
    usage >&2
    exit 2
fi

run_unit_tests() (
    local workspace=${CODE_WORKSPACE:-${root}}
    local build_dir=${RELAY_TEST_BUILD_DIR:-${workspace}/build/tests/unit}
    local report_dir=${RELAY_UNIT_REPORT_DIR:-${report_root}/gtest}
    local junit_file=${report_dir}/TEST-relay.xml
    local test_status=0

    export GTEST_COLOR=1
    export CTEST_OUTPUT_ON_FAILURE=1

    echo "[TEST] Running unit tests"
    mkdir -p "${report_dir}"
    rm -f "${junit_file}"

    if ! ctest --help 2>&1 | grep -- "--output-junit" >/dev/null; then
        echo "ctest --output-junit is required to generate the CI test report" >&2
        return 2
    fi

    cmake -S "${workspace}/tests/unit" -B "${build_dir}" \
        -DENABLE_ASAN=ON \
        -DENABLE_COVERAGE=ON || return 1
    cmake --build "${build_dir}" \
        --target relay_protocol_tests \
        --parallel "${jobs}" || return 1
    ctest --test-dir "${build_dir}" \
        --output-on-failure \
        --no-tests=error \
        --output-junit "${junit_file}" || test_status=$?

    echo "[TEST] Unit JUnit: ${junit_file}"
    return "$test_status"
)

udp_port_is_listening() {
    local port=$1
    ss -H -lun "( sport = :${port} )" 2>/dev/null | grep -q .
}

pick_free_udp_port() {
    local port

    if ! command -v python3 >/dev/null 2>&1; then
        echo "python3 is required to allocate an integration-test port" >&2
        return 1
    fi
    if ! command -v ss >/dev/null 2>&1; then
        echo "ss is required to verify the integration-test port" >&2
        return 1
    fi

    for _ in $(seq 1 10); do
        port=$(python3 -c 'import socket; s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()')
        if ! udp_port_is_listening "${port}"; then
            echo "${port}"
            return 0
        fi
    done

    echo "failed to allocate a free UDP port" >&2
    return 1
}

start_integration_relay() {
    local config_file

    if [ -n "${integration_server_port}" ]; then
        echo "[TEST] Using external Relay on ${integration_server_addr}:${integration_server_port}"
        return 0
    fi
    if [ "${integration_server_addr}" != "127.0.0.1" ]; then
        echo "RELAY_INTEGRATION_SERVER_PORT is required for a non-local Relay" >&2
        return 2
    fi
    if [ ! -x "${integration_relay_bin}" ]; then
        echo "Relay binary not found: ${integration_relay_bin}" >&2
        echo "Build Relay before running integration tests" >&2
        return 2
    fi
    if [ ! -f "${root}/etc/relay_example.cfg" ] || ! command -v openssl >/dev/null 2>&1; then
        echo "Relay test runtime inputs are incomplete" >&2
        return 2
    fi
    if ! integration_server_port=$(pick_free_udp_port); then
        return 2
    fi

    integration_runtime_dir=$(mktemp -d "${integration_report_dir}/runtime.XXXXXX")
    mkdir -p "${integration_runtime_dir}/build" \
        "${integration_runtime_dir}/etc" \
        "${integration_runtime_dir}/log" \
        "${integration_runtime_dir}/cert"
    # Generate a certificate solely for this isolated test instance.
    openssl req -x509 -newkey rsa:2048 -nodes -days 1 \
        -subj /CN=localhost \
        -keyout "${integration_runtime_dir}/cert/certificate.key" \
        -out "${integration_runtime_dir}/cert/certificate.pem" \
        > "${integration_report_dir}/certificate-generation.log" 2>&1
    config_file=${integration_runtime_dir}/etc/relay.cfg
    sed -E '/^[[:space:]]*Quic = \{/,/^[[:space:]]*\};/s/threads = [0-9]+;/threads = 2;/' "${root}/etc/relay_example.cfg" > "${config_file}"

    integration_relay_log=${integration_report_dir}/relay.log
    launch_integration_relay
}

launch_integration_relay() {
    echo "[TEST] Starting isolated Relay on ${integration_server_addr}:${integration_server_port}"
    (
        cd "${integration_runtime_dir}/build"
        exec "${integration_relay_bin}" \
            --port "${integration_server_port}" \
            --wsPort 0 \
            --relayId "relay_integration_$$" \
            --ip "${integration_server_addr}"
    ) > "${integration_relay_log}" 2>&1 &
    integration_relay_pid=$!

    for _ in $(seq 1 50); do
        if udp_port_is_listening "${integration_server_port}"; then
            echo "[TEST] Isolated Relay started (PID: ${integration_relay_pid})"
            return 0
        fi
        if ! kill -0 "${integration_relay_pid}" 2>/dev/null; then
            break
        fi
        sleep 0.1
    done

    echo "Relay failed to start; see ${integration_relay_log}" >&2
    tail -80 "${integration_relay_log}" >&2 || true
    return 1
}

run_integration_tests() {
    if ! ctest --help 2>&1 | grep -- "--output-junit" >/dev/null; then
        echo "ctest --output-junit is required" >&2
        return 2
    fi

    mkdir -p "${integration_report_dir}"
    local junit_file=${integration_report_dir}/TEST-relay-integration.xml
    rm -f "${junit_file}"

    start_integration_relay

    echo "[TEST] Running integration tests against ${integration_server_addr}:${integration_server_port}"
    local smoke_asan=${ENABLE_ASAN:-OFF}
    if [ -z "${ENABLE_ASAN+x}" ] &&
       grep -q '^CMAKE_C_FLAGS:STRING=.*fsanitize=address' "${root}/build_deps/xquic-build/CMakeCache.txt"; then
        smoke_asan=ON
    fi
    local test_local_shards=OFF
    if [ -n "${integration_relay_pid}" ]; then
        test_local_shards=ON
    fi
    cmake -S "${root}/tests/integration" -B "${integration_build_dir}" \
        -DENABLE_ASAN="${smoke_asan}" \
        -DRELAY_INTEGRATION_SERVER_ADDR="${integration_server_addr}" \
        -DRELAY_INTEGRATION_SERVER_PORT="${integration_server_port}" \
        -DRELAY_INTEGRATION_DURATION="${integration_duration}" \
        -DRELAY_TEST_LOCAL_SHARDS="${test_local_shards}"
    cmake --build "${integration_build_dir}" \
        --target stress_pubsub_client \
        --parallel "${jobs}"
    ctest --test-dir "${integration_build_dir}" \
        -L integration \
        --output-on-failure \
        --no-tests=error \
        --output-junit "${junit_file}"

    if [ -n "${integration_relay_pid}" ]; then
        local client=${integration_build_dir}/stress_pubsub_client
        local ticket=${integration_runtime_dir}/ticket
        "${client}" -p "${integration_server_port}" -s "${ticket}"
        kill "${integration_relay_pid}"
        wait "${integration_relay_pid}"
        integration_relay_pid=
        integration_relay_log=${integration_report_dir}/relay-restarted.log
        launch_integration_relay
        "${client}" -p "${integration_server_port}" -o "${ticket}"
        echo "[TEST] Restart rejected the old ticket and the resumed client published successfully"
    fi
    echo "[TEST] Integration JUnit: ${junit_file}"
}

case "${scope}" in
    unit)
        run_unit_tests
        ;;
    integration)
        run_integration_tests
        ;;
    all)
        run_unit_tests
        run_integration_tests
        ;;
    -h|--help)
        usage
        ;;
    *)
        usage >&2
        exit 2
        ;;
esac
