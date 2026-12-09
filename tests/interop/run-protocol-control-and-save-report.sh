#!/usr/bin/env bash

set -uo pipefail

client="${PROTOCOL_CLIENT:?PROTOCOL_CLIENT is required}"
report="/results/protocol_control_${client}_report_$(date -u +%Y%m%d_%H%M%S).txt"

case "${client}" in
    cloudflare)
        client_command=(/app/entrypoint.sh)
        ;;
    aiomoqt)
        client_command=(/usr/local/bin/moq-interop-client --draft 14)
        ;;
    moxygen)
        client_command=(/usr/local/bin/moq_interop_client)
        ;;
    *)
        echo "Unknown protocol client: ${client}" >&2
        exit 2
        ;;
esac

set +e
"${client_command[@]}" 2>&1 \
    | sed $'s/\033\\[[0-9;]*[[:alpha:]]//g' \
    | tee "${report}"
test_status=${PIPESTATUS[0]}
set -e

cp "${report}" "/results/protocol-control-${client}-report.txt"
echo "Current report: build_test_result/interop/protocol-control-${client}-report.txt"

exit "${test_status}"
