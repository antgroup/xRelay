#!/usr/bin/env bash

set -uo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
compose_file="${script_dir}/docker-compose.yml"
clients=(cloudflare aiomoqt moxygen)
failed_clients=()

docker compose -f "${compose_file}" up -d runtime

for client in "${clients[@]}"; do
    service="protocol-control-${client}"
    echo
    echo "=== Running ${service} ==="
    if ! docker compose -f "${compose_file}" run --rm --no-deps "${service}"; then
        failed_clients+=("${client}")
    fi
done

if ((${#failed_clients[@]} > 0)); then
    echo
    echo "Protocol-control failures: ${failed_clients[*]}" >&2
    exit 1
fi

echo
echo "All protocol-control clients passed."
