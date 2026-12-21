#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
set -euo pipefail

port=${1:-8800}
reports=${RELAY_INTEROP_REPORT_DIR:-build_test_result/interop}
mkdir -p "$reports"
cases=(setup-only announce-only announce-subscribe namespace-discovery
       publish-track-only publish-track-subscribe data-subgroup-basic rendezvous-timeout fetch join)
failed=0
for scheme in moqt https; do
    for name in "${cases[@]}"; do
        report="$reports/$scheme-$name.tap"
        echo "Running $scheme $name"
        if ! timeout 30s python3 -m aiomoqt.tools.moq_interop_client \
            --draft 22 --relay "$scheme://127.0.0.1:$port/moq" --tls-disable-verify \
            --test "$name" > "$report" ||
            ! grep -Fxq "ok 1 - $name" "$report" ||
            ! grep -Fq 'moqt_version: "moqt-22"' "$report"; then
            cat "$report"
            echo "FAILED $scheme $name" >&2
            failed=$((failed + 1))
        fi
    done
done
echo "draft-22 interop: $failed failures in $((2 * ${#cases[@]})) tests"
exit "$failed"
