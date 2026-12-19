#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
set -euo pipefail

port=${1:-8800}
reports=${RELAY_INTEROP_REPORT_DIR:-build_test_result/interop}
mkdir -p "$reports"

# Pin the linux/amd64 manifests. The moq-go build offers only moqt-22.
moq_go=ghcr.io/englishm/moq-interop-runner-moq-go-client@sha256:65250a3262620d4ca02eef97f69e1e784dc4da1a37a4e48e9e41249d4364453c
moqx=ghcr.io/openmoq/moqx-interop-client@sha256:d6a5b6ba9b02a830b094c8c01ec7ef9dd082aa7796031b9e2e6d83912e0ce8d0
moxygen=ghcr.io/facebookexperimental/moxygen-interop-client@sha256:ae9b4af3801fc6dc0888aae35b6018169b35f3e9bf9c3301a7b5845c3e0eab5b

go_cases=(setup-only announce-only publish-namespace-done subscribe-namespace-lifecycle
          subscribe-error rendezvous-timeout announce-subscribe subscribe-before-announce)
cpp_cases=(setup-only announce-only subscribe-error announce-subscribe publish-namespace-done
           publish-namespace-multi-publisher-retention subscribe-before-announce)

check_tap() {
    local report=$1
    shift
    local i=0 name
    grep -Fxq "1..$#" "$report" || return 1
    [[ $(grep -c "^ok " "$report") == "$#" ]] || return 1
    for name in "$@"; do
        i=$((i + 1))
        grep -Fxq "ok $i - $name" "$report" || return 1
    done
    ! grep -Eq '^(not ok |Bail out!)' "$report"
}

run_client() {
    local client=$1 image=$2 report="$reports/$1-moqt.tap"
    local cases=("${go_cases[@]}") args=()
    if [[ "$client" != moq-go ]]; then
        cases=("${cpp_cases[@]}")
        args=(--versions=22 --logtostderr)
    fi

    echo "Running $client over native QUIC"
    if ! timeout -k 10s 180s docker run --rm --platform linux/amd64 --network host \
        -e "RELAY_URL=moqt://127.0.0.1:$port/moq" -e TLS_DISABLE_VERIFY=1 \
        "$image" "${args[@]}" > "$report" ||
        ! check_tap "$report" "${cases[@]}" ||
        [[ "$client" != moq-go && $(grep -Fxc '  negotiated_version: draft-22' "$report") != "${#cases[@]}" ]]; then
        cat "$report"
        echo "FAILED $client over native QUIC" >&2
        return 1
    fi
    grep '^ok ' "$report"
}

failed=0
run_client moq-go "$moq_go" || failed=1
run_client moqx "$moqx" || failed=1
run_client moxygen "$moxygen" || failed=1
exit "$failed"
