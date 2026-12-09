#!/usr/bin/env bash

set -uo pipefail

marker=$(mktemp)
touch "${marker}"

set +e
/opt/moq/conformance/run_conformance.sh "$@"
test_status=$?
set -e

latest_report=$(find /results \
    -maxdepth 1 \
    -type f \
    -name 'moqtest_conformance_report_*.txt' \
    -newer "${marker}" \
    -print | sort | tail -n 1)
rm -f "${marker}"

if [ -z "${latest_report}" ]; then
    echo "OpenMOQ did not generate a conformance report" >&2
    exit "${test_status:-1}"
fi

cp "${latest_report}" /results/object-forwarding-report.txt
echo "Current report: build_test_result/interop/object-forwarding-report.txt"

exit "${test_status}"
