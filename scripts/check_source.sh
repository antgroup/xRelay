#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

if (( $# > 2 )); then
    echo "Usage: $0 [base-ref [head-ref]]" >&2
    exit 2
fi

base_ref=${1:-HEAD}
head_ref=${2:-}
formatter=${CLANG_FORMAT:-clang-format}
format_version=$("$formatter" --version)
if [[ $format_version != *"version 22.1.1"* ]]; then
    echo "Expected clang-format 22.1.1, found: $format_version" >&2
    exit 1
fi

is_own_source() {
    case $1 in
        src/util/json/*) return 1 ;;
        src/*|tests/*)
            case $1 in
                *.c|*.cpp|*.h|*.hpp) return 0 ;;
            esac
            ;;
    esac
    return 1
}

own_sources=()
while IFS= read -r -d '' file; do
    if [[ -f "$file" ]] && is_own_source "$file"; then
        own_sources+=("$file")
    fi
done < <(git ls-files -z -- src tests)

header_failed=0
for file in "${own_sources[@]}"; do
    if ! head -n 5 "$file" | grep -q '^// SPDX-License-Identifier: MIT$'; then
        echo "Missing MIT SPDX header: $file" >&2
        header_failed=1
    fi
done
if (( header_failed )); then
    exit 1
fi

diff_args=("$base_ref")
if [[ -n $head_ref ]]; then
    diff_args+=("$head_ref")
fi
changed_sources=()
# Detect unchanged renames across the repository before filtering owned paths.
while IFS= read -r -d '' file; do
    if is_own_source "$file"; then
        changed_sources+=("$file")
    fi
done < <(git diff --name-only -z --find-renames=100% --diff-filter=ACM "${diff_args[@]}")

if (( ${#changed_sources[@]} )); then
    format_status=0
    format_diff=$(git clang-format --quiet --binary "$formatter" --diff "${diff_args[@]}" -- "${changed_sources[@]}") || format_status=$?
    if (( format_status > 1 )); then
        if [[ -n $format_diff ]]; then printf '%s\n' "$format_diff" >&2; fi
        echo "git clang-format failed with status ${format_status}" >&2
        exit "$format_status"
    fi
    if [[ -n $format_diff ]]; then
        printf '%s\n' "$format_diff" >&2
        echo "Changed source lines need clang-format 22.1.1" >&2
        exit 1
    fi
    if (( format_status )); then
        echo "git clang-format failed with status ${format_status}" >&2
        exit "$format_status"
    fi
fi

echo "Source headers and changed-line formatting passed (${#own_sources[@]} owned source files)."
