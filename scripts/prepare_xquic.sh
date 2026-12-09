#!/usr/bin/env bash
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
upstream=${root}/third_party/xquic
destination=${root}/build_deps/xquic-src
revision=$(git -C "$upstream" rev-parse HEAD)

if ! git -C "$upstream" diff --quiet HEAD --; then
    echo "xquic has tracked local changes; preserve or resolve them before preparing public sources" >&2
    exit 1
fi
if [ -f "$destination/.xrelay-source" ] && [ "$(cat "$destination/.xrelay-source")" = "$revision" ]; then
    exit 0
fi
mkdir -p "${root}/build_deps"
temporary=$(mktemp -d "${root}/build_deps/xquic-src.XXXXXX")
trap 'rm -rf -- "$temporary"' EXIT
git -C "$upstream" archive --format=tar HEAD | tar xf - -C "$temporary"
test -f "$temporary/include/xquic/xqc_webtransport.h" \
    || { echo "Pinned xquic source does not contain WebTransport" >&2; exit 1; }
printf '%s\n' "$revision" > "$temporary/.xrelay-source"
if [ -e "$destination" ]; then
    if [ ! -f "$destination/.xrelay-source" ]; then
        echo "Refusing to replace an unmanaged source directory: $destination" >&2
        exit 1
    fi
    rm -rf -- "$destination"
fi
mv "$temporary" "$destination"
trap - EXIT
