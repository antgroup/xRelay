#!/bin/sh
set -eu

cd "$(dirname "$0")/.."
version="$(cat VERSION)"
numeric='(0|[1-9][0-9]*)'
prerelease='(0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*)'
metadata='[0-9A-Za-z-]+'
semver="^${numeric}\.${numeric}\.${numeric}(-${prerelease}(\.${prerelease})*)?(\+${metadata}(\.${metadata})*)?$"
if [ "$(printf '%s\n' "$version" | wc -l)" -ne 1 ] ||
   ! printf '%s\n' "$version" | LC_ALL=C grep -Eq "$semver"; then
    echo "Invalid release version in VERSION" >&2
    exit 1
fi

if [ -n "${XRELAY_GIT_SHA:-}" ]; then
    git_sha="$XRELAY_GIT_SHA"
else
    if [ "$(git rev-parse --show-toplevel 2>/dev/null || true)" != "$(pwd -P)" ]; then
        echo "Git metadata is unavailable; set XRELAY_GIT_SHA to the source commit" >&2
        exit 1
    fi
    git_sha="$(git rev-parse HEAD)"
    if ! git diff-index --quiet HEAD --; then
        git_sha="${git_sha}-dirty"
    fi
fi
if [ "$(printf '%s\n' "$git_sha" | wc -l)" -ne 1 ] ||
   ! printf '%s\n' "$git_sha" | LC_ALL=C grep -Eq '^[0-9a-f]{40}(-dirty)?$'; then
    echo "XRELAY_GIT_SHA must be a full commit SHA, optionally followed by -dirty" >&2
    exit 1
fi
build_date="$(date -u '+%Y-%m-%dT%H:%M:%SZ')"

cat > src/Version.c <<EOF
const char *relay_build_version = "${version}";
const char *relay_build_git_sha = "${git_sha}";
const char *relay_build_git_time = "${build_date}";
EOF
