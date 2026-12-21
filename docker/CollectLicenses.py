#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Package the pinned runtime dependencies' existing licenses and notices."""
from pathlib import Path
import shutil
import sys

root = Path(__file__).resolve().parent.parent
destination = Path(sys.argv[1])
destination.mkdir(parents=True, exist_ok=True)

licenses = {
    "LICENSE": "xRelay.LICENSE",
    "build_deps/xquic-src/LICENSE": "xquic.LICENSE",
    "third_party/boringssl/LICENSE": "BoringSSL.LICENSE",
    "build_deps/libwebsockets-src/LICENSE": "libwebsockets.LICENSE",
    "third_party/libconfig/COPYING.LIB": "libconfig.COPYING.LIB",
    "third_party/spdlog/LICENSE": "spdlog.LICENSE",
    "third_party/json/LICENSE.CJsonObject": "CJsonObject.LICENSE",
    "docs/Dependencies.md": "Dependencies.md",
}
for source, name in licenses.items():
    shutil.copyfile(root / source, destination / name)

headers = {
    "third_party/libconfig/lib/libconfigcpp.cc": "libconfig.COPYRIGHT",
    "build_deps/xquic-src/src/transport/xqc_conn.c": "xquic.COPYRIGHT",
    "third_party/spdlog/include/spdlog/fmt/bundled/format.h": "fmt.LICENSE",
    "third_party/json/cJSON.c": "cJSON.LICENSE",
    "build_deps/libwebsockets-src/lib/misc/sha-1.c": "libwebsockets-sha1.LICENSE",
    "build_deps/libwebsockets-src/lib/misc/ieeehalfprecision.c": "libwebsockets-ieeehalfprecision.LICENSE",
}
for source, name in headers.items():
    data = (root / source).read_bytes().lstrip()
    if not data.startswith(b"/*") or b"*/" not in data:
        raise ValueError(f"Expected an upstream notice at the start of {source}")
    (destination / name).write_bytes(data[:data.index(b"*/") + 2] + b"\n")

for dependency in ("build_deps/xquic-src", "third_party/boringssl", "build_deps/libwebsockets-src"):
    notice = root / dependency / "NOTICE"
    if notice.exists():
        shutil.copyfile(notice, destination / f"{Path(dependency).name}.NOTICE")
