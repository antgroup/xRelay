# Source notices and formatting

xRelay-owned C and C++ files under `src/` and `tests/` carry
`// SPDX-License-Identifier: MIT`. The project's copyright and full MIT license
text are in the root `LICENSE`.

The Bwar/CJsonObject files in `third_party/json/` retain their upstream attribution,
license, and provenance in `third_party/json/ORIGIN.md`. Dependencies under
`third_party/` retain their own notices.

## Format baseline

The first public commit establishes the format baseline without mass
reformatting. On that commit CI checks SPDX headers in all project-owned C/C++
source files. Once a comparison commit exists, CI checks new and modified
C/C++ lines against the repository's `.clang-format` using clang-format 22.1.1.
Supply the exact formatter through `CLANG_FORMAT` if needed.

```bash
CLANG_FORMAT=clang-format-22 ./scripts/check_source.sh
```

This checks the SPDX header in all tracked xRelay-owned C and C++ files and
the formatting of source lines changed since `HEAD`. Unchanged file moves
receive the header check. To check a commit range, pass its base and head refs:

```bash
CLANG_FORMAT=clang-format-22 ./scripts/check_source.sh BASE HEAD
```

When changing source, format the edited lines and run the checker before
submitting the change.
