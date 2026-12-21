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

## Code organization

Keep related code easy to find and read in the order it runs.

### Naming

When adding a method or field, look for the closest equivalent in the same
class first, then in the surrounding module. Reuse its terminology, verb
patterns, capitalization and field suffixes where they convey the same meaning.
Consistent names help readers recognize related operations and state.

For example, `Session` uses `onSubscribe` and `onFetch` for incoming requests,
and `sendSubscribe` and `sendFetch` for outgoing requests. Follow the same
`on…` and `send…` distinction for similar operations. For related fields,
follow local conventions such as `localRole_` and `remoteRole_`.

### Methods

- Group methods by responsibility and follow the main call flow within each
  group. Keep overloads and paired operations together. Place helpers near
  the operations they support.
- Keep declarations in `.h` files and definitions in `.cpp` files in the same
  relative order within each group, respecting access levels.
- Place new methods in the relevant group instead of appending them to the
  end of the file.

### Fields

- Keep fields separate from method declarations. Group fields that describe
  related state. A useful reading order is identity, lifecycle, domain state
  and supporting resources.
- Preserve initialization and lifetime dependencies. C++ initializes members
  in declaration order and destroys them in reverse order. Keep constructor
  initializer lists in declaration order.

### Reordering existing code

Preserve access levels and move comments with the declarations or definitions
they describe. Keep edits local and avoid unrelated reordering. Commit
ordering-only changes separately from behavior changes.
