# Contributing

English | [简体中文](CONTRIBUTING.zh-CN.md)

Thank you for contributing to xRelay. Read the [README](README.md) to check
whether your change fits the supported workflows. Everyone who participates is
expected to follow the [code of conduct](CODE_OF_CONDUCT.md).

## Issues and changes

- For ordinary bugs, provide the runtime environment, reproduction steps,
  expected and actual results, and logs with keys, addresses and personal
  information removed.
- When proposing new behavior, explain the problem it solves and its impact on
  existing protocols, configuration or operating constraints.
- Follow the [code organization guidelines](docs/SourceStyle.md#code-organization)
  when naming and arranging methods and fields.
- Keep each pull request focused on one problem where possible. Describe the
  changes, validation methods and results. Update related documentation when
  changing user-visible behavior.
- Do not commit certificates, private keys, internal addresses, build artifacts
  or third-party source that has not been authorized for distribution.
- Report vulnerabilities privately following the [security policy](SECURITY.md),
  rather than opening a public issue.

## Branch names

Start from an up-to-date `main`. Choose a recommended prefix based on the change.

- `dev/<feature>` for a new feature.
- `fix/<function-or-module>` for a bug fix.
- `refactor/<function-or-module>` for restructuring code without changing its behavior.
- `perf/<optimization>` for a performance improvement.
- `doc/<documentation>` for a documentation change.

## Commit messages

Use `fix(scope): ...` for bug fixes and `feat(scope): ...` for new functionality.
Use the affected module or area as the scope, and write a short English summary.

```text
fix(moq): prefer exact namespace publishers
feat(interop): add WebTransport coverage
```

## Build and validation

Install dependencies and build on Linux following the [quick start](docs/GettingStarted.md).
Source dependencies, including xquic with WebTransport support, are fetched
from pinned public repository revisions.

```bash
./scripts/run_ci.sh --integration
```

This command builds the project and runs unit tests and local network delivery
tests. Documentation-only changes do not require a rebuild. For code changes,
run checks appropriate to their impact and note any checks you did not run in
the pull request.

Project-owned C/C++ files use MIT SPDX notices and clang-format 22.1.1.
See the [format baseline](docs/SourceStyle.md#format-baseline). Format the
lines you change, then run:

```bash
CLANG_FORMAT=/path/to/clang-format-22.1.1 ./scripts/check_source.sh
```

Preserve upstream licenses and copyright notices in third-party sources.
