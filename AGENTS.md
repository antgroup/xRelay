# xRelay Agent Guide

## Before changing code

- Check the current worktree, branch, and Git status. Preserve existing changes.
- Read [README.md](README.md) for xRelay's supported workflows and
  [CONTRIBUTING.md](CONTRIBUTING.md) for contribution expectations.
- Follow the current code and tests. For protocol changes, read the relevant
  [MoQT draft-22 section](https://datatracker.ietf.org/doc/html/draft-ietf-moq-transport-22)
  and check the transport behavior documented in the
  [client access guide](docs/GettingStarted.md#client-access-and-protocol-versions).

## Change rules

- Keep changes focused and reuse the existing module and test entry points.
- Keep vendored sources unchanged in project code changes. When updating a
  dependency, preserve upstream notices and update its pin and the
  [dependency inventory](docs/Dependencies.md) together.
- Follow the [source style guide](docs/SourceStyle.md) for MIT SPDX headers and
  clang-format 22.1.1 on new and modified C/C++ lines.
- Follow the [code organization guidelines](docs/SourceStyle.md#code-organization)
  when adding or moving methods and fields. Match the naming style of related
  methods and fields in the same class or module whenever possible.
- Update public documentation when user-visible behavior or configuration
  changes. Commit, push, or deploy only when requested.

## Validate

Use the [Linux build guide](docs/Build.md) to install dependencies. Run these
commands from the repository root.

```bash
./build.sh
./run_tests.sh unit
./run_tests.sh integration
```

Use `./scripts/run_ci.sh --integration` for the CI build and test sequence. For
WS/WSS changes, run the [transport integration suite](docs/Build.md#tests)
with Node.js 22. Report which checks ran and which remain unverified.
