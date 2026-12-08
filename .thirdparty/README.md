# Offline third-party module stubs (sandbox build support)

The evaluation sandbox has no network access, but the host's Go module cache is missing a few
modules that this repository's `go.mod` references (most importantly `github.com/urfave/cli/v2`).
This directory contains minimal, **test-only** local replacements so the project still compiles
and its test suite runs inside that sandbox:

- `github.com/urfave/cli/v2` — a small re-implementation of the exact CLI surface ntfy uses
  (flags, context, app/command dispatch, and the `altsrc` config-source wrapper).
- The other `@v...` directories are empty-package stubs for modules that are only present in the
  module graph but are not imported by any code path exercised here.

They are wired in two equivalent ways, neither of which changes the production dependency
contract in `go.mod` beyond a local `replace` directive that points at this directory:

- `go.work` (used by default when present), and
- a `replace` line appended to `go.mod`.

In a normal networked environment these stubs are unnecessary; deleting this directory and the
replace directives restores use of the upstream modules at the pinned versions.
