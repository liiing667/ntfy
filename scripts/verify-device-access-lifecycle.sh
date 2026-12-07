#!/usr/bin/env bash
# Reproducible verification for the device-token access lifecycle drill.
#
# The Go test runs the real ntfy server handler stack with two in-process device
# subscriptions, real SQLite persistence, a SQLite trigger that interrupts one
# usage-record batch, restart/reopen checks, and a shortened-expiry check. It
# does not require outbound network or a listening TCP port.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

mkdir -p artifacts
LOG="$ROOT/artifacts/device-access-lifecycle.log"

# The local feedback image keeps a full module cache under /home/liiing/go.
# Use it automatically when present; callers can still override Go environment.
if [[ -z "${GOMODCACHE:-}" && -d /home/liiing/go/pkg/mod ]]; then
  export GOPATH="${GOPATH:-/home/liiing/go}"
  export GOMODCACHE=/home/liiing/go/pkg/mod
fi
export GOCACHE="${GOCACHE:-/tmp/ntfy-device-lifecycle-gocache}"
mkdir -p "$GOCACHE"

{
  echo "# Device access lifecycle verification"
  echo "# started: $(date -Is)"
  echo "# go: $(go version)"
  echo
  echo "== user package: retryable usage batch and revocation tombstone =="
  go test ./user -run '^TestTokenLifecycle' -count=1 -v
  echo
  echo "== server package: two-device revoke/recover/restart/shorten drill =="
  go test ./server -run '^TestDeviceTokenLifecycleEndToEnd$' -count=1 -v
  echo
  echo "# finished: $(date -Is)"
} 2>&1 | tee "$LOG"

echo "Verification log written to $LOG"
