#!/usr/bin/env bash
# Runs the end-to-end publish reliability scenario:
#   - real client Publish calls with quote and backslash bodies
#   - one synchronous message-persistence rejection
#   - live subscription and history backfill checks
#   - receipt-loss reconciliation and idempotent retry
#   - server reopen, stable identity and delivery-count verification
#   - normal short text and automatic attachment conversion
#
# The Go test uses net.Pipe plus the real server handler/client HTTP stack, so it does not
# require binding a TCP port in a restricted sandbox. In a normal development environment it
# exercises the same code paths as a localhost deployment.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
mkdir -p artifacts "${GOTMPDIR:-.gotmp}"

go test ./server \
  -run '^TestServer_PublishReliability_EndToEnd$' \
  -count=1 \
  -v \
  2>&1 | tee artifacts/publish-reliability-verification.log

python3 - <<'PY'
import json
from pathlib import Path

path = Path("artifacts/publish-reliability-verification.json")
report = json.loads(path.read_text(encoding="utf-8"))
assert report["ok"] is True, report
assert report["escape_receipt_was_larger_than_old_4096_limit"] is True
fault = report["fault_persistence_block"]
assert fault["receipt_state"] == "failed"
assert fault["live_copies_during_block"] == 0
assert fault["history_copies_during_block"] == 0
recovery = report["receipt_loss_and_retry"]
assert recovery["receipt_after_lost_ack"] == "delivered"
assert recovery["live_copies_after_idempotent_retry"] == 1
assert recovery["history_id_copies"] == 1
assert recovery["history_body_copies"] == 1
reopen = report["reopen_query"]
assert reopen["receipt_state"] == "delivered"
assert reopen["delivery_count"] >= 1
assert reopen["history_id_copies"] == 1
assert report["normal_short_text"]["live_received"] is True
attachment = report["automatic_attachment_conversion"]
assert attachment["bytes_match"] is True
assert attachment["download_bytes"] == attachment["body_bytes"]
print("publish reliability verification report OK:", path)
PY
