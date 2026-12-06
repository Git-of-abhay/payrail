#!/usr/bin/env bash
# Re-run Payrail's claims on your machine. Needs PostgreSQL reachable through the usual PG* variables (PGHOST, PGPORT,
# PGUSER, PGPASSWORD), a database named payrail_test_db for the tests, and `pip install -r requirements.txt -r loadtest/requirements.txt`.
# The load test creates and erases its own database payrail_load_db. Load levels stop at 1,000 requests a second.
set -u
cd "$(dirname "$0")"
echo "== machine =="; (lscpu 2>/dev/null | grep -E 'Model name|^CPU\(s\)' || sysctl -n machdep.cpu.brand_string); (free -h 2>/dev/null | sed -n 2p)
echo "== tests =="; PGDATABASE=payrail_test_db python3 -m pytest tests -q 2>&1 | grep -E "passed|failed|error" | tail -2
for rate in 10000 30000 60000; do
  out="loadtest/verify_${rate}.json"
  LOAD_ONLY=sustained LOAD_PER_MINUTE=$rate LOAD_SUSTAIN_SECONDS=${LOAD_SECONDS:-30} LOAD_OUT=$(basename $out) python3 loadtest/run.py >/dev/null 2>&1
  python3 - "$out" "$rate" <<'PY'
import json, sys
s = json.load(open(sys.argv[1]))["scenarios"][0]
keys = ["achieved_per_minute", "statuses", "p50_ms", "p99_ms", "money_conserved", "ledger_matches_successful_requests", "delivered", "duplicate_deliveries", "every_payment_notified"]
print(f"== {sys.argv[2]} payments/min ({int(sys.argv[2])/60:.0f}/s) ==", {k: s.get(k) for k in keys})
PY
done
