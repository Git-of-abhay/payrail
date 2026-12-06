# PayRail

A small payments service: move money between accounts safely, with retries that cannot double-charge and signed webhooks to tell other systems what happened. Flask and PostgreSQL.

## What it guarantees

| Problem | How it is handled | Test |
|---|---|---|
| Two people spend the same balance at once | The sender row is locked (`SELECT ... FOR UPDATE`) and the balance is read under that lock | `test_many_payments_drain_exactly_the_balance_and_no_more` |
| A→B and B→A at the same moment deadlock | Both rows are always locked in `account_id` order | `test_opposite_direction_payments_do_not_deadlock` |
| A client retries after a timeout and is charged twice | `Idempotency-Key` header; a repeat returns the original result | `test_twenty_simultaneous_retries_still_move_money_once` |
| A webhook is lost, or sent for a payment that rolled back | Events are written in the **same transaction** as the payment (outbox); a worker delivers them with retries | `test_a_payment_queues_one_event_per_active_endpoint` |
| A forged or replayed webhook | HMAC-SHA256 signature over `timestamp.body`, with a 5-minute tolerance | `test_tampered_body_wrong_secret_and_old_timestamps_are_rejected` |
| A webhook URL pointed at an internal address (SSRF) | https only, public addresses only, no redirects followed | `test_private_and_loopback_addresses_are_refused_in_production_mode` |

Amounts are integers in **paise**, never floats.

## API

### `POST /payments`
```json
{ "sender": "abhay", "receiver": "rahul", "amount": 25000 }
```
Optional header `Idempotency-Key: <8-64 letters, digits, - or _>`. Reusing a key with the same body returns the original result with `"replayed": true`; reusing it with a different body is a `422`.

Success: `{"status":"success","payment_id":12,"replayed":false,...}`. Failures return `{"status":"failed","message":"..."}` with `400` (bad input, unknown account, insufficient balance), `413` (body over 16 KB) or `500`.

### Webhooks (need `Authorization: Bearer $PAYRAIL_ADMIN_TOKEN`)
- `POST /webhooks` `{"url": "https://example.com/hook"}` registers an endpoint and returns its `secret` **once**.
- `GET /webhooks` lists endpoints (never the secrets). `DELETE /webhooks/<id>` disables one.
- If `PAYRAIL_ADMIN_TOKEN` is not set, these routes answer `503`: the feature is off, not open.

Each successful payment sends `payment.succeeded`:
```json
{"type":"payment.succeeded","data":{"payment_id":12,"sender":"abhay","receiver":"rahul","amount":25000}}
```
with headers `X-PayRail-Event`, `X-PayRail-Delivery` (event id; use it to de-duplicate) and `X-PayRail-Signature: t=<unix>,v1=<hex>`.

**Verify on the receiving side** (reject anything that returns false):
```python
import webhooks
ok = webhooks.verify_signature(secret, request.headers["X-PayRail-Signature"], request.get_data())
```
Delivery is at-least-once: respond `2xx` quickly. A failing endpoint is retried after 30 s, 1 min, 2 min, 4 min, 8 min, then the event is marked `failed` and kept for inspection.

## Run it
```bash
export PGDATABASE=payrail PGUSER=... PGPASSWORD=... PGHOST=127.0.0.1 PGPORT=5432
export PAYRAIL_ADMIN_TOKEN=$(python -c "import secrets; print(secrets.token_urlsafe(32))")
psql -f schema.sql
python server.py        # web
python worker.py        # webhook deliveries, in another terminal
```

## Test it
Tests use their own database (`payrail_test_db`) and never touch the real one.
```bash
psql -f schema.sql && python -m pytest tests -q
```

## Load test results (measured, not estimated)
Run on one laptop (Intel i5-1235U, 12 threads, 16 GB) with the web server (gunicorn, 4 workers x 4 threads), PostgreSQL, the webhook worker and the load generator **all on the same machine**, so these are conservative single-box numbers. Every request goes through the real HTTP API; every payment queues a signed webhook delivered to a local receiver that verifies the signature. Open loop: requests are sent at a fixed rate whether or not replies keep up, so overload shows up as latency instead of being hidden. Levels stop at 1,000 requests a second.

| Offered load, all to ONE receiver | Achieved | HTTP 200 | p50 | p99 | Money conserved | Ledger = successes | Webhooks delivered once |
|---|---|---|---|---|---|---|---|
| 10,000 / min (167 / s), 60 s | 10,000 / min | 10,000 of 10,000 | 5.1 ms | 7.9 ms | yes | not checked then | 10,000 of 10,000 |
| 10,000 / min, re-run (`verify.sh`) | 10,000 / min | 5,000 of 5,000 | 4.7 ms | 6.5 ms | yes | yes | 5,000 of 5,000 |
| 30,000 / min (500 / s), 30 s | 29,999 / min | 15,000 of 15,000 | 3.4 ms | 9.3 ms | yes | yes | 15,000 of 15,000 |
| 60,000 / min (1,000 / s), 30 s | 57,000 to 58,000 / min | 30,000 of 30,000 | 64 to 280 ms | 0.9 to 1.5 s | yes | yes | 30,000 of 30,000 |

**About 1,000 payments a second is the ceiling on this machine.** At that rate every request still succeeds and money, the ledger and the webhooks all check out, but tail latency is no longer steady: across runs the p99 was between 0.9 and 1.5 seconds. I did not measure beyond it.

Before the connection pool and parallel delivery, the worker delivered only about 10 events a second (940 of 5,302 events in the first baseline run, `loadtest/baseline_before_changes.jsonl`).

**Re-run it yourself:** `./verify.sh` runs the tests and all three load levels and prints the same fields (needs PostgreSQL and the `PG*` variables; first `pip install -r requirements.txt -r loadtest/requirements.txt`). It creates and erases its own database `payrail_load_db`. Raw results are in `loadtest/*.json`.



## Trade-offs chosen
- **Parallel webhook delivery with `event_id` ordering**: fast, but events can arrive out of order and, rarely, twice; receivers must de-duplicate by `event_id` and handle each distinct event whatever order it arrives in.
- **Connection pool** (`PAYRAIL_POOL_MAX`, default 10 per process): much faster than a connection per request; a busy pool answers 503 "retry" instead of queueing forever.
- **Optional replay cache** (`PAYRAIL_CACHE=host:port`, works with Mini-Redis): answers retries without the database. It is written only after the database commit and any cache failure falls back to the database, so it can never decide whether money moves.
- **Optional deferred credits** (`PAYRAIL_DEFERRED_CREDITS=1`, off by default): receiver balances are folded in batches. Measured to give **no gain** on this machine (the ceiling is the same), so it is off by default.

## Delivery guarantee and remaining limits
- **Webhooks are at-least-once, by design.** A worker that crashes after sending but before recording the result will send that event again, so receivers must de-duplicate by `event_id`. In the load runs after the lease was lengthened no event was delivered twice; the rule still stands for crashes.
- **Single machine measured.** The load-test numbers are from one laptop running everything, up to 1,000 payments a second.
- **Not a bank.** Balances are integer minor units in one PostgreSQL database; there is no authentication on `/payments`, no multi-currency, no reconciliation with outside systems.

## Previously listed limits, now closed (each has a test in `tests/test_limits.py`)
- **DNS rebinding in webhook URLs:** the hostname is resolved once, validated, and the connection goes to that exact address (TLS still verifies the hostname).
- **Existing databases without unique account names:** `schema.sql` now adds the constraint when it is missing and refuses, without changing any data, if duplicate names exist.
- **Deferred credits:** the folder and payments take locks in the same order (account row first), so a funded sender is never refused and the two cannot deadlock; a receiver near the BIGINT limit is refused instead of overflowing the fold; turning the flag off no longer strands credits.
- **Load test:** it now also checks that the ledger holds exactly as many rows as payments it saw succeed.

## About this history
Payrail was built in focused sessions (the first on 2 October 2026, the main work on 6 December 2026), and several review fixes and measurements were committed in batches, so the history is bursty. The dates are the real ones and nothing has been backdated. The evidence is the 84 tests, CI and `./verify.sh`, not the commit count.
