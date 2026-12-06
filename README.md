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

## Known limits
- No authentication on `/payments`: put it behind your own gateway or add API keys before real use.
- Delivery is at-least-once, so receivers must tolerate duplicates.
- One worker loop polls every 2 s; it is not a replacement for a real queue at high volume.

## Load test results (measured, not estimated)
Run on one laptop (Intel i5-1235U, 12 threads, 16 GB) with the web server (gunicorn, 4 workers x 4 threads), PostgreSQL, the webhook worker and the load generator **all on the same machine**, so these are conservative single-box numbers. Every request goes through the real HTTP API; every payment queues a signed webhook delivered to a local receiver that verifies the signature. Open loop: requests are sent at a fixed rate whether or not replies keep up, so overload shows up as latency and errors instead of being hidden.

| Target (all to ONE receiver) | Achieved | HTTP 200 | p50 | p99 | Money conserved | Webhooks delivered exactly once |
|---|---|---|---|---|---|---|
| 10,000 / min for 60 s | 10,000 / min | 10,000 of 10,000 | 5.1 ms | 7.9 ms | yes | 10,000 of 10,000 |
| 30,000 / min for 30 s | 29,998 / min | 15,000 of 15,000 | 3.4 ms | 9.8 ms | yes | 15,000 of 15,000 |
| 60,000 / min for 30 s | 58,182 / min | 30,000 of 30,000 | 280 ms | 903 ms | yes | 30,000 of 30,000 |

**Ceiling on this machine: about 58,000 payments a minute (about 1,000 a second).** Above that nothing fails, requests queue: at 120,000 a minute the achieved rate fell to about 52,000 a minute with p99 around 38 s, still with zero errors and money conserved.
**Not tested: 10,000 a second.** That is 10x the ceiling here; it needs separate machines (app servers, database, load generator), which has not been run yet.

Known limit found by the test: under heavy overload a webhook was occasionally delivered twice (delivery is at-least-once). Receivers must de-duplicate by `event_id`.

Re-run (first `pip install -r loadtest/requirements.txt`): `LOAD_ONLY=sustained LOAD_PER_MINUTE=10000 LOAD_SUSTAIN_SECONDS=60 python loadtest/run.py` (needs PostgreSQL and the `PG*` environment variables; it creates and resets its own database `payrail_load_db`). Raw results are in `loadtest/*.json`. Before the connection pool and parallel delivery, the worker delivered only about 940 of 5,302 events in the same window (`loadtest/baseline_before_changes.jsonl`).

## Trade-offs chosen
- **Parallel webhook delivery with `event_id` ordering**: fast, but events can arrive out of order and, rarely, twice; receivers must de-duplicate by `event_id` and handle each distinct event whatever order it arrives in.
- **Connection pool** (`PAYRAIL_POOL_MAX`, default 10 per process): much faster than a connection per request; a busy pool answers 503 "retry" instead of queueing forever.
- **Optional replay cache** (`PAYRAIL_CACHE=host:port`, works with Mini-Redis): answers retries without the database. It is written only after the database commit and any cache failure falls back to the database, so it can never decide whether money moves.
- **Optional deferred credits (experimental, off by default; known issues: a funded sender can be refused while the folder holds its credits, and a receiver at the BIGINT limit blocks the fold)** (`PAYRAIL_DEFERRED_CREDITS=1`): receiver balances are folded in batches. Measured to give **no gain** on this machine (the ceiling is the same), so it is off by default.

## Known limits
- The webhook URL check resolves DNS once and the delivery resolves it again, so a hostile DNS server could answer public first and private second (DNS rebinding). Run the worker without access to internal networks until delivery pins the checked address.
- Running `schema.sql` on a database created before this version does not add `UNIQUE(name)` to `accounts`; deduplicate names and add it by hand.
- The load test checks that money is conserved and every ledger row is notified, but does not compare the ledger count with the number of successful requests sent.
