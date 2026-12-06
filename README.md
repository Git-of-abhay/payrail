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
