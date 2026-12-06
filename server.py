import hashlib
import json
import hmac
import os
import re
import time

from flask import Flask, jsonify, render_template, request

import webhooks

app = Flask(__name__)
app.config["MAX_CONTENT_LENGTH"] = 16 * 1024  # a payment request is tiny; refuse anything bigger

MAX_AMOUNT = 10**9  # paise (Rs 1 crore): a hard ceiling so a typo or abuse cannot move absurd sums
MAX_NAME = 64
KEY_PATTERN = re.compile(r"^[A-Za-z0-9_\-]{8,64}$")


import db
from cache import ReplayCache

get_connection = db.connection   # pooled; see db.py
cache = ReplayCache()            # optional replay cache (PAYRAIL_CACHE=host:port); see cache.py


def fail(message, status=400):
    return jsonify({"status": "failed", "message": message}), status


def validate_payment(data):
    """Return (sender, receiver, amount, error). Exactly one of error / the values is meaningful."""
    if not isinstance(data, dict):
        return None, None, None, "request body must be a JSON object"

    sender = data.get("sender")
    receiver = data.get("receiver")
    amount = data.get("amount")

    if sender is None or receiver is None or amount is None:
        return None, None, None, "check for valid details of amount and account"
    for value in (sender, receiver):
        if not isinstance(value, str) or not 1 <= len(value) <= MAX_NAME:
            return None, None, None, "account names must be text of 1 to 64 characters"
    # bool is a subclass of int in Python, so True would otherwise pass as "1 paisa".
    if isinstance(amount, bool) or not isinstance(amount, int):
        return None, None, None, "amount must be an integer number of paise"
    if amount <= 0:
        return None, None, None, "amount must be greater than zero"
    if amount > MAX_AMOUNT:
        return None, None, None, "amount is above the allowed maximum"
    if sender == receiver:
        return None, None, None, "sender and receiver must be different accounts"
    return sender, receiver, amount, None


class TransferError(Exception):
    """A business-rule failure (not a crash): the caller gets a 400 with this message."""


DEFERRED = os.getenv("PAYRAIL_DEFERRED_CREDITS") == "1"


CAPACITY = 2**62     # a receiver this full is refused, so folding credits can never overflow the BIGINT balance column


def execute_deferred(cursor, sender, receiver, amount):
    """Hot-receiver path: lock only the SENDER, record the receiver's credit as an insert.

    Lock order is always account row FIRST, then credit rows. The folder follows the same order (it locks the account rows
    before touching their credits), so the two can never wait on each other in a cycle, and the sender can safely fold in ALL
    of its own pending credits and see an exact balance. The receiver's balance is correct once fold_credits has run,
    normally within a fraction of a second.
    """
    cursor.execute("SELECT account_id, balance FROM accounts WHERE name = %s FOR UPDATE;", (sender,))
    row = cursor.fetchone()
    if row is None:
        raise TransferError("sender not found")
    sender_id, balance = row
    cursor.execute("SELECT account_id, balance FROM accounts WHERE name = %s;", (receiver,))
    target = cursor.fetchone()
    if target is None:
        raise TransferError("receiver not found")
    if target[1] >= CAPACITY:
        raise TransferError("receiver cannot accept more funds")
    cursor.execute("WITH mine AS (DELETE FROM pending_credits WHERE account_id = %s RETURNING amount) SELECT COALESCE(SUM(amount), 0) FROM mine;", (sender_id,))
    balance += cursor.fetchone()[0]
    if balance < amount:
        raise TransferError("insufficient balance")      # the transaction rolls back, so the folded credits go back too
    cursor.execute("UPDATE accounts SET balance = %s WHERE account_id = %s;", (balance - amount, sender_id))
    cursor.execute("INSERT INTO pending_credits (account_id, amount) VALUES (%s, %s);", (target[0], amount))


def fold_credits(connect, limit=5000):
    """Merge up to `limit` accounts' pending credits into their balances. Returns how many credits were merged."""
    with connect() as conn, conn.cursor() as cursor:
        cursor.execute("SELECT pg_try_advisory_xact_lock(7001);")    # one folder at a time
        if not cursor.fetchone()[0]:
            return 0
        # Lock the account rows first, in id order (the same order payments use), THEN take their credits.
        cursor.execute(
            """
            WITH targets AS (
                SELECT a.account_id FROM accounts a
                WHERE a.account_id IN (SELECT DISTINCT account_id FROM pending_credits)
                ORDER BY a.account_id LIMIT %s FOR UPDATE
            ), taken AS (
                DELETE FROM pending_credits WHERE account_id IN (SELECT account_id FROM targets) RETURNING account_id, amount
            ), sums AS (SELECT account_id, SUM(amount) AS total, COUNT(*) AS n FROM taken GROUP BY account_id),
            applied AS (
                UPDATE accounts a SET balance = a.balance + sums.total FROM sums WHERE a.account_id = sums.account_id RETURNING sums.n
            ) SELECT COALESCE(SUM(n), 0) FROM applied;
            """,
            (limit,),
        )
        return int(cursor.fetchone()[0])


def execute_transfer(cursor, sender, receiver, amount):
    if DEFERRED:
        return execute_deferred(cursor, sender, receiver, amount)
    # Lock BOTH rows, always in account_id order. Two payments going opposite ways (A to B and B to A)
    # would otherwise each hold one lock and wait for the other: a deadlock. A fixed order makes that impossible.
    cursor.execute(
        """
        SELECT account_id, name, balance
        FROM accounts
        WHERE name = ANY(%s)
        ORDER BY account_id
        FOR UPDATE;
        """,
        ([sender, receiver],),
    )
    rows = {name: (account_id, balance) for account_id, name, balance in cursor.fetchall()}

    if sender not in rows:
        raise TransferError("sender not found")
    if receiver not in rows:
        raise TransferError("receiver not found")

    sender_id, sender_balance = rows[sender]
    receiver_id, _ = rows[receiver]

    # This balance was read while holding the lock, so nobody can spend it underneath us.
    if sender_balance < amount:
        raise TransferError("insufficient balance")

    cursor.execute("UPDATE accounts SET balance = balance - %s WHERE account_id = %s;", (amount, sender_id))
    cursor.execute("UPDATE accounts SET balance = balance + %s WHERE account_id = %s;", (amount, receiver_id))


class KeyReuseError(Exception):
    """The same Idempotency-Key was sent with a different payment."""


def request_hash(sender, receiver, amount):
    # JSON, not "a|b|c": an account name containing the separator must not make two different payments hash the same
    return hashlib.sha256(json.dumps([sender, receiver, amount], separators=(",", ":")).encode()).hexdigest()


def record_payment(cursor, key, sender, receiver, amount):
    """Insert the ledger row first. Returns (payment_id, replayed).

    With a key, a second request waits on the unique index until the first commits, then sees the conflict and
    gets the ORIGINAL result back instead of moving money again. That is what makes retries safe.
    """
    digest = request_hash(sender, receiver, amount)
    cursor.execute(
        """
        INSERT INTO payments (idempotency_key, request_hash, sender, receiver, amount)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (idempotency_key) DO NOTHING
        RETURNING payment_id;
        """,
        (key, digest, sender, receiver, amount),
    )
    row = cursor.fetchone()
    if row:
        return row[0], False
    cursor.execute("SELECT payment_id, request_hash FROM payments WHERE idempotency_key = %s;", (key,))
    payment_id, stored = cursor.fetchone()
    if stored != digest:
        raise KeyReuseError()
    return payment_id, True


@app.route("/")
def home():
    return render_template("index.html")


@app.route("/payments", methods=["POST"])
def payment():
    start = time.perf_counter()

    sender, receiver, amount, error = validate_payment(request.get_json(silent=True))
    if error:
        return fail(error)

    key = request.headers.get("Idempotency-Key")
    if key is not None and not KEY_PATTERN.match(key):
        return fail("Idempotency-Key must be 8 to 64 letters, digits, dashes or underscores")

    if key is not None and cache.enabled:
        known = cache.get(key)     # a hit means this payment already committed; no database work needed
        if known is not None:
            if known["hash"] != request_hash(sender, receiver, amount):
                return fail("this Idempotency-Key was already used for a different payment", 422)
            return jsonify({"status": "success", "message": "payment successful", "payment_id": known["payment_id"],
                            "replayed": True, "cached": True, "etime": (time.perf_counter() - start) * 1000}), 200

    try:
        # The connection context manager commits on success and rolls back on any exception, then closes it.
        with get_connection() as conn:
            with conn.cursor() as cursor:
                payment_id, replayed = record_payment(cursor, key, sender, receiver, amount)
                if not replayed:
                    execute_transfer(cursor, sender, receiver, amount)
                    # Same transaction as the money movement: the event exists if and only if the payment does.
                    webhooks.enqueue_payment_event(cursor, payment_id, sender, receiver, amount)
    except db.PoolTimeout:
        return fail("service is busy, please retry", 503)
    except KeyReuseError:
        return fail("this Idempotency-Key was already used for a different payment", 422)
    except TransferError as error:
        return fail(str(error))
    except Exception as error:
        print("Payment error:", error)
        return fail("payment failed", 500)

    if key is not None and cache.enabled:
        cache.set(key, request_hash(sender, receiver, amount), payment_id)   # only after the commit above

    return jsonify({
        "status": "success",
        "message": "payment successful",
        "payment_id": payment_id,
        "replayed": replayed,
        "etime": (time.perf_counter() - start) * 1000,
    }), 200


MAX_ENDPOINTS = 10


def admin_only():
    """Webhook management needs the operator token. If none is configured the feature is off, not open."""
    token = os.getenv("PAYRAIL_ADMIN_TOKEN")
    if not token:
        return fail("webhook management is not configured", 503)
    given = request.headers.get("Authorization", "")
    if not hmac.compare_digest(given.encode(), f"Bearer {token}".encode()):
        return fail("unauthorised", 401)
    return None


@app.route("/webhooks", methods=["POST"])
def create_webhook():
    denied = admin_only()
    if denied:
        return denied
    data = request.get_json(silent=True)
    url = data.get("url") if isinstance(data, dict) else None
    problem = webhooks.check_url(url)
    if problem:
        return fail(problem)
    secret = webhooks.new_secret()
    with get_connection() as conn, conn.cursor() as cursor:
        cursor.execute("SELECT pg_advisory_xact_lock(7002);")     # serialise registrations so the limit holds under concurrency
        cursor.execute("SELECT COUNT(*) FROM webhook_endpoints WHERE active;")
        if cursor.fetchone()[0] >= MAX_ENDPOINTS:
            return fail("too many active webhook endpoints", 409)
        cursor.execute("INSERT INTO webhook_endpoints (url, secret) VALUES (%s, %s) RETURNING endpoint_id;", (url, secret))
        endpoint_id = cursor.fetchone()[0]
    # The secret is returned this once and never listed again, like an API key.
    return jsonify({"status": "success", "endpoint_id": endpoint_id, "url": url, "secret": secret}), 201


@app.route("/webhooks", methods=["GET"])
def list_webhooks():
    denied = admin_only()
    if denied:
        return denied
    with get_connection() as conn, conn.cursor() as cursor:
        cursor.execute("SELECT endpoint_id, url, active, created_at FROM webhook_endpoints ORDER BY endpoint_id;")
        rows = [{"endpoint_id": i, "url": u, "active": a, "created_at": c.isoformat()} for i, u, a, c in cursor.fetchall()]
    return jsonify({"status": "success", "endpoints": rows})


@app.route("/webhooks/<int:endpoint_id>", methods=["DELETE"])
def disable_webhook(endpoint_id):
    denied = admin_only()
    if denied:
        return denied
    with get_connection() as conn, conn.cursor() as cursor:
        cursor.execute("UPDATE webhook_endpoints SET active = FALSE WHERE endpoint_id = %s RETURNING endpoint_id;", (endpoint_id,))
        if cursor.fetchone() is None:
            return fail("endpoint not found", 404)
    return jsonify({"status": "success"})


@app.errorhandler(413)
def too_large(_error):
    return fail("request body is too large", 413)


if __name__ == "__main__":
    app.run()
