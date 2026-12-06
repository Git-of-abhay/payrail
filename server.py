import hashlib
import os
import re
import time

import psycopg
from flask import Flask, jsonify, render_template, request

app = Flask(__name__)
app.config["MAX_CONTENT_LENGTH"] = 16 * 1024  # a payment request is tiny; refuse anything bigger

MAX_AMOUNT = 10**9  # paise (Rs 1 crore): a hard ceiling so a typo or abuse cannot move absurd sums
MAX_NAME = 64
KEY_PATTERN = re.compile(r"^[A-Za-z0-9_\-]{8,64}$")


def get_connection():
    # Read the settings on every call so tests (and deployments) can point at another database.
    return psycopg.connect(
        dbname=os.getenv("PGDATABASE"),
        user=os.getenv("PGUSER"),
        password=os.getenv("PGPASSWORD"),
        host=os.getenv("PGHOST"),
        port=os.getenv("PGPORT"),
    )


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


def execute_transfer(cursor, sender, receiver, amount):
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
    return hashlib.sha256(f"{sender}|{receiver}|{amount}".encode()).hexdigest()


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

    try:
        # The connection context manager commits on success and rolls back on any exception, then closes it.
        with get_connection() as conn:
            with conn.cursor() as cursor:
                payment_id, replayed = record_payment(cursor, key, sender, receiver, amount)
                if not replayed:
                    execute_transfer(cursor, sender, receiver, amount)
    except KeyReuseError:
        return fail("this Idempotency-Key was already used for a different payment", 422)
    except TransferError as error:
        return fail(str(error))
    except Exception as error:
        print("Payment error:", error)
        return fail("payment failed", 500)

    return jsonify({
        "status": "success",
        "message": "payment successful",
        "payment_id": payment_id,
        "replayed": replayed,
        "etime": (time.perf_counter() - start) * 1000,
    }), 200


@app.errorhandler(413)
def too_large(_error):
    return fail("request body is too large", 413)


if __name__ == "__main__":
    app.run()
