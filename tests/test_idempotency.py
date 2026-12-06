import os
from concurrent.futures import ThreadPoolExecutor

import psycopg
import pytest

os.environ["PGDATABASE"] = "payrail_test_db"

from server import app  # noqa: E402


def conn():
    return psycopg.connect(
        dbname="payrail_test_db", user=os.getenv("PGUSER"), password=os.getenv("PGPASSWORD"),
        host=os.getenv("PGHOST"), port=os.getenv("PGPORT"),
    )


def one(query):
    with conn() as c, c.cursor() as cur:
        cur.execute(query)
        return cur.fetchone()[0]


@pytest.fixture(autouse=True)
def fresh():
    with conn() as c, c.cursor() as cur:
        cur.execute("TRUNCATE accounts, payments, webhook_events, webhook_endpoints RESTART IDENTITY;")
        cur.execute("INSERT INTO accounts (name, balance) VALUES ('abhay', 100000), ('rahul', 100000);")


def pay(key=None, amount=500, receiver="rahul"):
    headers = {"Idempotency-Key": key} if key else {}
    return app.test_client().post("/payments", json={"sender": "abhay", "receiver": receiver, "amount": amount}, headers=headers)


def test_a_retry_with_the_same_key_moves_money_once():
    first = pay("order-0001")
    second = pay("order-0001")
    assert first.status_code == second.status_code == 200
    assert first.get_json()["replayed"] is False
    assert second.get_json()["replayed"] is True
    assert first.get_json()["payment_id"] == second.get_json()["payment_id"]
    assert one("SELECT balance FROM accounts WHERE name='abhay'") == 99500
    assert one("SELECT COUNT(*) FROM payments") == 1


def test_twenty_simultaneous_retries_still_move_money_once():
    with ThreadPoolExecutor(max_workers=20) as pool:
        results = list(pool.map(lambda _: pay("order-race-1"), range(20)))
    assert {r.status_code for r in results} == {200}
    assert sum(1 for r in results if r.get_json()["replayed"] is False) == 1
    assert len({r.get_json()["payment_id"] for r in results}) == 1
    assert one("SELECT balance FROM accounts WHERE name='abhay'") == 99500


def test_same_key_with_a_different_payment_is_refused():
    assert pay("order-0002", amount=500).status_code == 200
    clash = pay("order-0002", amount=900)
    assert clash.status_code == 422
    assert one("SELECT balance FROM accounts WHERE name='abhay'") == 99500


@pytest.mark.parametrize("key", ["short", "has space in it", "x" * 65, "bad/chars/here!"])
def test_malformed_keys_are_rejected(key):
    assert pay(key).status_code == 400


def test_requests_without_a_key_are_each_processed():
    assert pay().status_code == 200 and pay().status_code == 200
    assert one("SELECT balance FROM accounts WHERE name='abhay'") == 99000
    assert one("SELECT COUNT(*) FROM payments") == 2


def test_a_failed_payment_leaves_no_ledger_row_and_the_key_can_be_retried():
    assert pay("order-0003", amount=10**6).status_code == 400  # more than the balance
    assert one("SELECT COUNT(*) FROM payments") == 0
    assert pay("order-0003", amount=500).status_code == 200  # same key, now a legitimate payment
