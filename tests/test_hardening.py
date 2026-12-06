import os
from concurrent.futures import ThreadPoolExecutor

import psycopg
import pytest

os.environ["PGDATABASE"] = "payrail_test_db"  # tests must never touch the real database

from server import MAX_AMOUNT, app  # noqa: E402


def conn():
    return psycopg.connect(
        dbname="payrail_test_db", user=os.getenv("PGUSER"), password=os.getenv("PGPASSWORD"),
        host=os.getenv("PGHOST"), port=os.getenv("PGPORT"),
    )


def balances():
    with conn() as c, c.cursor() as cur:
        cur.execute("SELECT name, balance FROM accounts ORDER BY name;")
        return dict(cur.fetchall())


@pytest.fixture(autouse=True)
def fresh():
    with conn() as c, c.cursor() as cur:
        cur.execute("TRUNCATE accounts, payments, webhook_events, webhook_endpoints RESTART IDENTITY;")
        cur.execute("INSERT INTO accounts (name, balance) VALUES ('abhay', 100000), ('rahul', 100000);")
    yield


def pay(sender="abhay", receiver="rahul", amount=100, **extra):
    return app.test_client().post("/payments", json={"sender": sender, "receiver": receiver, "amount": amount}, **extra)


def test_sending_to_yourself_is_rejected():
    r = pay("abhay", "abhay", 500)
    assert r.status_code == 400
    assert balances() == {"abhay": 100000, "rahul": 100000}


def test_boolean_amount_is_rejected():
    # True == 1 in Python; it must not be accepted as "1 paisa".
    r = app.test_client().post("/payments", json={"sender": "abhay", "receiver": "rahul", "amount": True})
    assert r.status_code == 400


def test_string_amount_is_rejected():
    r = app.test_client().post("/payments", json={"sender": "abhay", "receiver": "rahul", "amount": "100"})
    assert r.status_code == 400


def test_amount_above_the_ceiling_is_rejected():
    assert pay(amount=MAX_AMOUNT + 1).status_code == 400
    assert balances() == {"abhay": 100000, "rahul": 100000}


def test_non_text_account_names_are_rejected():
    for bad in (123, ["abhay"], {"a": 1}, "", "x" * 65):
        r = app.test_client().post("/payments", json={"sender": bad, "receiver": "rahul", "amount": 10})
        assert r.status_code == 400, bad


@pytest.mark.parametrize("body", ["[]", "null", '"text"', "42", "{not json"])
def test_body_that_is_not_a_json_object_is_rejected(body):
    r = app.test_client().post("/payments", data=body, content_type="application/json")
    assert r.status_code == 400
    assert r.get_json()["status"] == "failed"


def test_oversized_body_is_refused():
    r = app.test_client().post("/payments", data="x" * 20000, content_type="application/json")
    assert r.status_code == 413


def test_unknown_accounts_are_reported_without_changing_money():
    assert pay("ghost", "rahul").get_json()["message"] == "sender not found"
    assert pay("abhay", "ghost").get_json()["message"] == "receiver not found"
    assert balances() == {"abhay": 100000, "rahul": 100000}


def test_opposite_direction_payments_do_not_deadlock():
    # Before ordered locking, A->B and B->A running together could each hold one row and wait forever.
    def one(i):
        return (pay("abhay", "rahul", 10) if i % 2 == 0 else pay("rahul", "abhay", 10)).status_code

    with ThreadPoolExecutor(max_workers=16) as pool:
        codes = list(pool.map(one, range(200)))

    assert set(codes) == {200}
    b = balances()
    assert b["abhay"] + b["rahul"] == 200000  # money is conserved


def test_many_payments_drain_exactly_the_balance_and_no_more():
    with ThreadPoolExecutor(max_workers=16) as pool:
        codes = list(pool.map(lambda _: pay("abhay", "rahul", 1000).status_code, range(150)))
    assert codes.count(200) == 100  # 100,000 / 1,000
    assert codes.count(400) == 50
    assert balances() == {"abhay": 0, "rahul": 200000}


def test_a_pool_that_is_exhausted_answers_503_instead_of_hanging(monkeypatch):
    import db
    monkeypatch.setattr(server_module(), "get_connection", lambda: (_ for _ in ()).throw(db.PoolTimeout("pool busy")))
    r = pay()
    assert r.status_code == 503 and r.get_json()["status"] == "failed"


def server_module():
    import server
    return server
