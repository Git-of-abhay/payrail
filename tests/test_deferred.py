import os
import threading

import psycopg
import pytest

os.environ["PGDATABASE"] = "payrail_test_db"

import server  # noqa: E402

CONN = dict(dbname="payrail_test_db", user=os.getenv("PGUSER"), password=os.getenv("PGPASSWORD"), host=os.getenv("PGHOST"), port=os.getenv("PGPORT"))


@pytest.fixture(autouse=True)
def deferred(monkeypatch):
    monkeypatch.setattr(server, "DEFERRED", True)
    with psycopg.connect(**CONN) as c:
        c.execute("TRUNCATE accounts, payments, webhook_events, webhook_endpoints, pending_credits RESTART IDENTITY CASCADE")
        c.execute("INSERT INTO accounts (name, balance) VALUES ('abhay', 1000), ('rahul', 1000), ('maya', 0)")


def pay(s, r, a):
    return server.app.test_client().post("/payments", json={"sender": s, "receiver": r, "amount": a})


def q(sql):
    with psycopg.connect(**CONN) as c:
        return c.execute(sql).fetchone()[0]


def total():
    return q("SELECT (SELECT SUM(balance) FROM accounts) + COALESCE((SELECT SUM(amount) FROM pending_credits), 0)")


def test_receiver_is_credited_only_after_the_fold_and_nothing_is_lost():
    assert pay("abhay", "maya", 300).status_code == 200
    assert q("SELECT balance FROM accounts WHERE name='maya'") == 0
    assert q("SELECT SUM(amount) FROM pending_credits") == 300 and total() == 2000
    assert server.fold_credits(server.get_connection) == 1
    assert q("SELECT balance FROM accounts WHERE name='maya'") == 300 and q("SELECT COUNT(*) FROM pending_credits") == 0


def test_a_receiver_can_spend_money_it_has_not_been_folded_yet():
    pay("abhay", "maya", 300)
    assert pay("maya", "rahul", 250).status_code == 200     # her pending credit is folded in before her check
    assert pay("maya", "rahul", 100).status_code == 400     # only 50 left: still exact
    assert total() == 2000


def test_a_refused_payment_changes_nothing():
    pay("abhay", "maya", 300)
    assert pay("maya", "rahul", 301).status_code == 400
    server.fold_credits(server.get_connection)
    assert q("SELECT balance FROM accounts WHERE name='maya'") == 300 and total() == 2000


def test_unknown_accounts_are_refused():
    assert pay("nobody", "maya", 1).status_code == 400
    assert pay("abhay", "nobody", 1).status_code == 400
    assert q("SELECT COUNT(*) FROM pending_credits") == 0


def test_many_concurrent_payments_to_one_receiver_with_a_running_folder_conserve_money():
    stop = threading.Event()

    def folder():
        while not stop.is_set():
            server.fold_credits(server.get_connection, limit=50)

    t = threading.Thread(target=folder)
    t.start()
    errors = []

    def sender(name):
        for _ in range(40):
            code = pay(name, "maya", 1).status_code
            if code != 200:
                errors.append(code)

    ts = [threading.Thread(target=sender, args=(n,)) for n in ("abhay", "rahul")]
    [x.start() for x in ts]
    [x.join() for x in ts]
    stop.set()
    t.join()
    while server.fold_credits(server.get_connection):
        pass
    assert not errors and total() == 2000
    assert q("SELECT balance FROM accounts WHERE name='maya'") == 80
