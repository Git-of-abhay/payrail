"""Tests for the previously documented known limits: DNS rebinding, schema upgrade, deferred-credit locking."""
import os
import subprocess
import threading

import psycopg
import pytest

os.environ["PGDATABASE"] = "payrail_test_db"

import server  # noqa: E402
import webhooks  # noqa: E402

CONN = dict(dbname="payrail_test_db", user=os.getenv("PGUSER"), password=os.getenv("PGPASSWORD"), host=os.getenv("PGHOST"), port=os.getenv("PGPORT"))


def test_dns_is_resolved_once_and_the_connection_goes_to_that_address(monkeypatch):
    """A hostile DNS server answers public for the check and private for the connection. We must never ask twice."""
    monkeypatch.delenv("PAYRAIL_ALLOW_PRIVATE_URLS", raising=False)
    answers = [[(2, 1, 6, "", ("93.184.216.34", 443))], [(2, 1, 6, "", ("127.0.0.1", 443))]]
    calls = []
    monkeypatch.setattr(webhooks.socket, "getaddrinfo", lambda *a, **k: calls.append(a) or answers[len(calls) - 1])
    connected = []

    def fake_connect(address, timeout=None):
        connected.append(address)
        raise OSError("blocked in test")

    monkeypatch.setattr(webhooks.socket, "create_connection", fake_connect)
    ok, detail = webhooks._post("https://evil.example/hook", "s" * 32, 1, "payment.succeeded", b"{}")
    assert not ok and len(calls) == 1                       # resolved exactly once
    assert connected == [("93.184.216.34", 443)]            # and we dialled THAT address, never 127.0.0.1


def test_a_name_that_resolves_to_a_private_address_is_refused_at_delivery_too(monkeypatch):
    monkeypatch.delenv("PAYRAIL_ALLOW_PRIVATE_URLS", raising=False)
    monkeypatch.setattr(webhooks.socket, "getaddrinfo", lambda *a, **k: [(2, 1, 6, "", ("10.0.0.5", 443))])
    ok, detail = webhooks._post("https://internal.example/hook", "s" * 32, 1, "payment.succeeded", b"{}")
    assert not ok and detail == "url must point to a public address"


def run_sql(sql):
    with psycopg.connect(**CONN, autocommit=True) as c:
        return c.execute(sql)


def test_schema_upgrade_adds_the_unique_constraint_to_an_old_table_and_refuses_duplicates():
    schema = open(os.path.join(os.path.dirname(__file__), "..", "schema.sql")).read()
    with psycopg.connect(**CONN, autocommit=True) as c:
        c.execute("CREATE SCHEMA upg")
        try:
            c.execute("SET search_path TO upg")
            c.execute("CREATE TABLE accounts (account_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, name TEXT NOT NULL, balance BIGINT NOT NULL CHECK (balance >= 0))")
            c.execute("INSERT INTO accounts (name, balance) VALUES ('a', 5), ('a', 7)")
            with pytest.raises(psycopg.errors.RaiseException, match="duplicate names"):
                c.execute(schema)
            assert c.execute("SELECT COUNT(*), SUM(balance) FROM accounts").fetchone() == (2, 12)   # nothing was merged or dropped
            c.execute("DELETE FROM accounts WHERE account_id = (SELECT MAX(account_id) FROM accounts)")
            c.execute(schema)
            with pytest.raises(psycopg.errors.UniqueViolation):
                c.execute("INSERT INTO accounts (name, balance) VALUES ('a', 1)")
            c.execute(schema)       # and it is safe to run again
        finally:
            c.execute("SET search_path TO public")
            c.execute("DROP SCHEMA upg CASCADE")


@pytest.fixture
def deferred(monkeypatch):
    monkeypatch.setattr(server, "DEFERRED", True)
    with psycopg.connect(**CONN) as c:
        c.execute("TRUNCATE accounts, payments, webhook_events, webhook_endpoints, pending_credits RESTART IDENTITY CASCADE")
        c.execute("INSERT INTO accounts (name, balance) VALUES ('hub', 0), ('s1', 100000), ('s2', 100000)")


def pay(s, r, a):
    return server.app.test_client().post("/payments", json={"sender": s, "receiver": r, "amount": a}).status_code


def total():
    with psycopg.connect(**CONN) as c:
        return c.execute("SELECT (SELECT SUM(balance) FROM accounts) + COALESCE((SELECT SUM(amount) FROM pending_credits), 0)").fetchone()[0]


def test_a_funded_sender_is_never_refused_while_the_folder_runs(deferred):
    """The hub is paid by many, folded constantly, and also pays out. Every payment it makes while funded must succeed."""
    stop, refused = threading.Event(), []

    def folder():
        while not stop.is_set():
            server.fold_credits(server.get_connection, limit=10)

    t = threading.Thread(target=folder)
    t.start()
    for _ in range(30):
        assert pay("s1", "hub", 100) == 200
        assert pay("s2", "hub", 100) == 200
        code = pay("hub", "s1", 50)          # hub has at least 100 of credit in or folded, so 50 is always funded
        if code != 200:
            refused.append(code)
    stop.set()
    t.join()
    while server.fold_credits(server.get_connection):
        pass
    assert refused == [] and total() == 200000


def test_a_receiver_at_capacity_is_refused_instead_of_overflowing_the_fold(deferred):
    run_sql(f"UPDATE accounts SET balance = {server.CAPACITY} WHERE name = 'hub'")
    assert pay("s1", "hub", 10) == 400
    assert server.fold_credits(server.get_connection) == 0
