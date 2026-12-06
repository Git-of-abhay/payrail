import json
import os
import socket
import threading

import psycopg
import pytest

os.environ["PGDATABASE"] = "payrail_test_db"

import server  # noqa: E402
from cache import ReplayCache  # noqa: E402
from server import app  # noqa: E402


class FakeRedis:
    """A minimal in-process RESP server that understands GET and SET: enough to test the cache without Mini-Redis."""

    def __init__(self):
        self.data, self.calls, self.mode = {}, [], "ok"
        self.sock = socket.socket()
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(16)
        self.port = self.sock.getsockname()[1]
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        while True:
            try:
                c, _ = self.sock.accept()
            except OSError:
                return
            threading.Thread(target=self._serve, args=(c,), daemon=True).start()

    def _serve(self, c):
        f = c.makefile("rb")
        while True:
            head = f.readline()
            if not head:
                return
            args = []
            for _ in range(int(head[1:])):
                n = int(f.readline()[1:])
                args.append(f.read(n))
                f.read(2)
            self.calls.append(args[0])
            if self.mode == "hang":
                continue
            if args[0] == b"GET":
                v = self.data.get(args[1])
                if self.mode == "garbage" and v is not None:
                    v = b"not json"
                c.sendall(b"$-1\r\n" if v is None else b"$%d\r\n%s\r\n" % (len(v), v))
            else:
                self.data[args[1]] = args[2]
                c.sendall(b"+OK\r\n")

    def close(self):
        self.sock.close()


@pytest.fixture
def fake(monkeypatch):
    f = FakeRedis()
    monkeypatch.setattr(server, "cache", ReplayCache(f"127.0.0.1:{f.port}"))
    yield f
    f.close()


@pytest.fixture(autouse=True)
def fresh():
    with psycopg.connect(dbname="payrail_test_db", user=os.getenv("PGUSER"), password=os.getenv("PGPASSWORD"), host=os.getenv("PGHOST"), port=os.getenv("PGPORT")) as c:
        c.execute("TRUNCATE accounts, payments, webhook_events, webhook_endpoints RESTART IDENTITY")
        c.execute("INSERT INTO accounts (name, balance) VALUES ('abhay', 100000), ('rahul', 100000)")


def pay(key, amount=100):
    return app.test_client().post("/payments", json={"sender": "abhay", "receiver": "rahul", "amount": amount}, headers={"Idempotency-Key": key})


def test_the_first_request_is_stored_in_the_cache_after_it_commits(fake):
    r = pay("cache-key-1")
    assert r.status_code == 200 and r.get_json()["replayed"] is False
    stored = json.loads(fake.data[server.cache.prefix + b"cache-key-1"])
    assert stored["payment_id"] == r.get_json()["payment_id"]


def test_a_retry_is_answered_from_the_cache_without_touching_the_database(fake, monkeypatch):
    first = pay("cache-key-2")
    monkeypatch.setattr(server, "record_payment", lambda *a, **k: (_ for _ in ()).throw(AssertionError("database was used")))
    again = pay("cache-key-2")
    assert again.status_code == 200
    body = again.get_json()
    assert body["replayed"] is True and body["cached"] is True and body["payment_id"] == first.get_json()["payment_id"]


def test_a_cached_key_with_a_different_payment_is_refused(fake):
    pay("cache-key-3", amount=100)
    assert pay("cache-key-3", amount=999).status_code == 422


def test_a_lost_cache_falls_back_to_the_database_and_still_moves_money_once(fake):
    pay("cache-key-4")
    fake.data.clear()                     # the cache forgot everything
    again = pay("cache-key-4")
    assert again.status_code == 200 and again.get_json()["replayed"] is True and not again.get_json().get("cached")
    with psycopg.connect(dbname="payrail_test_db", user=os.getenv("PGUSER"), password=os.getenv("PGPASSWORD"), host=os.getenv("PGHOST"), port=os.getenv("PGPORT")) as c:
        assert c.execute("SELECT balance FROM accounts WHERE name='abhay'").fetchone()[0] == 99900


def test_garbage_in_the_cache_is_ignored(fake):
    pay("cache-key-5")
    fake.mode = "garbage"
    again = pay("cache-key-5")
    assert again.status_code == 200 and again.get_json()["replayed"] is True


def test_an_unreachable_cache_never_breaks_payments(monkeypatch):
    monkeypatch.setattr(server, "cache", ReplayCache("127.0.0.1:1"))    # nothing listens on port 1
    assert pay("cache-key-6").status_code == 200
    assert pay("cache-key-6").get_json()["replayed"] is True            # the database still enforces once


def test_a_hanging_cache_is_cut_off_and_then_skipped(monkeypatch):
    f = FakeRedis()
    f.mode = "hang"
    c = ReplayCache(f"127.0.0.1:{f.port}")
    monkeypatch.setattr(server, "cache", c)
    assert pay("cache-key-7").status_code == 200
    assert c.errors >= 1 and c.down_until > 0           # the breaker opened: later requests skip the cache entirely
    before = len(f.calls)
    assert pay("cache-key-8").status_code == 200
    assert len(f.calls) == before
    f.close()
