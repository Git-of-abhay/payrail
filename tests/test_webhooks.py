import json
import os
import threading
import time
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import psycopg
import pytest

os.environ["PGDATABASE"] = "payrail_test_db"
os.environ["PAYRAIL_ADMIN_TOKEN"] = "test-admin-token"
os.environ["PAYRAIL_ALLOW_PRIVATE_URLS"] = "1"  # tests receive webhooks on 127.0.0.1

import webhooks  # noqa: E402
from server import app, get_connection  # noqa: E402

AUTH = {"Authorization": "Bearer test-admin-token"}


class Receiver:
    """A tiny local webhook receiver that records requests and answers with a settable status."""

    def __init__(self):
        self.status = 200
        self.seen = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
                outer.seen.append(({k.lower(): v for k, v in self.headers.items()}, body))
                self.send_response(outer.status)
                if outer.status in (301, 302):
                    self.send_header("Location", "http://127.0.0.1:1/elsewhere")
                self.end_headers()

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.request_queue_size = 128
        self.url = f"http://127.0.0.1:{self.server.server_port}/hook"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()


@pytest.fixture
def receiver():
    r = Receiver()
    yield r
    r.close()


@pytest.fixture(autouse=True)
def fresh():
    with get_connection() as c, c.cursor() as cur:
        cur.execute("TRUNCATE accounts, payments, webhook_events, webhook_endpoints RESTART IDENTITY;")
        cur.execute("INSERT INTO accounts (name, balance) VALUES ('abhay', 100000), ('rahul', 100000);")


def register(url):
    r = app.test_client().post("/webhooks", json={"url": url}, headers=AUTH)
    assert r.status_code == 201, r.get_json()
    return r.get_json()


def pay(**kw):
    body = {"sender": "abhay", "receiver": "rahul", "amount": 250, **kw}
    return app.test_client().post("/payments", json=body)


def events():
    with get_connection() as c, c.cursor() as cur:
        cur.execute("SELECT status, attempts, last_error, next_attempt_at FROM webhook_events ORDER BY event_id;")
        return cur.fetchall()


# ---- signing -------------------------------------------------------------------------------------------------

def test_a_valid_signature_verifies():
    body = b'{"a":1}'
    header = webhooks.sign("whsec_x", body, timestamp=1_000_000)
    assert webhooks.verify_signature("whsec_x", header, body, now=1_000_010)


def test_tampered_body_wrong_secret_and_old_timestamps_are_rejected():
    body = b'{"amount":250}'
    header = webhooks.sign("whsec_x", body, timestamp=1_000_000)
    assert not webhooks.verify_signature("whsec_x", header, b'{"amount":999}', now=1_000_010)
    assert not webhooks.verify_signature("whsec_other", header, body, now=1_000_010)
    assert not webhooks.verify_signature("whsec_x", header, body, now=1_000_000 + 301)  # replay of an old delivery


@pytest.mark.parametrize("header", ["", "garbage", "t=abc,v1=00", "t=1", "v1=00", None])
def test_malformed_signature_headers_are_rejected_not_crashed(header):
    assert webhooks.verify_signature("whsec_x", header, b"{}", now=1) is False


# ---- URL safety ----------------------------------------------------------------------------------------------

@pytest.mark.parametrize("url", ["ftp://example.com/x", "javascript:alert(1)", "https://user:pw@example.com/x", "https:///nohost", "x" * 600, 123, None])
def test_bad_urls_are_refused(url):
    assert webhooks.check_url(url)


def test_private_and_loopback_addresses_are_refused_in_production_mode(monkeypatch):
    monkeypatch.delenv("PAYRAIL_ALLOW_PRIVATE_URLS")
    for url in ("https://127.0.0.1/x", "https://10.0.0.5/x", "https://192.168.1.1/x", "https://169.254.169.254/latest/meta-data", "https://[::1]/x"):
        assert webhooks.check_url(url) == "url must point to a public address", url
    assert webhooks.check_url("http://example.com/x") == "url must start with https://"


# ---- management endpoints ------------------------------------------------------------------------------------

def test_management_needs_the_admin_token(receiver):
    c = app.test_client()
    assert c.post("/webhooks", json={"url": receiver.url}).status_code == 401
    assert c.post("/webhooks", json={"url": receiver.url}, headers={"Authorization": "Bearer wrong"}).status_code == 401
    assert c.get("/webhooks").status_code == 401


def test_management_is_off_when_no_token_is_configured(receiver, monkeypatch):
    monkeypatch.delenv("PAYRAIL_ADMIN_TOKEN")
    assert app.test_client().post("/webhooks", json={"url": receiver.url}, headers=AUTH).status_code == 503


def test_secret_is_shown_once_and_never_listed(receiver):
    made = register(receiver.url)
    assert made["secret"].startswith("whsec_")
    listing = app.test_client().get("/webhooks", headers=AUTH).get_json()
    assert listing["endpoints"][0]["url"] == receiver.url
    assert "secret" not in json.dumps(listing)


def test_disabled_endpoints_stop_receiving_events(receiver):
    made = register(receiver.url)
    assert app.test_client().delete(f"/webhooks/{made['endpoint_id']}", headers=AUTH).status_code == 200
    pay()
    assert events() == []


# ---- outbox --------------------------------------------------------------------------------------------------

def test_a_payment_queues_one_event_per_active_endpoint(receiver):
    register(receiver.url)
    register(receiver.url)
    pay()
    assert [e[0] for e in events()] == ["pending", "pending"]


def test_failed_payments_and_replays_queue_nothing_extra(receiver):
    register(receiver.url)
    assert pay(amount=10**8).status_code == 400  # more than the balance
    assert events() == []
    headers = {"Idempotency-Key": "order-hook-1"}
    c = app.test_client()
    body = {"sender": "abhay", "receiver": "rahul", "amount": 100}
    c.post("/payments", json=body, headers=headers)
    c.post("/payments", json=body, headers=headers)  # replay
    assert len(events()) == 1


# ---- delivery ------------------------------------------------------------------------------------------------

def test_delivery_sends_a_verifiable_signed_body(receiver):
    secret = register(receiver.url)["secret"]
    pay()
    assert webhooks.deliver_pending(get_connection) == {"delivered": 1, "retry": 0, "failed": 0}
    headers, body = receiver.seen[0]
    assert webhooks.verify_signature(secret, headers["x-payrail-signature"], body)
    assert headers["x-payrail-event"] == "payment.succeeded"
    data = json.loads(body)["data"]
    assert (data["sender"], data["receiver"], data["amount"]) == ("abhay", "rahul", 250)
    assert events()[0][0] == "delivered"


def test_a_failing_receiver_is_retried_with_growing_delays_then_given_up_on(receiver):
    receiver.status = 500
    register(receiver.url)
    pay()
    now = datetime.now(timezone.utc)
    previous_gap = timedelta(0)
    for attempt in range(1, webhooks.MAX_ATTEMPTS + 1):
        result = webhooks.deliver_pending(get_connection, now=now)
        status, attempts, error, next_at = events()[0]
        assert attempts == attempt and error == "HTTP 500"
        if attempt < webhooks.MAX_ATTEMPTS:
            assert result["retry"] == 1 and status == "pending"
            gap = next_at - now
            assert gap > previous_gap  # exponential backoff: each wait is longer than the last
            previous_gap = gap
            now = next_at + timedelta(seconds=1)
    assert status == "failed"
    assert webhooks.deliver_pending(get_connection, now=now + timedelta(days=1)) == {"delivered": 0, "retry": 0, "failed": 0}


def test_an_event_is_not_retried_before_its_time(receiver):
    receiver.status = 500
    register(receiver.url)
    pay()
    now = datetime.now(timezone.utc)
    webhooks.deliver_pending(get_connection, now=now)
    assert webhooks.deliver_pending(get_connection, now=now + timedelta(seconds=5)) == {"delivered": 0, "retry": 0, "failed": 0}
    assert len(receiver.seen) == 1


def test_a_receiver_that_recovers_gets_the_event_on_retry(receiver):
    receiver.status = 503
    register(receiver.url)
    pay()
    now = datetime.now(timezone.utc)
    webhooks.deliver_pending(get_connection, now=now)
    receiver.status = 200
    assert webhooks.deliver_pending(get_connection, now=now + timedelta(minutes=5))["delivered"] == 1
    assert events()[0][:2] == ("delivered", 2)


def test_redirects_are_not_followed(receiver):
    receiver.status = 302
    register(receiver.url)
    pay()
    result = webhooks.deliver_pending(get_connection)
    assert result["retry"] == 1 and events()[0][2] == "HTTP 302"


def test_one_dead_endpoint_does_not_block_a_healthy_one(receiver):
    register("http://127.0.0.1:1/dead")  # nothing listens here
    healthy = Receiver()
    try:
        register(healthy.url)
        pay()
        result = webhooks.deliver_pending(get_connection)
        assert result == {"delivered": 1, "retry": 1, "failed": 0}
    finally:
        healthy.close()


def test_two_workers_never_send_the_same_event_twice(receiver):
    register(receiver.url)
    pay()
    results = []
    threads = [threading.Thread(target=lambda: results.append(webhooks.deliver_pending(get_connection))) for _ in range(4)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert sum(r["delivered"] for r in results) == 1
    assert len(receiver.seen) == 1


def test_parallel_delivery_sends_every_event_once_with_increasing_ids(receiver):
    register(receiver.url)
    for i in range(60):
        assert pay(amount=1 + i).status_code == 200
    result = webhooks.deliver_pending(get_connection, limit=200)
    if result != {"delivered": 60, "retry": 0, "failed": 0}:
        with get_connection() as conn, conn.cursor() as cur:
            cur.execute("SELECT status, attempts, last_error, COUNT(*) FROM webhook_events GROUP BY 1,2,3")
            detail = cur.fetchall()
        raise AssertionError(f"result={result} events={detail}")
    ids = sorted(json.loads(body)["event_id"] for _, body in receiver.seen)
    assert ids == sorted(set(ids)) and len(ids) == 60       # each event arrived exactly once
    assert ids == list(range(ids[0], ids[0] + 60))          # and ids are consecutive, so a receiver can order and de-duplicate them
