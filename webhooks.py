"""Signed webhook delivery for PayRail.

Flow: a payment commits together with one `webhook_events` row per active endpoint (the outbox). A worker
(`python worker.py`) claims due rows, POSTs the JSON, and records success or schedules a retry with backoff.
Receivers verify the `X-PayRail-Signature` header with `verify_signature` (HMAC-SHA256 over "<timestamp>.<body>").
"""
import hashlib
import hmac
import http.client
import ipaddress
import json
import os
import secrets
import socket
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

MAX_ATTEMPTS = 6
BACKOFF_SECONDS = 30  # delay before retry n is 30 * 2^(n-1): 30s, 1m, 2m, 4m, 8m
LEASE_SECONDS = 180   # a claimed event is invisible to other workers for this long
TIMEOUT_SECONDS = 5
DELIVERY_THREADS = 16   # events are sent in parallel; receivers order them with the event_id in the body (see README)
TOLERANCE_SECONDS = 300  # receivers should reject signatures older than this (replay protection)
EVENT_PAYMENT_SUCCEEDED = "payment.succeeded"


# --------------------------------------------------------------------- signing

def new_secret():
    return "whsec_" + secrets.token_urlsafe(24)


def sign(secret, body, timestamp=None):
    """Return the header value `t=<unix>,v1=<hex>` for this exact body."""
    timestamp = int(time.time()) if timestamp is None else int(timestamp)
    mac = hmac.new(secret.encode(), f"{timestamp}.".encode() + body, hashlib.sha256).hexdigest()
    return f"t={timestamp},v1={mac}"


def verify_signature(secret, header, body, tolerance=TOLERANCE_SECONDS, now=None):
    """What a receiver runs. True only for a correct signature on this body that is not too old."""
    try:
        parts = dict(item.split("=", 1) for item in header.split(","))
        timestamp = int(parts["t"])
        given = parts["v1"]
    except (AttributeError, KeyError, ValueError):
        return False
    now = time.time() if now is None else now
    if abs(now - timestamp) > tolerance:
        return False
    expected = hmac.new(secret.encode(), f"{timestamp}.".encode() + body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected.encode(), given.encode())  # constant-time: no timing leak about how many characters matched


# ------------------------------------------------------------------ URL safety

def resolve_target(url):
    """Validate a webhook URL and resolve it ONCE. Returns (error, parsed_url, port, ip).

    The caller must connect to the returned `ip`, never to the hostname again. Checking one DNS answer and then letting the
    HTTP library resolve the name a second time would let a hostile DNS server answer with a public address for the check
    and a private one for the connection (DNS rebinding).
    """
    allow_private = os.getenv("PAYRAIL_ALLOW_PRIVATE_URLS") == "1"
    if not isinstance(url, str) or len(url) > 500:
        return "url must be text of at most 500 characters", None, None, None
    try:
        parsed = urllib.parse.urlsplit(url)
        port = parsed.port
    except ValueError:
        return "url is not valid", None, None, None
    if parsed.scheme not in ("https", "http") or (parsed.scheme == "http" and not allow_private):
        return "url must start with https://", None, None, None
    if not parsed.hostname or parsed.username or parsed.password:
        return "url must have a host and no embedded credentials", None, None, None
    port = port or (443 if parsed.scheme == "https" else 80)
    try:
        addresses = [info[4][0] for info in socket.getaddrinfo(parsed.hostname, port, proto=socket.IPPROTO_TCP)]
    except OSError:
        return "host could not be resolved", None, None, None
    if not addresses:
        return "host could not be resolved", None, None, None
    if not allow_private:
        for address in addresses:
            ip = ipaddress.ip_address(address)
            if ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_reserved or ip.is_multicast or ip.is_unspecified:
                return "url must point to a public address", None, None, None
    return None, parsed, port, addresses[0]


def check_url(url):
    """Return an error message, or None if the URL is acceptable as a webhook target (used when registering)."""
    return resolve_target(url)[0]


# ---------------------------------------------------------------------- outbox

def enqueue_payment_event(cursor, payment_id, sender, receiver, amount):
    """Queue one event per active endpoint. Call inside the payment's transaction."""
    payload = json.dumps({
        "type": EVENT_PAYMENT_SUCCEEDED,
        "data": {"payment_id": payment_id, "sender": sender, "receiver": receiver, "amount": amount},
    })
    cursor.execute(
        """
        INSERT INTO webhook_events (payment_id, endpoint_id, event_type, payload)
        SELECT %s, endpoint_id, %s, %s::jsonb FROM webhook_endpoints WHERE active;
        """,
        (payment_id, EVENT_PAYMENT_SUCCEEDED, payload),
    )


class _PinnedHTTPS(http.client.HTTPSConnection):
    """HTTPS to a fixed IP address while still verifying the certificate for, and sending SNI for, the hostname."""

    def __init__(self, ip, port, hostname, timeout):
        super().__init__(hostname, port, timeout=timeout)
        self._ip = ip

    def connect(self):
        sock = socket.create_connection((self._ip, self.port), self.timeout)
        self.sock = self._context.wrap_socket(sock, server_hostname=self.host)


def _post(url, secret, event_id, event_type, body):
    problem, parsed, port, ip = resolve_target(url)    # the ONE resolution: we connect to this address, not to the name
    if problem:
        return False, problem
    path = (parsed.path or "/") + (f"?{parsed.query}" if parsed.query else "")
    headers = {
        "Content-Type": "application/json",
        "User-Agent": "PayRail-Webhooks/1",
        "X-PayRail-Event": event_type,
        "X-PayRail-Delivery": str(event_id),
        "X-PayRail-Signature": sign(secret, body),
    }
    try:
        if parsed.scheme == "https":
            conn = _PinnedHTTPS(ip, port, parsed.hostname, TIMEOUT_SECONDS)
        else:                                          # plain http is only possible with PAYRAIL_ALLOW_PRIVATE_URLS=1 (local testing)
            conn = http.client.HTTPConnection(ip, port, timeout=TIMEOUT_SECONDS)
            headers["Host"] = parsed.netloc
        try:
            conn.request("POST", path, body=body, headers=headers)   # http.client never follows redirects
            response = conn.getresponse()
            response.read(1024)
            return 200 <= response.status < 300, f"HTTP {response.status}"
        finally:
            conn.close()
    except Exception as error:  # timeouts, refused connections, TLS failures
        return False, type(error).__name__


def deliver_pending(connect, limit=200, now=None):
    """Deliver due events once. Returns {'delivered': n, 'retry': n, 'failed': n}.

    Events are claimed with a short lease (so two workers never send the same event at once and no database lock is
    held during the slow HTTP calls), delivered IN PARALLEL by a small thread pool, then marked delivered or rescheduled.
    Parallel delivery is what lets one worker keep up with thousands of payments a minute; the price is that events can
    arrive out of order, so every body carries `event_id` (strictly increasing in creation order) and receivers must de-duplicate by `event_id` (never discard an event just because a higher id arrived first; each is a different payment). Only an id
    already seen is skipped. After MAX_ATTEMPTS an event is marked 'failed' and kept.
    """
    now = now or datetime.now(timezone.utc)
    counts = {"delivered": 0, "retry": 0, "failed": 0}
    with connect() as conn, conn.cursor() as cursor:
        cursor.execute(
            """
            UPDATE webhook_events e SET next_attempt_at = %s
            FROM webhook_endpoints w
            WHERE e.event_id IN (
                SELECT e2.event_id FROM webhook_events e2
                JOIN webhook_endpoints w2 ON w2.endpoint_id = e2.endpoint_id
                WHERE e2.status = 'pending' AND w2.active AND e2.next_attempt_at <= %s
                ORDER BY e2.next_attempt_at LIMIT %s FOR UPDATE OF e2 SKIP LOCKED
            ) AND w.endpoint_id = e.endpoint_id
            RETURNING e.event_id, e.attempts, e.event_type, e.payload, w.url, w.secret;
            """,
            (now + timedelta(seconds=LEASE_SECONDS), now, limit),
        )
        claimed = cursor.fetchall()

    def deliver(row):
        event_id, attempts, event_type, payload, url, secret = row
        body = json.dumps({**payload, "event_id": event_id}, separators=(",", ":")).encode()
        ok, detail = _post(url, secret, event_id, event_type, body)
        attempts += 1
        with connect() as conn, conn.cursor() as cursor:
            if ok:
                cursor.execute(
                    "UPDATE webhook_events SET status='delivered', attempts=%s, delivered_at=%s, last_error=NULL WHERE event_id=%s;",
                    (attempts, now, event_id),
                )
                return "delivered"
            if attempts >= MAX_ATTEMPTS:
                cursor.execute("UPDATE webhook_events SET status='failed', attempts=%s, last_error=%s WHERE event_id=%s;", (attempts, detail, event_id))
                return "failed"
            delay = BACKOFF_SECONDS * 2 ** (attempts - 1)
            cursor.execute(
                "UPDATE webhook_events SET attempts=%s, last_error=%s, next_attempt_at=%s WHERE event_id=%s;",
                (attempts, detail, now + timedelta(seconds=delay), event_id),
            )
            return "retry"

    if claimed:
        with ThreadPoolExecutor(max_workers=min(DELIVERY_THREADS, len(claimed))) as pool:
            for outcome in pool.map(deliver, claimed):
                counts[outcome] += 1
    return counts
