"""Signed webhook delivery for PayRail.

Flow: a payment commits together with one `webhook_events` row per active endpoint (the outbox). A worker
(`python worker.py`) claims due rows, POSTs the JSON, and records success or schedules a retry with backoff.
Receivers verify the `X-PayRail-Signature` header with `verify_signature` (HMAC-SHA256 over "<timestamp>.<body>").
"""
import hashlib
import hmac
import ipaddress
import json
import os
import secrets
import socket
import time
import urllib.error
import urllib.parse
import urllib.request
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

def check_url(url):
    """Return an error message, or None if the URL is acceptable as a webhook target.

    Webhook URLs are supplied by clients and the server calls them, so an unchecked URL could make PayRail
    probe its own network (SSRF). Allow only https to public addresses unless the operator opts in for local testing.
    """
    allow_private = os.getenv("PAYRAIL_ALLOW_PRIVATE_URLS") == "1"
    if not isinstance(url, str) or len(url) > 500:
        return "url must be text of at most 500 characters"
    try:
        parsed = urllib.parse.urlsplit(url)
        port = parsed.port
    except ValueError:
        return "url is not valid"
    if parsed.scheme not in ("https", "http") or (parsed.scheme == "http" and not allow_private):
        return "url must start with https://"
    if not parsed.hostname or parsed.username or parsed.password:
        return "url must have a host and no embedded credentials"
    try:
        addresses = {info[4][0] for info in socket.getaddrinfo(parsed.hostname, port or 443, proto=socket.IPPROTO_TCP)}
    except OSError:
        return "host could not be resolved"
    if not allow_private:
        for address in addresses:
            ip = ipaddress.ip_address(address)
            if ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_reserved or ip.is_multicast or ip.is_unspecified:
                return "url must point to a public address"
    return None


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


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):  # a redirect could hop to an internal address after our URL check
        return None


_opener = urllib.request.build_opener(_NoRedirect)


def _post(url, secret, event_id, event_type, body):
    request = urllib.request.Request(url, data=body, method="POST", headers={
        "Content-Type": "application/json",
        "User-Agent": "PayRail-Webhooks/1",
        "X-PayRail-Event": event_type,
        "X-PayRail-Delivery": str(event_id),
        "X-PayRail-Signature": sign(secret, body),
    })
    try:
        with _opener.open(request, timeout=TIMEOUT_SECONDS) as response:
            return 200 <= response.status < 300, f"HTTP {response.status}"
    except urllib.error.HTTPError as error:
        return False, f"HTTP {error.code}"
    except Exception as error:  # timeouts, refused connections, DNS failures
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
        problem = check_url(url)
        ok, detail = (False, problem) if problem else _post(url, secret, event_id, event_type, body)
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
