"""An optional replay cache in front of the idempotency table, speaking RESP to Mini-Redis (or any Redis).

What it does: after a payment COMMITS, its idempotency key and request hash are stored with a TTL. A retry that finds its
key here is answered without touching Postgres.

What it can never do: decide a payment. The cache is written only after the database commit, so a hit means the payment
exists. A miss, an error, a timeout or an unreachable cache all fall through to the database, whose unique index is still
what guarantees "once". Losing the cache only makes retries slower. After a failure the cache is skipped for a few
seconds (a circuit breaker) so a dead cache cannot add its timeout to every request.

Enable with PAYRAIL_CACHE=host:port.
"""
import json
import os
import socket
import threading
import time

TTL_SECONDS = 24 * 3600
TIMEOUT = 0.05          # 50 ms: a cache that is slower than the database is not a cache
BREAKER_SECONDS = 5


def _encode(args):
    return b"*%d\r\n" % len(args) + b"".join(b"$%d\r\n%s\r\n" % (len(a), a) for a in args)


class ReplayCache:
    def __init__(self, address=None):
        address = address if address is not None else os.getenv("PAYRAIL_CACHE")
        self.address = None
        if address:
            host, _, port = address.rpartition(":")
            self.address = (host or "127.0.0.1", int(port))
        # Two Payrail databases sharing one cache must not answer each other's retries: namespace the keys.
        self.prefix = b"payrail:" + os.getenv("PAYRAIL_CACHE_NAMESPACE", os.getenv("PGDATABASE", "default")).encode() + b":idem:"
        self.local = threading.local()
        self.down_until = 0.0
        self.hits = self.misses = self.errors = 0

    @property
    def enabled(self):
        return self.address is not None

    def _sock(self):
        s = getattr(self.local, "sock", None)
        if s is None:
            s = socket.create_connection(self.address, timeout=TIMEOUT)
            s.settimeout(TIMEOUT)
            self.local.sock, self.local.buf = s, b""
        return s

    def _call(self, *args):
        sock = self._sock()
        sock.sendall(_encode([a if isinstance(a, bytes) else str(a).encode() for a in args]))
        while b"\r\n" not in self.local.buf:
            chunk = sock.recv(65536)
            if not chunk:
                raise ConnectionError("cache closed the connection")
            self.local.buf += chunk
        line, self.local.buf = self.local.buf.split(b"\r\n", 1)
        if line[:1] == b"$":
            n = int(line[1:])
            if n < 0:
                return None
            while len(self.local.buf) < n + 2:
                chunk = sock.recv(65536)
                if not chunk:
                    raise ConnectionError("cache closed the connection")
                self.local.buf += chunk
            data, self.local.buf = self.local.buf[:n], self.local.buf[n + 2:]
            return data
        if line[:1] in (b"+", b":"):
            return line[1:]
        raise ConnectionError("cache replied with an error")

    def _guarded(self, fn):
        if not self.enabled or time.time() < self.down_until:
            return None
        try:
            return fn()
        except Exception:
            self.errors += 1
            self.down_until = time.time() + BREAKER_SECONDS
            s = getattr(self.local, "sock", None)
            if s is not None:
                s.close()
            self.local.sock = None
            return None

    def get(self, key):
        """{'hash':..., 'payment_id':...} for a committed payment, or None. Never raises."""
        raw = self._guarded(lambda: self._call(b"GET", self.prefix + key.encode()))
        if raw is None:
            self.misses += 1
            return None
        try:
            value = json.loads(raw)
            if isinstance(value, dict) and isinstance(value.get("payment_id"), int) and isinstance(value.get("hash"), str):
                self.hits += 1
                return value
        except ValueError:
            pass
        self.misses += 1      # garbage in the cache is ignored; the database decides
        return None

    def set(self, key, digest, payment_id):
        """Remember a COMMITTED payment. Never raises."""
        payload = json.dumps({"hash": digest, "payment_id": payment_id}).encode()
        self._guarded(lambda: self._call(b"SET", self.prefix + key.encode(), payload, b"EX", TTL_SECONDS))
