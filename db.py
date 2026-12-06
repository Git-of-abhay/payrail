"""Postgres connection pool, created lazily once per process.

Opening a Postgres connection costs a TCP handshake, authentication and a process start on the server, tens of
milliseconds, so doing it per request caps throughput and can exhaust the server's connection limit. A pool opens a few
connections once and lends them out. If every connection is busy for PAYRAIL_POOL_TIMEOUT seconds the caller gets a
PoolTimeout, which the API turns into a 503: an honest "busy, retry" instead of an ever-growing queue.

The pool is created on first use and re-created if the process id changes, because a pool must not be shared across a
fork (gunicorn forks its workers after importing the app).
"""
import os
import threading

from psycopg.conninfo import make_conninfo
from psycopg_pool import ConnectionPool, PoolTimeout  # noqa: F401  (PoolTimeout is re-exported for the API layer)

_lock = threading.Lock()
_pool = None
_pid = None


def get_pool():
    global _pool, _pid
    if _pool is None or _pid != os.getpid():
        with _lock:
            if _pool is None or _pid != os.getpid():
                conninfo = make_conninfo(
                    dbname=os.getenv("PGDATABASE"), user=os.getenv("PGUSER"), password=os.getenv("PGPASSWORD"),
                    host=os.getenv("PGHOST"), port=os.getenv("PGPORT"),
                )
                _pool = ConnectionPool(
                    conninfo,
                    min_size=int(os.getenv("PAYRAIL_POOL_MIN", "2")),
                    max_size=int(os.getenv("PAYRAIL_POOL_MAX", "10")),
                    timeout=float(os.getenv("PAYRAIL_POOL_TIMEOUT", "5")),
                    open=True,
                )
                _pid = os.getpid()
    return _pool


def connection():
    """Use as `with connection() as conn:`. Commits on success, rolls back on error, then returns the connection to the pool."""
    return get_pool().connection()
