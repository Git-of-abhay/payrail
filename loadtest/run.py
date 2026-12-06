"""End-to-end load test for PayRail: real gunicorn server, real worker, real Postgres, a local webhook receiver.

It checks correctness as well as speed. After every scenario it verifies that money is conserved, that the ledger
matches the successful payments, and that every payment produced a signed webhook that arrived and verified.

    python loadtest/run.py          (needs the PG* variables, a database it may create tables in, and gunicorn)
"""
import json
import os
import random
import statistics
import subprocess
import sys
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import psycopg
import requests

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
import webhooks  # noqa: E402

DB = os.environ.get("LOAD_DB", "payrail_load_db")
PORT = int(os.environ.get("LOAD_PORT", "5055"))
BASE = f"http://127.0.0.1:{PORT}"
ADMIN = "load-test-admin-token"
ACCOUNTS = 200
START_BALANCE = 10_000_000  # paise
SECONDS = float(os.environ.get("LOAD_SECONDS", "10"))


def pg(dbname=None, autocommit=False):
    return psycopg.connect(dbname=dbname or DB, user=os.getenv("PGUSER"), password=os.getenv("PGPASSWORD"),
                           host=os.getenv("PGHOST"), port=os.getenv("PGPORT"), autocommit=autocommit)


def reset():
    admin = pg("postgres", autocommit=True)
    exists = admin.execute("SELECT 1 FROM pg_database WHERE datname = %s", (DB,)).fetchone()
    if exists and DB != "payrail_load_db" and os.environ.get("LOAD_ALLOW_RESET") != "1":
        sys.exit(f"refusing to drop the existing database {DB!r}; the load test erases it. Use the default name or set LOAD_ALLOW_RESET=1.")
    admin.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
    admin.execute(f"CREATE DATABASE {DB}")
    admin.close()
    with pg() as c:
        c.execute((ROOT / "schema.sql").read_text())
        with c.cursor() as cur:
            cur.executemany("INSERT INTO accounts (name, balance) VALUES (%s, %s)",
                            [(f"acct_{i:03d}", START_BALANCE) for i in range(ACCOUNTS)])


class Receiver:
    """Local webhook endpoint: verifies every signature and counts deliveries per event id."""

    def __init__(self, secret_box):
        self.lock = threading.Lock()
        self.deliveries = {}   # event_id -> count
        self.bad_signatures = 0
        self.first_seen = {}   # payment_id -> time
        outer = self

        class H(BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
                ok = webhooks.verify_signature(secret_box["secret"], self.headers.get("X-PayRail-Signature", ""), body)
                eid = self.headers.get("X-PayRail-Delivery")
                with outer.lock:
                    if not ok:
                        outer.bad_signatures += 1
                    outer.deliveries[eid] = outer.deliveries.get(eid, 0) + 1
                    outer.first_seen.setdefault(json.loads(body)["data"]["payment_id"], time.time())
                self.send_response(200)
                self.end_headers()

            def log_message(self, *a):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), H)
        self.url = f"http://127.0.0.1:{self.server.server_port}/hook"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()


SUCCESS_TOTAL = 0   # logical payments the test saw succeed so far; the ledger must end up with exactly this many rows


def percentile(values, p):
    values = sorted(values)
    return values[min(len(values) - 1, int(len(values) * p))] if values else 0.0


def run_users(users, make_request, seconds):
    """Closed-loop users: each sends a request, waits for the reply, sends the next. Returns (latencies_ms, statuses, wall_s)."""
    lat, statuses, lock = [], {}, threading.Lock()
    stop = time.time() + seconds

    def worker(i):
        s = requests.Session()
        rnd = random.Random(i)
        while time.time() < stop:
            t = time.perf_counter()
            try:
                code = make_request(s, rnd)
            except Exception:
                code = "exception"
            ms = (time.perf_counter() - t) * 1000
            with lock:
                lat.append(ms)
                statuses[code] = statuses.get(code, 0) + 1

    start = time.time()
    threads = [threading.Thread(target=worker, args=(i,)) for i in range(users)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    return lat, statuses, time.time() - start


def spread(s, rnd):
    a, b = rnd.sample(range(ACCOUNTS), 2)
    return s.post(f"{BASE}/payments", json={"sender": f"acct_{a:03d}", "receiver": f"acct_{b:03d}", "amount": rnd.randint(1, 500)}, timeout=30).status_code


def hot_receiver(s, rnd):
    a = rnd.randrange(1, ACCOUNTS)
    return s.post(f"{BASE}/payments", json={"sender": f"acct_{a:03d}", "receiver": "acct_000", "amount": rnd.randint(1, 500)}, timeout=30).status_code


def hot_sender(s, rnd):
    b = rnd.randrange(1, ACCOUNTS)
    return s.post(f"{BASE}/payments", json={"sender": "acct_000", "receiver": f"acct_{b:03d}", "amount": rnd.randint(1, 50)}, timeout=30).status_code


def retry_storm(s, rnd):
    """The same payment, same key, sent 3 times at once (a client retrying on a timeout). It must take effect once."""
    a, b = rnd.sample(range(ACCOUNTS), 2)
    body = {"sender": f"acct_{a:03d}", "receiver": f"acct_{b:03d}", "amount": rnd.randint(1, 500)}
    key = "storm-" + uuid.uuid4().hex
    out = []
    def one():
        try:
            out.append(requests.post(f"{BASE}/payments", json=body, headers={"Idempotency-Key": key}, timeout=30).status_code)
        except Exception:
            out.append("exception")      # a failed send must count as a failure, not vanish
    ts = [threading.Thread(target=one) for _ in range(3)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    return 200 if out == [200, 200, 200] else "mixed:" + ",".join(map(str, sorted(out)))


def sustained(receiver_name, per_minute, seconds, workers=40):
    """Open loop: send exactly `per_minute` payments a minute, all to ONE receiver, whether or not replies keep up.
    A closed loop hides overload (users just slow down); an open loop shows it (latency and errors grow)."""
    interval = 60.0 / per_minute
    total = int(seconds / interval)
    lat, statuses, lock = [], {}, threading.Lock()
    start = time.perf_counter()
    counter = iter(range(total))
    cl = threading.Lock()

    def worker():
        s = requests.Session()
        rnd = random.Random(threading.get_ident())
        while True:
            with cl:
                i = next(counter, None)
            if i is None:
                return
            due = start + i * interval
            wait = due - time.perf_counter()
            if wait > 0:
                time.sleep(wait)
            a = rnd.randrange(1, ACCOUNTS)
            t = time.perf_counter()
            try:
                code = s.post(f"{BASE}/payments", json={"sender": f"acct_{a:03d}", "receiver": receiver_name, "amount": rnd.randint(1, 500)}, timeout=30).status_code
            except Exception:
                code = "exception"
            # latency counted from when the request was DUE, so a backlog shows up instead of being hidden
            ms = (time.perf_counter() - due) * 1000
            with lock:
                lat.append(ms)
                statuses[code] = statuses.get(code, 0) + 1

    ts = [threading.Thread(target=worker) for _ in range(workers)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    return lat, statuses, time.perf_counter() - start


def checks(receiver, label):
    """Correctness after a scenario. Waits for the webhook worker to drain."""
    deadline = time.time() + 90
    while time.time() < deadline:
        with pg() as c, c.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM webhook_events WHERE status = 'pending'")
            if cur.fetchone()[0] == 0:
                break
        time.sleep(1)
    with pg() as c, c.cursor() as cur:
        cur.execute("SELECT SUM(balance) + COALESCE((SELECT SUM(amount) FROM pending_credits), 0), MIN(balance) FROM accounts")
        total, lowest = cur.fetchone()
        cur.execute("SELECT COUNT(*) FROM payments")
        payments = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*), COUNT(*) FILTER (WHERE status='delivered'), COUNT(*) FILTER (WHERE status='failed') FROM webhook_events")
        events, delivered, failed = cur.fetchone()
    with receiver.lock:
        got = len(receiver.deliveries)
        dupes = sum(v - 1 for v in receiver.deliveries.values())
        bad = receiver.bad_signatures
    return {
        "money_conserved": total == ACCOUNTS * START_BALANCE, "lowest_balance": int(lowest), "ledger_rows": payments,
        "webhook_events": events, "delivered": delivered, "failed": failed, "events_received": got, "duplicate_deliveries": dupes, "bad_signatures": bad,
        "ledger_matches_successful_requests": payments == SUCCESS_TOTAL,
        "every_payment_notified": events == payments and delivered == events and got == events,
    }


def main():
    global SUCCESS_TOTAL
    reset()
    env = {**os.environ, "PGDATABASE": DB, "PAYRAIL_ADMIN_TOKEN": ADMIN, "PAYRAIL_ALLOW_PRIVATE_URLS": "1"}
    procs = [
        subprocess.Popen([sys.executable, "-m", "gunicorn", "-w", "4", "-k", "gthread", "--threads", "4", "-b", f"127.0.0.1:{PORT}", "--log-level", "warning", "server:app"], cwd=ROOT, env=env),
        subprocess.Popen([sys.executable, "worker.py"], cwd=ROOT, env=env, stdout=subprocess.DEVNULL),
    ]
    try:
        for _ in range(50):
            try:
                requests.get(BASE + "/", timeout=1)
                break
            except Exception:
                time.sleep(0.3)
        box = {}
        receiver = Receiver(box)
        reg = requests.post(f"{BASE}/webhooks", json={"url": receiver.url}, headers={"Authorization": f"Bearer {ADMIN}"}, timeout=10)
        box["secret"] = reg.json()["secret"]

        report = {"hardware": os.environ.get("LOAD_HW", ""), "seconds_per_level": SECONDS, "accounts": ACCOUNTS, "scenarios": []}
        plan = [("spread, 10 users", 10, spread), ("spread, 50 users", 50, spread), ("spread, 100 users", 100, spread),
                ("hot receiver, 50 users", 50, hot_receiver), ("hot sender, 50 users", 50, hot_sender), ("retry storm, 30 users x 3 sends", 30, retry_storm)]
        # frontend page
        fe = [requests.get(BASE + "/", timeout=10).status_code for _ in range(20)]
        report["frontend_home_page_ok"] = fe.count(200)
        only = os.environ.get("LOAD_ONLY")
        if only == "sustained":
            plan = []
        per_min = int(os.environ.get("LOAD_PER_MINUTE", "10000"))
        sustain_s = float(os.environ.get("LOAD_SUSTAIN_SECONDS", "60"))
        if only in (None, "sustained"):
            lat, statuses, wall = sustained("acct_000", per_min, sustain_s)
            res = {"name": f"sustained {per_min}/min to ONE receiver for {int(sustain_s)}s (open loop)", "target_per_minute": per_min,
                   "requests": len(lat), "achieved_per_minute": round(len(lat) / wall * 60), "statuses": {str(k): v for k, v in sorted(statuses.items(), key=lambda kv: str(kv[0]))},
                   "p50_ms": round(statistics.median(lat), 1), "p95_ms": round(percentile(lat, .95), 1), "p99_ms": round(percentile(lat, .99), 1), "max_ms": round(max(lat), 1)}
            drain_start = time.time()
            SUCCESS_TOTAL += statuses.get(200, 0)
            res.update(checks(receiver, "sustained"))
            res["seconds_to_deliver_all_webhooks_after_load_ended"] = round(time.time() - drain_start, 1)
            report["scenarios"].append(res)
            print(json.dumps(res), flush=True)
        for name, users, fn in plan:
            lat, statuses, wall = run_users(users, fn, SECONDS)
            total = len(lat)
            res = {"name": name, "users": users, "requests": total, "rps": round(total / wall, 1), "statuses": {str(k): v for k, v in sorted(statuses.items(), key=lambda kv: str(kv[0]))},
                   "p50_ms": round(statistics.median(lat), 1), "p95_ms": round(percentile(lat, .95), 1), "p99_ms": round(percentile(lat, .99), 1), "max_ms": round(max(lat), 1)}
            SUCCESS_TOTAL += statuses.get(200, 0)     # a storm's three sends are ONE logical payment, and it counts as 200 only if all three were
            res.update(checks(receiver, name))
            report["scenarios"].append(res)
            print(json.dumps(res), flush=True)
        Path(ROOT / "loadtest" / os.environ.get("LOAD_OUT", "last_run.json")).write_text(json.dumps(report, indent=1))
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            try:
                p.wait(10)
            except Exception:
                p.kill()


if __name__ == "__main__":
    main()
