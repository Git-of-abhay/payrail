"""Background jobs. Run it next to the web server:  python worker.py

  * delivers queued webhook events
  * when PAYRAIL_DEFERRED_CREDITS=1, folds pending credits into balances about every 100 ms
"""
import threading
import time

import webhooks
from server import DEFERRED, fold_credits, get_connection

POLL_SECONDS = 2
FOLD_SECONDS = 0.1


def fold_loop():
    while True:
        try:
            merged = fold_credits(get_connection)
        except Exception as exc:        # a failed fold changes nothing (one transaction); try again
            print("fold failed:", exc, flush=True)
            merged = 0
        if not merged:
            time.sleep(FOLD_SECONDS)


if __name__ == "__main__":
    # Always run the folder (cheap when nothing is pending): turning DEFERRED off must not strand credits that are already committed.
    threading.Thread(target=fold_loop, daemon=True).start()
    while True:
        try:
            counts = webhooks.deliver_pending(get_connection)
        except Exception as exc:      # PostgreSQL briefly down, a pool timeout: log and keep the worker alive
            print("delivery loop error, retrying:", exc, flush=True)
            time.sleep(POLL_SECONDS)
            continue
        if any(counts.values()):
            print("webhook deliveries:", counts, flush=True)
            if counts["delivered"]:
                continue          # there may be more waiting: go again at once instead of sleeping
        time.sleep(POLL_SECONDS)
