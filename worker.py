"""Delivers queued webhook events. Run it next to the web server:  python worker.py"""
import time

import webhooks
from server import get_connection

POLL_SECONDS = 2

if __name__ == "__main__":
    while True:
        counts = webhooks.deliver_pending(get_connection)
        if any(counts.values()):
            print("webhook deliveries:", counts, flush=True)
            if counts["delivered"]:
                continue          # there may be more waiting: go again at once instead of sleeping
        time.sleep(POLL_SECONDS)
