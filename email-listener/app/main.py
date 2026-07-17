"""Entry point: realtime email listener + recovery pull loop.

Creates tables on boot, starts Supabase Realtime for live `email_cache`
rows, and keeps a watermark-based recovery scan for startup catch-up and
websocket gaps. Optionally runs the relationship-tagging cascade after
each recovery round (CT_AUTO_TAG=1).

Adapted from noah-replanning/services/supabase-puller/app/main.py —
email-only, writes to a local DB, no iMessage table.
"""
from __future__ import annotations

import logging
import os
import signal
import threading
import time

from . import mappers, puller, realtime
from .db import init_db

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s | %(message)s",
)
log = logging.getLogger("email-listener")

INTERVAL_SECONDS = int(
    os.environ.get("PULLER_RECOVERY_INTERVAL_SECONDS")
    or os.environ.get("PULLER_INTERVAL_SECONDS", "300")
)
REALTIME_ENABLED = os.environ.get("PULLER_REALTIME_ENABLED", "1").strip().lower() not in {
    "0", "false", "no", "off",
}
AUTO_TAG = os.environ.get("CT_AUTO_TAG", "0").strip().lower() not in {"0", "false", "no", "off", ""}

LEGACY_DUNCAN_USER_ID = "6d7a9ad7-d468-4ae8-99bb-d54917d14e8b"
DUNCAN_USER_ID = os.environ.get("DUNCAN_USER_ID", LEGACY_DUNCAN_USER_ID)
ALLOW_DUNCAN_DEFAULT = os.environ.get("CT_ALLOW_DUNCAN_DEFAULT", "0").strip().lower() in {
    "1", "true", "yes", "on",
}
EMAIL_USER_ID = (
    os.environ.get("REALTOR_USER_ID")
    or os.environ.get("SUPABASE_EMAIL_USER_ID")
    or os.environ.get("EMAIL_USER_ID")
    or (DUNCAN_USER_ID if ALLOW_DUNCAN_DEFAULT else "")
).strip()

if not EMAIL_USER_ID:
    raise SystemExit(
        "Set REALTOR_USER_ID, SUPABASE_EMAIL_USER_ID, or EMAIL_USER_ID for the realtor mailbox. "
        "The listener no longer falls back to the Duncan dataset unless CT_ALLOW_DUNCAN_DEFAULT=1."
    )

TABLES = [
    {
        "table": "email_cache",
        "mapper": mappers.email_row,
        # email_cache.received_at is NULL on every row — live data is
        # timestamped in internal_date. Order + watermark on that column.
        "order_col": os.environ.get("EMAIL_ORDER_COL", "internal_date"),
        "user_id": EMAIL_USER_ID,
        "floor": (os.environ.get("EMAIL_SINCE") or "").strip() or None,
    },
]

_stop = False


def _handle_signal(signum, _frame):
    global _stop
    log.info("signal %s received, stopping after current round", signum)
    _stop = True


signal.signal(signal.SIGTERM, _handle_signal)
signal.signal(signal.SIGINT, _handle_signal)


def run_once() -> None:
    for cfg in TABLES:
        try:
            puller.pull_table(
                table=cfg["table"],
                mapper=cfg["mapper"],
                order_col=cfg["order_col"],
                user_id=cfg.get("user_id"),
                floor=cfg.get("floor"),
            )
        except Exception:  # noqa: BLE001 — keep the loop alive across blips
            log.exception("pull failed for table=%s", cfg["table"])
    if AUTO_TAG:
        try:
            from .tag import run_tagging

            log.info("auto-tag: %s", run_tagging())
        except Exception:  # noqa: BLE001
            log.exception("auto-tag failed")


def _realtime_tables() -> list[realtime.RealtimeTable]:
    out: list[realtime.RealtimeTable] = []
    for cfg in TABLES:
        if not cfg.get("user_id"):
            continue
        out.append(realtime.RealtimeTable(
            table=cfg["table"],
            mapper=cfg["mapper"],
            order_col=cfg["order_col"],
            user_id=cfg["user_id"],
        ))
    return out


def _run_realtime() -> None:
    try:
        import asyncio

        asyncio.run(realtime.subscribe_forever(_realtime_tables()))
    except Exception:  # noqa: BLE001
        log.exception("realtime worker exited unexpectedly")


def main() -> None:
    init_db()
    log.info(
        "listener starting realtime=%s recovery_interval=%ss auto_tag=%s tables=%s",
        REALTIME_ENABLED, INTERVAL_SECONDS, AUTO_TAG,
        [f"{c['table']}(user={c.get('user_id')},order={c['order_col']})" for c in TABLES],
    )
    if REALTIME_ENABLED:
        threading.Thread(target=_run_realtime, name="supabase-realtime", daemon=True).start()

    while not _stop:
        run_once()
        for _ in range(INTERVAL_SECONDS):
            if _stop:
                break
            time.sleep(1)
    log.info("listener stopped cleanly")


if __name__ == "__main__":
    main()
