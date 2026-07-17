"""One recovery-pull round per table.

Drives the page iterator from `supabase.py`, runs each row through a
mapper, writes the batch straight into the local DB via `ingest`, and
advances the watermark to the latest `order_col` seen.

Adapted from noah-replanning/services/supabase-puller/app/puller.py —
the HTTP POST to Warp is replaced by a direct DB ingest.
"""
from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta
from typing import Callable

from . import ingest, state, supabase
from .db import SessionLocal

log = logging.getLogger(__name__)

LOOKBACK_SECONDS = int(os.environ.get("PULLER_LOOKBACK_SECONDS", "3600"))


def _with_lookback(value: str | None) -> str | None:
    if not value or LOOKBACK_SECONDS <= 0:
        return value
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return value
    return (dt - timedelta(seconds=LOOKBACK_SECONDS)).isoformat()


def pull_table(
    *,
    table: str,
    mapper: Callable[[dict], dict | None],
    order_col: str,
    user_id: str | None,
    floor: str | None = None,
) -> dict:
    """Pull one table into the local DB. Returns aggregate stats.

    `floor` is an optional lower bound for the watermark (e.g. ignore mail
    older than some date). It only "lifts" the watermark; once the natural
    watermark passes the floor, the floor is a no-op.
    """
    if not user_id:
        raise ValueError(f"{table} pull requires user_id; refusing unscoped Supabase read")

    after = state.get(table, user_id=user_id, order_col=order_col)
    if floor and (after is None or floor > after):
        after = floor
    fetch_after = _with_lookback(after)
    log.info("pull %s after=%s fetch_after=%s", table, after, fetch_after)
    totals = {"fetched": 0, "ingested": 0, "updated": 0, "duplicates": 0, "errors": 0, "rounds": 0}

    db = SessionLocal()
    try:
        for page in supabase.iter_rows(table, user_id=user_id, order_col=order_col, after=fetch_after):
            totals["fetched"] += len(page)
            totals["rounds"] += 1
            wire = [m for m in (mapper(r) for r in page) if m is not None]
            totals["errors"] += len(page) - len(wire)
            stats = ingest.ingest_email_rows(db, wire)
            totals["ingested"] += stats["ingested"]
            totals["updated"] += stats["updated"]
            totals["duplicates"] += stats["duplicates"]
            totals["errors"] += stats["errors"]
            tail = page[-1].get(order_col)
            if tail:
                state.set_(table, tail if isinstance(tail, str) else str(tail),
                           user_id=user_id, order_col=order_col)
    finally:
        db.close()
    log.info("pull %s done %s", table, totals)
    return totals
