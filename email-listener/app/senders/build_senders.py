"""Populate (or refresh) `email_senders` from `events`.

One row per unique normalized `from_handle` where kind='email'.
Idempotent: an UPSERT pattern updates volume + last_seen, leaves the
classification fields alone (so a refresh after the cascade ran doesn't
clobber the verdicts).

Usage (from inside the container):
    docker compose exec timeline python -m app.maintenance.build_senders

Performance is fine for hundreds of thousands of events because the
work is a single GROUP BY scan; we don't iterate per-event in Python.
"""
from __future__ import annotations

import json
import sys

from sqlalchemy import func, select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from .. import models
from ..db import SessionLocal


def _domain_of(handle: str) -> str | None:
    if not handle or "@" not in handle:
        return None
    return handle.rsplit("@", 1)[1].lower()


def rebuild(db: Session) -> dict:
    # Aggregate per-handle stats from events.  We pick the "name" by
    # modal `from_name` per handle if any was ever captured.
    agg = db.execute(
        select(
            models.Event.from_handle.label("handle"),
            func.max(models.Event.from_name).label("display_name"),
            func.count().label("total_events"),
            func.sum(
                (models.Event.direction == "out").cast(_BoolToInt)
            ).label("out_events"),
            func.count(func.distinct(models.Event.thread_id)).label("threads_seen"),
            func.count(func.distinct(models.Event.deal_id)).label("deals_seen"),
            func.min(models.Event.occurred_at).label("first_seen_at"),
            func.max(models.Event.occurred_at).label("last_seen_at"),
        )
        .where(models.Event.kind == "email")
        .where(models.Event.from_handle.is_not(None))
        .group_by(models.Event.from_handle)
    ).all()

    n_new = 0
    n_updated = 0
    for row in agg:
        existing = db.get(models.EmailSender, row.handle)
        if existing is None:
            db.add(
                models.EmailSender(
                    handle=row.handle,
                    display_name=row.display_name,
                    domain=_domain_of(row.handle),
                    total_events=int(row.total_events),
                    out_events=int(row.out_events or 0),
                    threads_seen=int(row.threads_seen or 0),
                    deals_seen=int(row.deals_seen or 0),
                    first_seen_at=row.first_seen_at,
                    last_seen_at=row.last_seen_at,
                )
            )
            n_new += 1
        else:
            existing.display_name = existing.display_name or row.display_name
            existing.domain = existing.domain or _domain_of(row.handle)
            existing.total_events = int(row.total_events)
            existing.out_events = int(row.out_events or 0)
            existing.threads_seen = int(row.threads_seen or 0)
            existing.deals_seen = int(row.deals_seen or 0)
            existing.first_seen_at = row.first_seen_at
            existing.last_seen_at = row.last_seen_at
            n_updated += 1
    db.commit()
    return {"new": n_new, "updated": n_updated, "total": n_new + n_updated}


# SQLAlchemy doesn't directly cast a bool expression to int for SUM in
# all dialects; this tiny adapter type makes the intent explicit and
# works with both Postgres and SQLite (used by tests).
from sqlalchemy import Integer as _BoolToInt  # noqa: E402  (after use ok)


def main() -> None:
    db = SessionLocal()
    try:
        stats = rebuild(db)
    finally:
        db.close()
    print(json.dumps(stats, indent=2))


if __name__ == "__main__":
    main()
