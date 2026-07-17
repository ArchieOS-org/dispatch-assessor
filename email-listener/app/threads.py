"""Thread key derivation + find-or-create helper.

A thread is identified by its participant set. Same parties (regardless
of message direction or order) = same thread_key = same Thread row.

The key is SHA-1 hex of the sorted, normalized handles joined by `|`.
Events without any handle don't get a thread (thread_id stays NULL).

Threading exists here only so the co-occurrence tagging stage has thread
context to work with. Copied from
noah-replanning/services/timeline/app/threads.py (deal wiring dropped —
this standalone has no deals).
"""
from __future__ import annotations

import hashlib
from datetime import datetime

from sqlalchemy.orm import Session

from . import models
from .normalize import normalize_handle


def thread_key_for(handles: list[str | None]) -> str | None:
    """Deterministic SHA-1 hex over the sorted, normalized handle set.

    Returns None if no usable handle was provided.
    """
    norm = sorted({h for h in (normalize_handle(x) for x in handles) if h})
    if not norm:
        return None
    return hashlib.sha1("|".join(norm).encode()).hexdigest()


def find_or_create_thread(
    db: Session,
    handles: list[str | None],
    occurred_at: datetime,
) -> models.Thread | None:
    """Resolve a Thread for the given participant handles, creating one if
    needed. Returns None when no usable handle is present.
    """
    key = thread_key_for(handles)
    if not key:
        return None

    existing = db.query(models.Thread).filter_by(thread_key=key).one_or_none()
    if existing is None:
        participants = sorted({h for h in (normalize_handle(x) for x in handles) if h})
        existing = models.Thread(
            thread_key=key,
            participants_json=participants,
            last_event_at=occurred_at,
        )
        db.add(existing)
        db.flush()
        return existing

    if existing.last_event_at is None or occurred_at > existing.last_event_at:
        existing.last_event_at = occurred_at

    return existing
