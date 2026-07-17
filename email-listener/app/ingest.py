"""Direct-to-DB email ingest.

Replaces the HTTP hop in the original puller: instead of POSTing mapped
rows to Warp's `/data/email` endpoint, we write `Event` rows straight
into the local Postgres.

Distilled from Warp's `routes_data._ingest_email_row` +
`routes_write.ingest_event_data`. Kept: handle normalization, varchar
clamping, `(source, external_id)` dedup, find-or-create threading,
idempotent refresh of source-backed fields. Dropped: blocklist guard,
deal auto-routing, pubsub fan-out (none of which exist in this service).
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone

from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from . import models, telemetry
from .normalize import normalize_handle
from .threads import find_or_create_thread

log = logging.getLogger(__name__)

# Max lengths of the varchar-backed Event columns (see models.Event).
# Pathological senders occasionally produce 300+ char tracking tokens in
# an address or subject; we clamp to the column width on the way in. The
# untruncated original always survives in Event.raw.
_EVENT_VARCHAR_LIMITS = {
    "source": 50,
    "external_id": 300,
    "kind": 20,
    "direction": 20,
    "subject": 500,
    "from_name": 200,
    "to_name": 200,
    "from_handle": 200,
    "to_handle": 200,
}

_PROJECTION_FIELDS = (
    "kind", "direction", "occurred_at", "subject", "body",
    "duration_seconds", "from_name", "from_handle", "to_name", "to_handle", "raw",
)


def _clamp(value, limit: int):
    if isinstance(value, str) and len(value) > limit:
        return value[:limit]
    return value


def _parse_naive_utc(ts: str | datetime) -> datetime:
    dt = ts if isinstance(ts, datetime) else datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
    if dt.tzinfo is not None:
        dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt


def email_wire_to_event(row: dict) -> dict | None:
    """Map a wire-shaped email (mappers.email_row output) to an Event payload.

    Wire shape:
        {message_id, from:{name,address}, to:[{name,address}], subject,
         body_plain, date, source, raw}
    """
    msg_id = row.get("message_id")
    date = row.get("date")
    if not msg_id or not date:
        return None
    sender = row.get("from") if isinstance(row.get("from"), dict) else {}
    sender = sender or {}
    to_list = row.get("to") or []
    first_to = to_list[0] if (to_list and isinstance(to_list[0], dict)) else {}
    return {
        "source": row.get("source") or "gmail",
        "external_id": str(msg_id),
        "kind": "email",
        "direction": "inbound",
        "occurred_at": _parse_naive_utc(date),
        "from_name": sender.get("name"),
        "from_handle": sender.get("address"),
        "to_name": first_to.get("name"),
        "to_handle": first_to.get("address"),
        "subject": row.get("subject"),
        "body": row.get("body_plain") or row.get("body"),
        "raw": row.get("raw") or row,
    }


def ingest_event(db: Session, data: dict, *, update_existing: bool = True) -> str:
    """Insert (or idempotently refresh) one event. Returns one of:
    'new', 'updated', 'dup', 'error'.

    Caller owns the transaction — call db.commit() after a batch.
    """
    data["from_handle"] = _clamp(normalize_handle(data.get("from_handle")), _EVENT_VARCHAR_LIMITS["from_handle"])
    data["to_handle"] = _clamp(normalize_handle(data.get("to_handle")), _EVENT_VARCHAR_LIMITS["to_handle"])
    for field, limit in _EVENT_VARCHAR_LIMITS.items():
        if data.get(field) is not None:
            data[field] = _clamp(data[field], limit)

    if data.get("external_id"):
        existing = (
            db.query(models.Event)
            .filter_by(source=data["source"], external_id=data["external_id"])
            .one_or_none()
        )
        if existing is not None:
            if update_existing and any(
                getattr(existing, f) != data.get(f) for f in _PROJECTION_FIELDS
            ):
                for f in _PROJECTION_FIELDS:
                    setattr(existing, f, data.get(f))
                db.flush()
                return "updated"
            return "dup"

    thread = find_or_create_thread(
        db,
        handles=[data.get("from_handle"), data.get("to_handle")],
        occurred_at=data["occurred_at"],
    )
    if thread is not None:
        data["thread_id"] = thread.id

    db.add(models.Event(**data))
    db.flush()
    return "new"


def ingest_email_rows(db: Session, wire_rows: list[dict]) -> dict:
    """Ingest a batch of wire-shaped email rows into the DB.

    Each row is wrapped in a savepoint so one bad row (e.g. a duplicate
    hitting the unique constraint mid-flush) doesn't poison the batch.
    Commits once at the end. Returns aggregate stats.
    """
    stats = {"ingested": 0, "updated": 0, "duplicates": 0, "errors": 0}
    for row in wire_rows:
        payload = email_wire_to_event(row)
        if payload is None:
            stats["errors"] += 1
            continue
        try:
            sp = db.begin_nested()
            outcome = ingest_event(db, payload)
            sp.commit()
        except IntegrityError:
            db.rollback()
            outcome = "dup"
        except Exception:  # noqa: BLE001 — one row must not sink the batch
            db.rollback()
            log.exception("ingest failed for external_id=%s", payload.get("external_id"))
            outcome = "error"
        if outcome == "new":
            stats["ingested"] += 1
        elif outcome == "updated":
            stats["updated"] += 1
        elif outcome == "dup":
            stats["duplicates"] += 1
        else:
            stats["errors"] += 1

        if outcome in {"new", "updated"}:
            telemetry.emit(
                "email_ingest",
                level="success",
                source="email-listener",
                category="email",
                details={
                    "status": outcome,
                    "event_id": payload.get("external_id"),
                    "subject": payload.get("subject"),
                    "from_handle": payload.get("from_handle"),
                    "to_handle": payload.get("to_handle"),
                },
            )
            telemetry.request_classify(payload)
        else:
            telemetry.emit(
                "email_ingest",
                level="info",
                source="email-listener",
                category="email",
                details={
                    "status": outcome,
                    "event_id": payload.get("external_id"),
                },
            )
    db.commit()
    return stats
