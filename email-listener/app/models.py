"""Slim data model for the standalone email listener + relationship tagger.

This is a deliberate subset of Warp's schema
(noah-replanning/services/timeline/app/models.py). Only the four tables
the listener and the sender-tagging cascade actually touch are kept:

    Client       — contacts directory (optional; powers the contacts-overlap
                   tagging stage when populated)
    Thread       — participant-set grouping (gives co-occurrence context)
    Event        — one ingested email
    EmailSender  — per-handle roll-up + the inferred relationship role

Deals, milestones, NER, labels, classifier runs, and routing candidates
were all dropped — they belong to Warp's deal-tracking job, not to
"listen + tag". `deal_id` survives as a plain nullable column only so the
copied build/cascade code that counts distinct deals keeps working (it
will simply always be NULL here).
"""
from datetime import datetime

from sqlalchemy import (
    Boolean,
    DateTime,
    ForeignKey,
    Integer,
    JSON,
    Numeric,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.orm import Mapped, mapped_column

from .db import Base


class Client(Base):
    """Cross-deal directory entry for a non-agent person.

    Optional for the listener. When populated (e.g. from an Apple Contacts
    export), the cascade's contacts-overlap stage copies a known role onto
    matching email handles.
    """
    __tablename__ = "clients"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    name: Mapped[str] = mapped_column(String(200))
    email: Mapped[str | None] = mapped_column(String(200), index=True)
    phone: Mapped[str | None] = mapped_column(String(50), index=True)
    role: Mapped[str | None] = mapped_column(String(50))   # profession-level (e.g. "lawyer")
    apple_contact_id: Mapped[str | None] = mapped_column(String(100), unique=True, index=True)
    raw: Mapped[dict | None] = mapped_column(JSON)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow)


class Thread(Base):
    """A conversation grouping for events between the same parties.

    `thread_key` is a deterministic SHA-1 hex of the sorted, normalized
    participant handles, so re-ingest is idempotent.
    """
    __tablename__ = "threads"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    thread_key: Mapped[str] = mapped_column(String(64), unique=True, index=True)
    title: Mapped[str | None] = mapped_column(String(300))
    participants_json: Mapped[list | None] = mapped_column(JSON)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow)
    last_event_at: Mapped[datetime | None] = mapped_column(DateTime, index=True)


class Event(Base):
    """One ingested email (or other message) in the local projection."""
    __tablename__ = "events"
    __table_args__ = (UniqueConstraint("source", "external_id", name="uq_event_source_external"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    # Plain nullable column, no FK — there are no deals in this service.
    deal_id: Mapped[int | None] = mapped_column(Integer, index=True)
    thread_id: Mapped[int | None] = mapped_column(ForeignKey("threads.id"), index=True)
    source: Mapped[str] = mapped_column(String(50), default="manual", index=True)
    external_id: Mapped[str | None] = mapped_column(String(300), index=True)

    kind: Mapped[str] = mapped_column(String(20))
    direction: Mapped[str | None] = mapped_column(String(20))
    occurred_at: Mapped[datetime] = mapped_column(DateTime, index=True)
    subject: Mapped[str | None] = mapped_column(String(500))
    body: Mapped[str | None] = mapped_column(Text)
    duration_seconds: Mapped[int | None] = mapped_column(Integer)

    from_name: Mapped[str | None] = mapped_column(String(200))
    from_handle: Mapped[str | None] = mapped_column(String(200), index=True)
    to_name: Mapped[str | None] = mapped_column(String(200))
    to_handle: Mapped[str | None] = mapped_column(String(200), index=True)

    raw: Mapped[dict | None] = mapped_column(JSON)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow)


class EmailSender(Base):
    """Roll-up of one unique normalized email handle.

    Aggregates message volume from `events` and holds the classifier's
    verdict on what *role* this sender plays (lawyer, mortgage broker,
    bulk newsletter, ...). Populated by `senders.build_senders`;
    classification stages live in `app.senders`. `client_id` links to a
    matching Client row when one exists — see `app/senders/taxonomy.py`
    for the role vocabulary.
    """
    __tablename__ = "email_senders"

    handle: Mapped[str] = mapped_column(String(200), primary_key=True)
    display_name: Mapped[str | None] = mapped_column(String(200))
    domain: Mapped[str | None] = mapped_column(String(200), index=True)

    total_events: Mapped[int] = mapped_column(Integer, default=0)
    out_events: Mapped[int] = mapped_column(Integer, default=0)
    threads_seen: Mapped[int] = mapped_column(Integer, default=0)
    deals_seen: Mapped[int] = mapped_column(Integer, default=0)
    first_seen_at: Mapped[datetime | None] = mapped_column(DateTime)
    last_seen_at: Mapped[datetime | None] = mapped_column(DateTime, index=True)

    client_id: Mapped[int | None] = mapped_column(ForeignKey("clients.id"), index=True)

    inferred_role: Mapped[str | None] = mapped_column(String(50), index=True)
    role_confidence: Mapped[float | None] = mapped_column(Numeric(3, 2))
    role_signals: Mapped[dict | None] = mapped_column(JSON)
    role_reviewed: Mapped[bool] = mapped_column(Boolean, default=False, index=True)
    role_reviewed_at: Mapped[datetime | None] = mapped_column(DateTime)
    role_reviewed_by: Mapped[str | None] = mapped_column(String(200))

    updated_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow)
