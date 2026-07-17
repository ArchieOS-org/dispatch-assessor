"""Top-level orchestrator for the deterministic classifier cascade.

Pipeline (each stage idempotent, re-runnable):

    1. Self aliases        → set role=noah on outbound-mostly handles
    2. Address rules       → fast handle/domain pattern matching
    3. Header sampling     → pull a few sample events per handle and run
                             header rules
    4. Subject sampling    → run subject patterns on the same sample
    5. Contacts overlap    → copy role from clients table where the
                             handle matches an existing Client
    6. Co-occurrence       → assistant inference for unknowns

After all stages run, each sender's accumulated `RuleHit` list is
collapsed into a single `(role, confidence)` decision and written to
`email_senders.inferred_role`, `role_confidence`, `role_signals`.

Rows where the human has already confirmed (`role_reviewed=True`) are
never overwritten.
"""
from __future__ import annotations

import os
from collections import Counter, defaultdict
from datetime import datetime
from typing import Iterable

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from .. import models
from . import taxonomy as t
from .cooccur import cooccurrence_hits
from .rules import RuleHit, address_rules, header_rules, subject_rules


# The account(s) that represent "us" — outbound mail comes from here, and
# these handles are tagged role=noah (SELF). Set CT_SELF_ALIASES to a
# comma-separated list of lowercase email addresses for this deployment.
SELF_ALIASES: set[str] = {
    a.strip().lower()
    for a in os.environ.get("CT_SELF_ALIASES", "").split(",")
    if a.strip()
}

SAMPLE_EVENTS_PER_SENDER = 5


# ---------------------------------------------------------------------
# Per-sender hit aggregation
# ---------------------------------------------------------------------

def _collapse_hits(hits: list[RuleHit]) -> tuple[str | None, float, list[str]]:
    """Pick the dominant role and a confidence value.

    Confidence is determined by *how many independent rules voted for
    the winning role*, weighted by their declared weights — capped at
    the taxonomy's MULTI_RULE threshold (0.80) to leave headroom for
    human confirmation (1.00).
    """
    if not hits:
        return None, 0.0, []

    by_role: dict[str, list[RuleHit]] = defaultdict(list)
    for h in hits:
        by_role[h.role].append(h)

    # Pick the role with the largest summed weight
    role, group = max(by_role.items(), key=lambda kv: sum(h.weight for h in kv[1]))

    n = len(group)
    if n >= 2:
        # Two independent rules agreeing — capped at MULTI_RULE so
        # humans can still upgrade to CONFIRMED (1.00).
        confidence = t.CONFIDENCE_MULTI_RULE
    else:
        # Trust the rule's declared weight directly. Rules below
        # AUTO_APPLY_THRESHOLD get filtered out downstream.
        confidence = group[0].weight

    return role, confidence, [h.rule_id for h in hits]


# ---------------------------------------------------------------------
# Sample fetching (one query per stage, not per sender)
# ---------------------------------------------------------------------

def _sample_headers_and_subjects(
    db: Session, handles: list[str]
) -> dict[str, tuple[list[dict], list[str]]]:
    """Return {handle: (headers_samples, subjects)} for the given handles.

    For each handle, picks the `SAMPLE_EVENTS_PER_SENDER` most recent
    events and pulls headers + subject. We only need a few samples per
    sender — pattern rules don't get better with more.
    """
    out: dict[str, tuple[list[dict], list[str]]] = {h: ([], []) for h in handles}
    if not handles:
        return out

    # Use a window function to grab top N per from_handle
    sub = (
        select(
            models.Event.from_handle,
            models.Event.raw,
            models.Event.subject,
            func.row_number()
            .over(
                partition_by=models.Event.from_handle,
                order_by=models.Event.occurred_at.desc(),
            )
            .label("rn"),
        )
        # Emails ingested from Supabase carry source="gmail"; key the
        # sample on kind so all email events are considered.
        .where(models.Event.kind == "email")
        .where(models.Event.from_handle.in_(handles))
        .subquery()
    )

    rows = db.execute(
        select(sub.c.from_handle, sub.c.raw, sub.c.subject).where(
            sub.c.rn <= SAMPLE_EVENTS_PER_SENDER
        )
    ).all()

    for handle, raw, subject in rows:
        headers = (raw or {}).get("headers") or {}
        out.setdefault(handle, ([], []))
        out[handle][0].append(headers)
        if subject:
            out[handle][1].append(subject)
    return out


# ---------------------------------------------------------------------
# Stages
# ---------------------------------------------------------------------

def stage_self(db: Session) -> int:
    """Tag known self aliases as `noah`. Idempotent."""
    n = 0
    for alias in SELF_ALIASES:
        sender = db.get(models.EmailSender, alias)
        if sender is None:
            continue
        if sender.role_reviewed:
            continue
        sender.inferred_role = t.SELF
        sender.role_confidence = t.CONFIDENCE_MULTI_RULE
        sender.role_signals = {"rule_hits": ["self_alias"]}
        sender.updated_at = datetime.utcnow()
        n += 1
    db.commit()
    return n


def stage_contacts_overlap(db: Session) -> int:
    """Copy roles from existing Client rows where handle matches."""
    n = 0
    rows = db.execute(
        select(models.EmailSender.handle, models.Client.id, models.Client.role)
        .join(models.Client, func.lower(models.Client.email) == models.EmailSender.handle)
        .where(models.Client.role.is_not(None))
    ).all()
    for handle, client_id, role in rows:
        normalized_role = t.normalize_role(role)
        if normalized_role is None or normalized_role == t.UNKNOWN:
            continue
        sender = db.get(models.EmailSender, handle)
        if sender is None or sender.role_reviewed:
            continue
        sender.client_id = client_id
        sender.inferred_role = normalized_role
        sender.role_confidence = t.CONFIDENCE_MULTI_RULE
        signals = sender.role_signals or {}
        signals.setdefault("rule_hits", []).append(f"contact:client={client_id}")
        sender.role_signals = signals
        sender.updated_at = datetime.utcnow()
        n += 1
    db.commit()
    return n


def stage_pattern_rules(db: Session, batch_size: int = 500) -> dict:
    """Run address/header/subject rules across all unreviewed senders."""
    stats = {"considered": 0, "classified": 0}
    handles = [
        r[0]
        for r in db.execute(
            select(models.EmailSender.handle)
            .where(models.EmailSender.role_reviewed.is_(False))
            .where(
                (models.EmailSender.inferred_role.is_(None))
                | (models.EmailSender.role_confidence < t.CONFIDENCE_MULTI_RULE)
            )
        ).all()
    ]
    for i in range(0, len(handles), batch_size):
        chunk = handles[i : i + batch_size]
        samples = _sample_headers_and_subjects(db, chunk)
        for handle in chunk:
            stats["considered"] += 1
            sender = db.get(models.EmailSender, handle)
            if sender is None:
                continue
            hits: list[RuleHit] = []
            hits.extend(address_rules(handle, sender.domain))
            sample_headers, sample_subjects = samples.get(handle, ([], []))
            for headers in sample_headers:
                hits.extend(header_rules(headers))
            hits.extend(subject_rules(sample_subjects))
            if not hits:
                continue
            role, confidence, rule_ids = _collapse_hits(hits)
            if role is None or confidence < t.AUTO_APPLY_THRESHOLD:
                continue
            # Don't downgrade something already labeled with confidence
            existing = float(sender.role_confidence or 0)
            if existing > confidence:
                continue
            sender.inferred_role = role
            sender.role_confidence = confidence
            sender.role_signals = {"rule_hits": rule_ids}
            sender.updated_at = datetime.utcnow()
            stats["classified"] += 1
        db.commit()
    return stats


def stage_cooccurrence(db: Session, batch_size: int = 200) -> dict:
    """Assistant inference for senders still unclassified after the
    pattern stage."""
    stats = {"considered": 0, "classified": 0}
    handles = [
        r[0]
        for r in db.execute(
            select(models.EmailSender.handle)
            .where(models.EmailSender.role_reviewed.is_(False))
            .where(models.EmailSender.inferred_role.is_(None))
            .order_by(models.EmailSender.total_events.desc())
        ).all()
    ]
    for handle in handles[:batch_size]:
        stats["considered"] += 1
        hits = cooccurrence_hits(db, handle)
        if not hits:
            continue
        role, confidence, rule_ids = _collapse_hits(hits)
        if role is None:
            continue
        sender = db.get(models.EmailSender, handle)
        if sender is None or sender.role_reviewed:
            continue
        sender.inferred_role = role
        sender.role_confidence = confidence
        sender.role_signals = {"rule_hits": rule_ids}
        sender.updated_at = datetime.utcnow()
        stats["classified"] += 1
    db.commit()
    return stats


# ---------------------------------------------------------------------
# Public entry
# ---------------------------------------------------------------------

def run_all(db: Session) -> dict:
    """Run every deterministic stage in order. Returns aggregate stats."""
    return {
        "self": stage_self(db),
        "contacts_overlap": stage_contacts_overlap(db),
        "pattern_rules": stage_pattern_rules(db),
        "cooccurrence": stage_cooccurrence(db),
    }
