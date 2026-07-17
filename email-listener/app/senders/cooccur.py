"""Co-occurrence inference.

After the deterministic rules in `rules.py` have run, we still have a
long tail of senders whose role is unknown. Co-occurrence says: if
sender X consistently appears in threads alongside an already-classified
lawyer L, X is probably part of L's office (likely `law_firm_admin`).

This is implemented as a single SQL pass over `events` joined to
`email_senders` — it does not run any LLM.
"""
from __future__ import annotations

from collections import Counter, defaultdict

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from .. import models
from . import taxonomy as t
from .rules import RuleHit


# Map from a confirmed peer's role → role we'd guess for someone who
# always co-appears with them.  Conservative — only obvious assistants.
_PEER_TO_ASSISTANT = {
    t.LAWYER: t.LAW_FIRM_ADMIN,
    t.REALTOR: t.REALTOR_ADMIN,
    t.MORTGAGE_BROKER: t.MORTGAGE_AGENT,
}


def cooccurrence_hits(
    db: Session,
    handle: str,
    min_shared_threads: int = 3,
    min_share_fraction: float = 0.5,
) -> list[RuleHit]:
    """For one unknown sender, look at the threads they appear in.

    If ≥ `min_shared_threads` of their threads also contain a sender
    classified as a known peer role (lawyer, realtor, mortgage_broker),
    and that peer's share of their threads is ≥ `min_share_fraction`,
    propose the corresponding assistant role.

    Returns at most one hit (the strongest peer role).
    """
    # Threads the unknown sender appears in.
    thread_ids = [
        r[0]
        for r in db.execute(
            select(models.Event.thread_id)
            .where(models.Event.from_handle == handle)
            .where(models.Event.thread_id.is_not(None))
            .distinct()
        ).all()
    ]
    if len(thread_ids) < min_shared_threads:
        return []

    # All other senders that appear in those threads with a confirmed role
    rows = db.execute(
        select(
            models.Event.from_handle,
            models.EmailSender.inferred_role,
            func.count(func.distinct(models.Event.thread_id)),
        )
        .join(
            models.EmailSender,
            models.EmailSender.handle == models.Event.from_handle,
        )
        .where(models.Event.thread_id.in_(thread_ids))
        .where(models.Event.from_handle != handle)
        .where(models.EmailSender.inferred_role.in_(list(_PEER_TO_ASSISTANT.keys())))
        .group_by(models.Event.from_handle, models.EmailSender.inferred_role)
    ).all()

    if not rows:
        return []

    # Aggregate by role
    role_counts: dict[str, int] = defaultdict(int)
    for _peer_handle, peer_role, n in rows:
        role_counts[peer_role] += int(n)

    top_role, top_count = max(role_counts.items(), key=lambda kv: kv[1])
    share = top_count / len(thread_ids)
    if top_count < min_shared_threads or share < min_share_fraction:
        return []

    return [
        RuleHit(
            rule_id=f"cooccur:{top_role}@{top_count}/{len(thread_ids)}",
            role=_PEER_TO_ASSISTANT[top_role],
            weight=0.5 + min(0.4, share / 2),  # 0.5..0.9 with share
        )
    ]
