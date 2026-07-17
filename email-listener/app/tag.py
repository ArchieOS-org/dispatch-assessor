"""Relationship-tagging entry point.

Two steps, both idempotent and re-runnable:

    1. build_senders.rebuild  — roll `events` up into one `email_senders`
       row per unique from_handle (volume, first/last seen, domain).
    2. cascade.run_all        — run the deterministic classifier cascade
       to assign each sender a relationship role (lawyer, realtor,
       mortgage_broker, bulk_*, ...) with a confidence.

Human-confirmed rows (`role_reviewed=True`) are never overwritten.

Usage:
    python -m app.tag                 # one pass
    docker compose exec listener python -m app.tag
"""
from __future__ import annotations

import json

from .db import SessionLocal
from .senders import build_senders, cascade


def run_tagging() -> dict:
    db = SessionLocal()
    try:
        built = build_senders.rebuild(db)
        classified = cascade.run_all(db)
    finally:
        db.close()
    return {"build_senders": built, "cascade": classified}


def main() -> None:
    print(json.dumps(run_tagging(), indent=2))


if __name__ == "__main__":
    main()
