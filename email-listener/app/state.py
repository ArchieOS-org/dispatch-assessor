"""Watermark persistence.

State file shape:

    {"email_cache:6d7a...:internal_date": "2026-06-20T17:01:23+00:00"}

Keys are scoped by table, user_id, and order column so changing accounts
cannot clobber or reuse another account's cursor.

Copied from noah-replanning/services/supabase-puller/app/state.py.
Default path moved to ./state/state.json (no fixed /state mount).
"""
from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path

STATE_PATH = Path(os.environ.get("PULLER_STATE_PATH", "./state/state.json"))


def load() -> dict[str, str]:
    if not STATE_PATH.exists():
        return {}
    try:
        return json.loads(STATE_PATH.read_text())
    except (json.JSONDecodeError, OSError):
        return {}


def save(state: dict[str, str]) -> None:
    STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=STATE_PATH.parent, prefix=".state-", suffix=".json")
    try:
        with os.fdopen(fd, "w") as f:
            json.dump(state, f, indent=2, sort_keys=True)
        os.replace(tmp, STATE_PATH)
    except Exception:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def key_for(table: str, *, user_id: str, order_col: str) -> str:
    return f"{table}:{user_id}:{order_col}"


def get(table: str, *, user_id: str, order_col: str) -> str | None:
    s = load()
    return s.get(key_for(table, user_id=user_id, order_col=order_col)) or s.get(table)


def set_(table: str, watermark: str, *, user_id: str, order_col: str) -> None:
    s = load()
    s[key_for(table, user_id=user_id, order_col=order_col)] = watermark
    save(s)
