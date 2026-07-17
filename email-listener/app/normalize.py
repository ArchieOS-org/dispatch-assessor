"""Handle normalization.

The whole system assumes uniform handles — phones in **E.164**
(`+1XXXXXXXXXX`, Canada/NANP), emails lowercased and trimmed. Everything
that touches a handle (ingest, threading, sender roll-up) goes through
this module so the same address always maps to the same key and joins
don't silently miss matches.

Copied (slimmed to the handle functions) from
noah-replanning/services/timeline/app/normalize.py.
"""
from __future__ import annotations

import re

_DIGITS = re.compile(r"\D+")


def normalize_email(value: str | None) -> str | None:
    if not value:
        return None
    v = value.strip().lower()
    if "@" not in v or v.startswith("@") or v.endswith("@"):
        return None
    return v


def normalize_phone(value: str | None) -> str | None:
    """Normalize a phone to E.164 NANP form (`+1` + 10 digits).

    Returns `None` for anything that can't be coerced — short codes,
    international numbers outside NANP, junk text, etc.
    """
    if not value:
        return None
    raw = value.strip()
    if not raw:
        return None
    has_plus = raw.startswith("+")
    digits = _DIGITS.sub("", raw)
    if not digits:
        return None
    if len(digits) == 11 and digits.startswith("1"):
        digits = digits[1:]
    elif has_plus and len(digits) > 11:
        return None
    if len(digits) != 10:
        return None
    if digits[0] in "01":
        return None
    return "+1" + digits


def normalize_handle(value: str | None) -> str | None:
    """Normalize anything we treat as a handle (email or phone).

    Emails win the `@` test; everything else is attempted as a phone.
    A value that fails both falls through as `None`.
    """
    if not value:
        return None
    v = value.strip()
    if "@" in v:
        return normalize_email(v)
    return normalize_phone(v)
