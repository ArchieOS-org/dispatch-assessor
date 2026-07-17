"""Supabase row → wire-shaped email dict.

Tolerant of column-name drift. We pick the first column from each
candidate list that has a non-empty value. Anything unrecognized is
dropped from the wire payload — but the full (pruned) row still ships in
`raw` so nothing is lost.

Two things actively stripped for disk efficiency:
- HTML email body — only `body_plain` is kept (stripped from body_html).
- Base64 attachment payloads — keep filename + mime + size, drop the blob.

Copied (email path only) from
noah-replanning/services/supabase-puller/app/mappers.py.
"""
from __future__ import annotations

import html
import re
from typing import Any

_TAG_RE = re.compile(r"<[^>]+>")
_WHITESPACE_RE = re.compile(r"[ \t]+")
_BLANKLINES_RE = re.compile(r"\n{3,}")


def strip_html(s: str | None) -> str | None:
    if not s:
        return s
    text = html.unescape(_TAG_RE.sub(" ", s))
    text = _WHITESPACE_RE.sub(" ", text)
    text = _BLANKLINES_RE.sub("\n\n", text)
    return text.strip()


def _pick(row: dict, *candidates: str) -> Any:
    for c in candidates:
        v = row.get(c)
        if v not in (None, "", []):
            return v
    return None


def _prune_attachments(raw: dict) -> dict:
    out = dict(raw)
    atts = out.get("attachments") or out.get("attachment_refs")
    if isinstance(atts, list):
        slim = []
        for a in atts:
            if isinstance(a, dict):
                slim.append({
                    "filename": a.get("filename") or a.get("name"),
                    "mime": a.get("mime") or a.get("content_type"),
                    "size": a.get("size") or a.get("length"),
                })
            else:
                slim.append({"ref": str(a)[:200]})
        out["attachments"] = slim
        out.pop("attachment_refs", None)
    for k in ("body_html", "html", "body_html_content", "html_body"):
        out.pop(k, None)
    return out


def _to_list(v: Any) -> list[dict]:
    if v is None or v == "":
        return []
    if isinstance(v, list):
        out = []
        for x in v:
            if isinstance(x, str):
                out.append({"name": None, "address": x})
            elif isinstance(x, dict):
                out.append({
                    "name": x.get("name") or x.get("display_name"),
                    "address": x.get("address") or x.get("email") or x.get("value"),
                })
        return [x for x in out if x.get("address")]
    if isinstance(v, str):
        return [{"name": None, "address": v}]
    return []


def email_row(row: dict) -> dict | None:
    """Map a Supabase email_cache row to the wire email shape.

    Observed `email_cache` schema (May 2026):
      id, gmail_message_id, user_id, received_at, internal_date, cached_at,
      from_address, from_name, to_addresses, subject, body_html, snippet,
      is_read, is_starred, has_attachments
    """
    msg_id = _pick(row, "gmail_message_id", "id")
    if not msg_id:
        return None
    sent = _pick(row, "received_at", "internal_date", "cached_at")
    if not sent:
        return None
    body_plain = strip_html(row.get("body_html")) or row.get("snippet")
    sender_addr = row.get("from_address")
    sender = {"name": row.get("from_name"), "address": sender_addr} if sender_addr else None
    raw = _prune_attachments(row)
    return {
        "message_id": str(msg_id),
        "from": sender,
        "to": _to_list(row.get("to_addresses")),
        "subject": row.get("subject"),
        "body_plain": body_plain,
        "date": sent if isinstance(sent, str) else str(sent),
        "source": "gmail",
        "raw": {
            "source_system": "supabase",
            "source_table": "email_cache",
            "source_user_id": row.get("user_id"),
            "source_row_id": row.get("id"),
            "source_order_col": "internal_date",
            "source_order_value": row.get("internal_date"),
            "cached_at": row.get("cached_at"),
            "row": raw,
        },
    }
