"""Thin PostgREST client.

Pages through a Supabase table in batches and yields raw row dicts. No
official supabase-py SDK — one read pattern (paged select, optionally
filtered by user_id + incremental on a watermark column).

Copied from noah-replanning/services/supabase-puller/app/supabase.py.
"""
from __future__ import annotations

import os
from typing import Iterator

import httpx

SUPABASE_URL = os.environ["SUPABASE_URL"].rstrip("/")
SUPABASE_KEY = (
    os.environ.get("SUPABASE_SERVICE_KEY")
    or os.environ.get("SUPABASE_KEY")
    or os.environ.get("SUPABASE_PUBLISHABLE_KEY")
    or ""
).strip()

if not SUPABASE_KEY:
    raise SystemExit(
        "SUPABASE_SERVICE_KEY (or SUPABASE_KEY) must be set. "
        "RLS on email_cache blocks the publishable key — use the "
        "service-role key from the Supabase dashboard."
    )

HEADERS = {
    "apikey": SUPABASE_KEY,
    "Authorization": f"Bearer {SUPABASE_KEY}",
    "Accept": "application/json",
}

PAGE_SIZE = int(os.environ.get("PULLER_PAGE_SIZE", "500"))
HTTP_TIMEOUT = float(os.environ.get("PULLER_HTTP_TIMEOUT", "60"))


def fetch_page(
    client: httpx.Client,
    table: str,
    *,
    user_id: str | None,
    order_col: str,
    after: str | None,
    offset: int,
    limit: int,
) -> list[dict]:
    """Fetch one page of rows from `table`, sorted by `order_col` ascending,
    optionally filtered by user_id and by `order_col > after` (incremental).
    """
    params = {"select": "*", "order": f"{order_col}.asc.nullslast"}
    if user_id:
        params["user_id"] = f"eq.{user_id}"
    if after:
        params[order_col] = f"gt.{after}"
    params["limit"] = str(limit)
    params["offset"] = str(offset)
    r = client.get(
        f"{SUPABASE_URL}/rest/v1/{table}",
        headers=HEADERS,
        params=params,
        timeout=HTTP_TIMEOUT,
    )
    r.raise_for_status()
    return r.json()


def iter_rows(
    table: str,
    *,
    user_id: str | None,
    order_col: str,
    after: str | None,
) -> Iterator[list[dict]]:
    """Generator over pages. Each yielded value is a batch (list[dict]).
    Stops when a page returns fewer rows than PAGE_SIZE.
    """
    with httpx.Client(http2=False) as client:
        offset = 0
        while True:
            batch = fetch_page(
                client,
                table,
                user_id=user_id,
                order_col=order_col,
                after=after,
                offset=offset,
                limit=PAGE_SIZE,
            )
            if not batch:
                return
            yield batch
            if len(batch) < PAGE_SIZE:
                return
            offset += PAGE_SIZE
