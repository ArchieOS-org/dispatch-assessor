"""Supabase Realtime subscriber for live email ingest.

This is the push path. The watermark puller remains the recovery path for
startup catch-up, reconnect gaps, and any period where Realtime is not
enabled for a table.

Adapted from noah-replanning/services/supabase-puller/app/realtime.py —
the Phoenix/WebSocket protocol is unchanged; changed rows are written
straight into the local DB via `ingest` instead of POSTed to Warp.
"""
from __future__ import annotations

import asyncio
import contextlib
from dataclasses import dataclass
import json
import logging
import os
from typing import Callable
from urllib.parse import urlencode

import websockets

from . import ingest, state, supabase
from .db import SessionLocal

log = logging.getLogger(__name__)

REALTIME_URL = os.environ.get("SUPABASE_REALTIME_URL", "").strip()
REALTIME_SCHEMA = os.environ.get("SUPABASE_REALTIME_SCHEMA", "public").strip() or "public"
RECONNECT_SECONDS = float(os.environ.get("PULLER_REALTIME_RECONNECT_SECONDS", "5"))
HEARTBEAT_SECONDS = float(os.environ.get("PULLER_REALTIME_HEARTBEAT_SECONDS", "20"))


@dataclass(frozen=True)
class RealtimeTable:
    table: str
    mapper: Callable[[dict], dict | None]
    order_col: str
    user_id: str


def _websocket_url() -> str:
    if REALTIME_URL:
        return REALTIME_URL
    base = supabase.SUPABASE_URL
    if base.startswith("https://"):
        host = base.removeprefix("https://")
        scheme = "wss"
    elif base.startswith("http://"):
        host = base.removeprefix("http://")
        scheme = "ws"
    else:
        host = base
        scheme = "wss"
    query = urlencode({"apikey": supabase.SUPABASE_KEY, "vsn": "1.0.0"})
    return f"{scheme}://{host}/realtime/v1/websocket?{query}"


def _next_ref(counter: list[int]) -> str:
    counter[0] += 1
    return str(counter[0])


async def _send(ws, *, topic, event, payload, ref, join_ref=None) -> None:
    await ws.send(json.dumps({
        "topic": topic, "event": event, "payload": payload,
        "ref": ref, "join_ref": join_ref,
    }))


async def _heartbeat(ws, counter: list[int]) -> None:
    while True:
        await asyncio.sleep(HEARTBEAT_SECONDS)
        await _send(ws, topic="phoenix", event="heartbeat", payload={}, ref=_next_ref(counter))


def _postgres_change_specs(tables: list[RealtimeTable]) -> list[dict]:
    specs: list[dict] = []
    for table in tables:
        for event in ("INSERT", "UPDATE"):
            specs.append({
                "event": event,
                "schema": REALTIME_SCHEMA,
                "table": table.table,
                "filter": f"user_id=eq.{table.user_id}",
            })
    return specs


async def _join(ws, *, topic, tables: list[RealtimeTable], counter: list[int]) -> str:
    join_ref = _next_ref(counter)
    await _send(
        ws, topic=topic, event="phx_join", ref=join_ref, join_ref=join_ref,
        payload={
            "config": {
                "broadcast": {"ack": False, "self": False},
                "presence": {"enabled": False},
                "postgres_changes": _postgres_change_specs(tables),
                "private": False,
            },
            "access_token": supabase.SUPABASE_KEY,
        },
    )
    return join_ref


def _change_data(message: dict) -> dict | None:
    if message.get("event") != "postgres_changes":
        return None
    payload = message.get("payload") or {}
    data = payload.get("data") or payload
    return data if isinstance(data, dict) else None


def _update_watermark(table: RealtimeTable, row: dict) -> None:
    value = row.get(table.order_col)
    if not value:
        return
    value = value if isinstance(value, str) else str(value)
    current = state.get(table.table, user_id=table.user_id, order_col=table.order_col)
    if current is None or value > current:
        state.set_(table.table, value, user_id=table.user_id, order_col=table.order_col)


def _ingest_change(tables: dict[str, RealtimeTable], data: dict) -> None:
    table = tables.get(str(data.get("table")))
    if table is None:
        return
    if str(data.get("type") or "").upper() not in {"INSERT", "UPDATE"}:
        return
    row = data.get("record") or data.get("new") or {}
    if not isinstance(row, dict) or str(row.get("user_id") or "") != table.user_id:
        return
    wire = table.mapper(row)
    if not wire:
        log.warning("realtime %s skipped: mapper returned no payload", table.table)
        return
    db = SessionLocal()
    try:
        stats = ingest.ingest_email_rows(db, [wire])
    finally:
        db.close()
    _update_watermark(table, row)
    log.info("realtime %s ingested=%s updated=%s duplicates=%s",
             table.table, stats["ingested"], stats["updated"], stats["duplicates"])


def _log_system(message: dict) -> None:
    payload = message.get("payload") or {}
    if not isinstance(payload, dict):
        return
    if message.get("event") == "system":
        log.info("realtime system: %s", payload)
    elif message.get("event") == "phx_reply":
        log.info("realtime join reply status=%s response=%s",
                 payload.get("status"), payload.get("response"))


async def subscribe_forever(tables: list[RealtimeTable]) -> None:
    if not tables:
        log.info("realtime disabled: no tables configured")
        return

    table_by_name = {table.table: table for table in tables}
    topic = os.environ.get("PULLER_REALTIME_TOPIC", "realtime:ct-email")
    url = _websocket_url()
    counter = [0]

    while True:
        try:
            log.info("realtime connecting topic=%s tables=%s", topic, list(table_by_name))
            async with websockets.connect(url, ping_interval=None, close_timeout=5) as ws:
                await _join(ws, topic=topic, tables=tables, counter=counter)
                heartbeat = asyncio.create_task(_heartbeat(ws, counter))
                try:
                    async for raw in ws:
                        try:
                            message = json.loads(raw)
                        except json.JSONDecodeError:
                            log.warning("realtime non-json frame ignored: %r", raw[:200])
                            continue
                        _log_system(message)
                        data = _change_data(message)
                        if data is None:
                            continue
                        try:
                            _ingest_change(table_by_name, data)
                        except Exception:
                            log.exception("realtime ingest failed")
                finally:
                    heartbeat.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await heartbeat
        except Exception:
            log.exception("realtime connection failed; reconnecting in %ss", RECONNECT_SECONDS)
            await asyncio.sleep(RECONNECT_SECONDS)
