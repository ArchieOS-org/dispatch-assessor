#!/usr/bin/env python3
"""Run reusable multi-channel communication extraction jobs.

This runner is intentionally artifact-first. It reads email, SMS, and placeholder events from the
same sources as the intent-window experiment, calls the OpenAI matrix labeller
through the orchestrator, adds lightweight regex details and calculated signals,
and writes one JSON artifact per run under experiments/extractions/.
"""

from __future__ import annotations

import argparse
import html
import importlib.util
import json
import os
import re
import sys
import time
import uuid
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlencode
from typing import Any


ROOT = Path(__file__).resolve().parents[2]
ARTIFACT_DIR = ROOT / "experiments" / "extractions"
INTENT_RUNNER = ROOT / "experiments" / "intent-windows" / "run.py"
DEFAULT_ORCHESTRATOR_URL = "http://127.0.0.1:23030"
MEMORY_STORE_PATH = ROOT / "experiments" / "memory" / "memory-candidates.jsonl"
MEMORY_GATE_CATEGORIES = {
    "memory_hobbies_interests": {
        "category": "hobbies_interests",
        "title": "Hobbies and interests",
        "sensitivity": "normal",
    },
    "memory_family_kids": {
        "category": "family_kids",
        "title": "Family and kids",
        "sensitivity": "normal",
    },
    "memory_pets": {
        "category": "pets",
        "title": "Pets",
        "sensitivity": "normal",
    },
    "memory_career_goals": {
        "category": "career_goals",
        "title": "Career goals",
        "sensitivity": "normal",
    },
    "memory_health_fitness_disabilities": {
        "category": "health_fitness_disabilities",
        "title": "Health, fitness, and disabilities",
        "sensitivity": "sensitive",
    },
    "memory_core_values": {
        "category": "core_values",
        "title": "Core values",
        "sensitivity": "normal",
    },
    "memory_big_dreams": {
        "category": "big_dreams",
        "title": "Big dreams",
        "sensitivity": "normal",
    },
    "memory_stress_triggers": {
        "category": "stress_triggers",
        "title": "Stress triggers",
        "sensitivity": "normal",
    },
}


class ExtractionError(RuntimeError):
    pass


def _load_intent_module() -> Any:
    spec = importlib.util.spec_from_file_location("intent_window_runner", INTENT_RUNNER)
    if spec is None or spec.loader is None:
        raise ExtractionError(f"could not load intent-window runner at {INTENT_RUNNER}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


intent = _load_intent_module()


def getenv(name: str, default: str = "") -> str:
    return os.environ.get(name, default).strip()


def first_env(*names: str) -> str:
    for name in names:
        value = getenv(name)
        if value:
            return value
    return ""


def positive_int(name: str, default: int) -> int:
    raw = getenv(name)
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise ExtractionError(f"{name} must be an integer") from exc
    if value < 0:
        raise ExtractionError(f"{name} must be non-negative")
    return value


def fetch_questions(orchestrator_url: str) -> list[dict[str, str]]:
    req = urllib.request.Request(
        f"{orchestrator_url.rstrip('/')}/api/questions",
        method="GET",
        headers={"Accept": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    except Exception as exc:  # noqa: BLE001
        raise ExtractionError(f"question load failed: {exc}") from exc
    raw = data.get("questions") if isinstance(data, dict) else None
    if not isinstance(raw, list):
        raise ExtractionError("question load returned no questions")
    questions: list[dict[str, str]] = []
    for index, item in enumerate(raw, start=1):
        if not isinstance(item, dict):
            continue
        text = str(item.get("question") or "").strip()
        if not text:
            continue
        questions.append({
            "id": str(item.get("id") or f"question_{index:02d}"),
            "feature": str(item.get("feature") or ""),
            "question": text,
            "negative": str(item.get("negative") or ""),
            "positive": str(item.get("positive") or ""),
        })
    return questions


_TAG_RE = re.compile(r"<[^>]+>")
_SPACE_RE = re.compile(r"[ \t]+")
_BLANK_RE = re.compile(r"\n{3,}")
_UUID_RE = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")


def strip_html(value: Any) -> str:
    text = str(value or "")
    if not text:
        return ""
    text = html.unescape(_TAG_RE.sub(" ", text))
    text = _SPACE_RE.sub(" ", text)
    text = _BLANK_RE.sub("\n\n", text)
    return text.strip()


def supabase_headers() -> dict[str, str]:
    key = first_env("SUPABASE_SERVICE_KEY", "SUPABASE_KEY", "SUPABASE_PUBLISHABLE_KEY")
    if not key:
        raise ExtractionError("SUPABASE_SERVICE_KEY or SUPABASE_KEY is required for SOURCE=supabase")
    return {
        "apikey": key,
        "Authorization": f"Bearer {key}",
        "Accept": "application/json",
    }


def supabase_url() -> str:
    url = getenv("SUPABASE_URL").rstrip("/")
    if not url:
        raise ExtractionError("SUPABASE_URL is required for SOURCE=supabase")
    return url


def supabase_user_id() -> str:
    user_id = first_env("REALTOR_USER_ID", "SUPABASE_EMAIL_USER_ID", "EMAIL_USER_ID")
    if not user_id:
        raise ExtractionError(
            "REALTOR_USER_ID or SUPABASE_EMAIL_USER_ID is required for SOURCE=supabase; "
            "no Duncan default is used for direct live Supabase extraction"
        )
    return user_id


def supabase_fetch(table: str, params: dict[str, str]) -> list[dict[str, Any]]:
    url = f"{supabase_url()}/rest/v1/{table}?{urlencode(params)}"
    req = urllib.request.Request(url, method="GET", headers=supabase_headers())
    try:
        with urllib.request.urlopen(req, timeout=float(getenv("SUPABASE_HTTP_TIMEOUT", "60"))) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        raise ExtractionError(f"Supabase fetch failed: {exc.code} {detail}") from exc
    except Exception as exc:  # noqa: BLE001
        raise ExtractionError(f"Supabase fetch failed: {exc}") from exc
    if not isinstance(data, list):
        raise ExtractionError("Supabase fetch returned a non-list payload")
    return [row for row in data if isinstance(row, dict)]


def to_addresses(value: Any) -> list[str]:
    if isinstance(value, list):
        out: list[str] = []
        for item in value:
            if isinstance(item, str):
                out.append(item)
            elif isinstance(item, dict):
                out.append(str(item.get("address") or item.get("email") or item.get("value") or ""))
        return [item for item in out if item]
    if isinstance(value, str) and value.strip():
        return [value.strip()]
    return []


def supabase_email_event(row: dict[str, Any]) -> dict[str, Any] | None:
    event_id = row.get("gmail_message_id") or row.get("id")
    occurred_at = row.get("received_at") or row.get("internal_date") or row.get("cached_at")
    if not event_id or not occurred_at:
        return None
    recipients = to_addresses(row.get("to_addresses"))
    body = strip_html(row.get("body_html") or row.get("html") or "") or str(row.get("snippet") or "")
    return {
        "event_id": str(event_id),
        "kind": "email",
        "occurred_at": str(occurred_at),
        "from_handle": str(row.get("from_address") or ""),
        "to_handle": recipients[0] if recipients else "",
        "subject": str(row.get("subject") or ""),
        "body": body,
        "raw": {
            "source_system": "supabase",
            "source_table": getenv("SUPABASE_EMAIL_TABLE", "email_cache"),
            "source_user_id": row.get("user_id"),
            "source_row_id": row.get("id"),
        },
    }


def fetch_supabase_email_events(limit: int) -> list[dict[str, Any]]:
    table = getenv("SUPABASE_EMAIL_TABLE", "email_cache")
    order_col = getenv("SUPABASE_EMAIL_ORDER_COL", "internal_date")
    user_id = supabase_user_id()
    event_ids = [item.strip() for item in getenv("SUPABASE_EVENT_IDS").split(",") if item.strip()]
    fetch_limit = positive_int("SUPABASE_FETCH_LIMIT", max(limit, 1000))
    params = {
        "select": "*",
        "user_id": f"eq.{user_id}",
        "order": f"{order_col}.desc.nullslast",
        "limit": str(max(fetch_limit, len(event_ids) or 0)),
    }
    if event_ids:
        row_ids = [item for item in event_ids if _UUID_RE.match(item)]
        gmail_ids = [item for item in event_ids if not _UUID_RE.match(item)]
        filters = []
        if row_ids:
            filters.append(f"id.in.({','.join(row_ids)})")
        if gmail_ids:
            filters.append(f"gmail_message_id.in.({','.join(gmail_ids)})")
        params["or"] = f"({','.join(filters)})"
    rows = supabase_fetch(table, params)
    events = [event for event in (supabase_email_event(row) for row in rows) if event is not None]
    return sorted(events, key=lambda row: (intent.parse_time(row.get("occurred_at")), str(row.get("event_id"))))


def supabase_freshness(events: list[dict[str, Any]], origin: dict[str, Any] | None = None) -> dict[str, Any]:
    latest = events[-1] if events else {}
    return {
        "live_source": True,
        "source_table": getenv("SUPABASE_EMAIL_TABLE", "email_cache"),
        "order_column": getenv("SUPABASE_EMAIL_ORDER_COL", "internal_date"),
        "fetched_event_count": len(events),
        "latest_event_id": str(latest.get("event_id") or ""),
        "latest_event_at": str(latest.get("occurred_at") or ""),
        "origin_event_id": str(origin.get("event_id") or "") if origin else "",
        "origin_event_at": str(origin.get("occurred_at") or "") if origin else "",
        "checked_at": datetime.now(timezone.utc).isoformat(),
    }


def handle_matches_event(event: dict[str, Any], cohort_handle: str) -> bool:
    handles = [str(event.get("from_handle") or "").lower(), str(event.get("to_handle") or "").lower()]
    for item in intent.cohort_handles(cohort_handle):
        lowered = item.lower()
        digits = re.sub(r"\D+", "", lowered)
        for handle in handles:
            if handle == lowered or lowered in handle:
                return True
            if len(digits) >= 7 and re.sub(r"\D+", "", handle) == digits:
                return True
    return False


def infer_supabase_cohort(origin: dict[str, Any]) -> str:
    return intent.infer_cohort_handle(origin)


def select_supabase_origin(events: list[dict[str, Any]], origin_event_id: str, cohort_handle: str) -> tuple[dict[str, Any], str]:
    if origin_event_id:
        for event in events:
            if str(event.get("event_id")) == str(origin_event_id):
                return event, cohort_handle or infer_supabase_cohort(event)
        raise ExtractionError(f"origin event not found in live Supabase fetch: {origin_event_id}")
    candidates = events
    if cohort_handle:
        candidates = [event for event in events if handle_matches_event(event, cohort_handle)]
    if not candidates:
        raise ExtractionError("no live Supabase email events found for the selected realtor/cohort")
    origin = sorted(candidates, key=lambda row: (intent.parse_time(row.get("occurred_at")), str(row.get("event_id"))))[-1]
    return origin, cohort_handle or infer_supabase_cohort(origin)


def supabase_timeline(
    events: list[dict[str, Any]],
    origin: dict[str, Any],
    cohort_handle: str,
    lookback_hours: int,
    lookahead_hours: int,
) -> list[dict[str, Any]]:
    origin_at = intent.parse_time(origin.get("occurred_at"))
    start = origin_at.timestamp() - lookback_hours * 3600
    end = origin_at.timestamp() + lookahead_hours * 3600
    selected = []
    for event in events:
        at = intent.parse_time(event.get("occurred_at")).timestamp()
        if start <= at <= end and handle_matches_event(event, cohort_handle):
            selected.append(event)
    if not any(str(row.get("event_id")) == str(origin.get("event_id")) for row in selected):
        selected.append(origin)
    return sorted(selected, key=lambda row: (intent.parse_time(row.get("occurred_at")), str(row.get("event_id"))))


def text_for_event(event: dict[str, Any]) -> str:
    subject = str(event.get("subject") or "").strip()
    body = str(event.get("body") or "").strip()
    if subject and body:
        return f"Subject: {subject}\n\n{body}"
    return subject or body


DETAIL_PATTERNS: list[tuple[str, re.Pattern[str]]] = [
    ("EMAIL", re.compile(r"\b[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}\b", re.I)),
    ("PHONE", re.compile(r"(?<!\d)(?:\+?1[\s.-]?)?(?:\(?\d{3}\)?[\s.-]?)\d{3}[\s.-]?\d{4}(?:\s*(?:x|ext\.?)\s*\d{1,6})?(?!\d)", re.I)),
    ("URL", re.compile(r"\bhttps?://[^\s<>()]+|\bwww\.[^\s<>()]+", re.I)),
    ("PROPERTY_ADDRESS", re.compile(
        r"(?<!\w)\d{1,6}(?:-\d{1,6})?[ \t]+[A-Z0-9][A-Z0-9.'-]*"
        r"(?:[ \t]+[A-Z0-9][A-Z0-9.'-]*){0,5}?[ \t]+"
        r"(?:Street|St\.?|Road|Rd\.?|Avenue|Ave\.?|Drive|Dr\.?|Boulevard|Blvd\.?|"
        r"Lane|Ln\.?|Court|Ct\.?|Crescent|Cres\.?|Way|Trail|Terrace|Place|Plaza|Highway|Hwy\.?)"
        r"(?:[ \t]*(?:,|#|Unit|Suite)[ \t]*[A-Z0-9-]+)?\b",
        re.I,
    )),
    ("POSTAL_CODE", re.compile(r"\b[A-Z]\d[A-Z][ -]?\d[A-Z]\d\b", re.I)),
    ("MONEY_AMOUNT", re.compile(r"(?<!\w)(?:CAD\s*)?\$\s?\d[\d,]*(?:\.\d{2})?|\b\d[\d,]*\s?(?:k|K)\b")),
    ("PERCENT", re.compile(r"\b\d+(?:\.\d+)?\s?%")),
    ("MLS_NUMBER", re.compile(r"\b(?:MLS|Listing)\s*#?\s*[:\-]?\s*[A-Z0-9-]{5,}\b", re.I)),
    ("LOCKBOX_CODE", re.compile(r"\b(?:lockbox|lock box|keybox|key box)\s*(?:code|combo|pin)?\s*[:#-]?\s*[A-Z0-9]{3,10}\b", re.I)),
    ("DATE", re.compile(r"\b(?:today|tomorrow|tonight|next\s+\w+|by\s+EOD|end of day|(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Sept|Oct|Nov|Dec)[a-z]*\.?\s+\d{1,2}(?:,\s*\d{4})?|\d{1,2}/\d{1,2}(?:/\d{2,4})?)\b", re.I)),
    ("TIME", re.compile(r"\b\d{1,2}(?::\d{2})?\s?(?:am|pm|a\.m\.|p\.m\.)\b", re.I)),
]


def normalize_detail(kind: str, text: str) -> str:
    value = " ".join(text.strip().split())
    if kind == "EMAIL":
        return value.lower()
    if kind == "PHONE":
        digits = re.sub(r"\D+", "", value)
        if len(digits) == 10:
            return "+1" + digits
        if len(digits) == 11 and digits.startswith("1"):
            return "+" + digits
        return digits or value
    if kind in {"URL", "PROPERTY_ADDRESS", "MLS_NUMBER", "POSTAL_CODE", "LOCKBOX_CODE"}:
        return value.strip(".,;").upper() if kind != "URL" else value.strip(".,;")
    if kind == "MONEY_AMOUNT":
        return value.replace(" ", "")
    return value


def regex_details(event: dict[str, Any]) -> list[dict[str, Any]]:
    text = text_for_event(event)
    details: list[dict[str, Any]] = []
    seen: set[tuple[str, int, int, str]] = set()
    for kind, pattern in DETAIL_PATTERNS:
        for match in pattern.finditer(text):
            raw = match.group(0).strip()
            key = (kind, match.start(), match.end(), raw)
            if not raw or key in seen:
                continue
            seen.add(key)
            details.append({
                "type": kind,
                "text": raw,
                "normalized": normalize_detail(kind, raw),
                "start": match.start(),
                "end": match.end(),
                "source": "regex",
                "explanation": detail_explanation(kind),
            })
    return details


def detail_explanation(kind: str) -> str:
    return {
        "EMAIL": "Email address found directly in the message text.",
        "PHONE": "Phone number found directly in the message text.",
        "URL": "Link found directly in the message text.",
        "PROPERTY_ADDRESS": "Street address found directly in the message text.",
        "POSTAL_CODE": "Canadian postal code found directly in the message text.",
        "MONEY_AMOUNT": "Money amount found directly in the message text.",
        "PERCENT": "Percentage found directly in the message text.",
        "MLS_NUMBER": "MLS or listing number found directly in the message text.",
        "LOCKBOX_CODE": "Lockbox or keybox code-like text found near access wording.",
        "DATE": "Date or relative date phrase found directly in the message text.",
        "TIME": "Time phrase found directly in the message text.",
    }.get(kind, "Detail found directly in the message text.")


def calculated_signals(messages: list[dict[str, Any]], details: list[dict[str, Any]]) -> list[dict[str, Any]]:
    kinds = {str(message.get("kind") or "").lower() for message in messages}
    message_text = "\n".join(text_for_event(message) for message in messages)
    signals: list[dict[str, Any]] = []

    def add(name: str, value: Any, explanation: str, evidence: str = "") -> None:
        signals.append({
            "name": name,
            "value": value,
            "explanation": explanation,
            "evidence": evidence,
            "source": "calculated",
        })

    add(
        "mixed_channel_contact",
        "email" in kinds and "sms" in kinds,
        "True when the selected messages include both email and SMS activity.",
        ", ".join(sorted(k for k in kinds if k)),
    )
    add(
        "has_media_or_link",
        any(item.get("type") == "URL" for item in details),
        "True when a link is found in the selected message text.",
    )
    address_like = [item for item in details if item.get("type") in {"POSTAL_CODE", "MLS_NUMBER"}]
    add(
        "property_reference_found",
        bool(address_like),
        "True when a property-adjacent identifier such as postal code or MLS/listing number is found.",
    )
    money_count = sum(1 for item in details if item.get("type") == "MONEY_AMOUNT")
    add("money_detail_count", money_count, "Count of money amounts found in the selected message text.")
    date_count = sum(1 for item in details if item.get("type") in {"DATE", "TIME"})
    add("date_or_time_detail_count", date_count, "Count of date or time phrases found in the selected message text.")
    add(
        "message_count",
        len(messages),
        "Number of messages included in this extraction context.",
    )
    add(
        "likely_automated_or_marketing",
        bool(re.search(r"\b(unsubscribe|view in browser|do not reply|no[- ]reply|newsletter)\b", message_text, re.I)),
        "True when common automated or marketing wording appears in the message text.",
    )
    return signals


def call_agent(
    orchestrator_url: str,
    payload: dict[str, Any],
    timeout_ms: int,
    questions: list[dict[str, str]] | None = None,
) -> dict[str, Any]:
    metadata = payload.setdefault("metadata", {})
    if questions is not None:
        metadata["questions"] = questions
    request_body = {
        "category": "labeller",
        "agent": "openai_matrix",
        "input": payload,
        "timeout_ms": timeout_ms,
        "env": {
            "OPENAI_TIMEOUT_SECONDS": str(max(30, int(timeout_ms / 1000) - 10)),
            "OPENAI_MAX_TOKENS": "512" if payload.get("kind") in {"communication_window", "memory_extraction"} else "1",
            "OPENAI_MEMORY_MAX_TOKENS": getenv("OPENAI_MEMORY_MAX_TOKENS", "512"),
            "OPENAI_ENUM_RETRIES": "2",
            "OPENAI_CONCURRENCY": getenv("OPENAI_CONCURRENCY", "8"),
        },
    }
    req = urllib.request.Request(
        f"{orchestrator_url.rstrip('/')}/agents/run",
        data=json.dumps(request_body).encode("utf-8"),
        method="POST",
        headers={"Content-Type": "application/json"},
    )
    started = time.monotonic()
    try:
        with urllib.request.urlopen(req, timeout=max(5, timeout_ms / 1000 + 10)) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        raise ExtractionError(f"OpenAI labeller orchestrator call failed: {exc.code} {detail}") from exc
    except Exception as exc:  # noqa: BLE001
        raise ExtractionError(f"OpenAI labeller orchestrator call failed: {exc}") from exc
    if isinstance(data, dict):
        data["client_duration_ms"] = int((time.monotonic() - started) * 1000)
    return data


def labels_from_agent_response(data: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    output = data.get("output") if isinstance(data, dict) else None
    payload = output.get("output") if isinstance(output, dict) else None
    if not isinstance(payload, dict):
        return {}, {}, {}
    return (
        payload.get("booleans") if isinstance(payload.get("booleans"), dict) else {},
        payload.get("labels") if isinstance(payload.get("labels"), dict) else {},
        payload.get("counts") if isinstance(payload.get("counts"), dict) else {},
    )


def positive_memory_categories(booleans: dict[str, Any]) -> list[dict[str, str]]:
    categories: list[dict[str, str]] = []
    for gate_id, config in MEMORY_GATE_CATEGORIES.items():
        if booleans.get(gate_id) is True:
            categories.append({
                "gate_id": gate_id,
                "category": config["category"],
                "title": config["title"],
                "sensitivity": config["sensitivity"],
            })
    return categories


def memory_output_from_agent_response(data: dict[str, Any]) -> dict[str, Any]:
    output = data.get("output") if isinstance(data, dict) else None
    payload = output.get("output") if isinstance(output, dict) else None
    return payload if isinstance(payload, dict) else {}


def normalize_memory_candidates(
    raw_output: dict[str, Any],
    categories: list[dict[str, str]],
    event: dict[str, Any],
    messages: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    allowed = {item["category"]: item for item in categories}
    raw_candidates = raw_output.get("candidates") if isinstance(raw_output, dict) else []
    if not isinstance(raw_candidates, list):
        return []
    candidates: list[dict[str, Any]] = []
    now = datetime.now(timezone.utc).isoformat()
    context_event_ids = [str(message.get("event_id") or "") for message in messages]
    for item in raw_candidates:
        if not isinstance(item, dict):
            continue
        category = str(item.get("category") or "").strip()
        if category not in allowed:
            continue
        value = " ".join(str(item.get("value") or "").split())
        evidence = " ".join(str(item.get("evidence") or "").split())
        if not value or not evidence:
            continue
        try:
            confidence = float(item.get("confidence") or 0)
        except (TypeError, ValueError):
            confidence = 0
        confidence = max(0.0, min(1.0, confidence))
        default_sensitivity = allowed[category].get("sensitivity") or "normal"
        sensitivity = str(item.get("sensitivity") or default_sensitivity).strip().lower()
        if sensitivity not in {"normal", "sensitive"}:
            sensitivity = default_sensitivity
        candidates.append({
            "id": f"mem-{uuid.uuid4().hex[:12]}",
            "category": category,
            "category_title": allowed[category].get("title") or category,
            "gate_id": allowed[category].get("gate_id") or "",
            "value": value,
            "evidence": evidence,
            "confidence": round(confidence, 3),
            "sensitivity": sensitivity,
            "status": "candidate",
            "source": "memory_extraction",
            "event_id": str(event.get("event_id") or ""),
            "context_event_ids": context_event_ids,
            "from_handle": str(event.get("from_handle") or ""),
            "to_handle": str(event.get("to_handle") or ""),
            "subject": str(event.get("subject") or ""),
            "occurred_at": str(event.get("occurred_at") or ""),
            "created_at": now,
        })
    return candidates


def memory_store_path() -> Path:
    configured = getenv("MEMORY_STORE_PATH")
    return Path(configured) if configured else MEMORY_STORE_PATH


def store_memory_candidates(candidates: list[dict[str, Any]]) -> dict[str, Any]:
    path = memory_store_path()
    if not candidates:
        return {
            "status": "skipped",
            "stored_count": 0,
            "path": str(path),
        }
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        for candidate in candidates:
            stored = dict(candidate)
            stored["stored_at"] = datetime.now(timezone.utc).isoformat()
            handle.write(json.dumps(stored, ensure_ascii=False) + "\n")
    return {
        "status": "stored",
        "stored_count": len(candidates),
        "path": str(path),
    }


def extract_memory_candidates(
    event: dict[str, Any],
    messages: list[dict[str, Any]],
    context_scope: str,
    orchestrator_url: str,
    timeout_ms: int,
    categories: list[dict[str, str]],
) -> tuple[list[dict[str, Any]], dict[str, Any], dict[str, Any]]:
    if not categories:
        return [], {"status": "skipped", "reason": "no_positive_memory_gates"}, store_memory_candidates([])
    payload = {
        "kind": "memory_extraction",
        "event_id": str(event.get("event_id") or ""),
        "text": intent.transcript_for(messages, str(event.get("event_id") or "")) if context_scope == "communication_window" else text_for_event(event),
        "categories": categories,
        "metadata": {
            "context_scope": context_scope,
            "context_event_ids": [str(message.get("event_id") or "") for message in messages],
            "from_handle": event.get("from_handle"),
            "to_handle": event.get("to_handle"),
            "subject": event.get("subject"),
            "occurred_at": event.get("occurred_at"),
            "conversation_key": event.get("conversation_key"),
            "partner_role": event.get("partner_role"),
        },
    }
    agent_response = call_agent(orchestrator_url, payload, timeout_ms, None)
    raw_output = memory_output_from_agent_response(agent_response)
    candidates = normalize_memory_candidates(raw_output, categories, event, messages)
    store_status = store_memory_candidates(candidates)
    return candidates, agent_response, store_status


def build_message_result(
    event: dict[str, Any],
    messages: list[dict[str, Any]],
    context_scope: str,
    orchestrator_url: str,
    timeout_ms: int,
    questions: list[dict[str, str]],
    intent_result: dict[str, Any] | None = None,
) -> dict[str, Any]:
    started = time.monotonic()
    details: list[dict[str, Any]] = []
    for message in messages:
        for detail in regex_details(message):
            detail["event_id"] = str(message.get("event_id") or "")
            details.append(detail)

    payload = {
        "kind": str(event.get("kind") or "message"),
        "event_id": str(event.get("event_id") or ""),
        "text": intent.transcript_for(messages, str(event.get("event_id") or "")) if context_scope == "communication_window" else text_for_event(event),
        "metadata": {
            "context_scope": context_scope,
            "context_event_ids": [str(message.get("event_id") or "") for message in messages],
            "from_handle": event.get("from_handle"),
            "to_handle": event.get("to_handle"),
            "subject": event.get("subject"),
            "occurred_at": event.get("occurred_at"),
            "conversation_key": event.get("conversation_key"),
            "partner_role": event.get("partner_role"),
        },
    }
    agent_response = call_agent(orchestrator_url, payload, timeout_ms, questions)
    booleans, labels, counts = labels_from_agent_response(agent_response)
    signals = calculated_signals(messages, details)
    memory_categories = positive_memory_categories(booleans)
    memory_candidates, memory_agent_response, memory_store = extract_memory_candidates(
        event,
        messages,
        context_scope,
        orchestrator_url,
        timeout_ms,
        memory_categories,
    )

    duration_ms = int((time.monotonic() - started) * 1000)
    return {
        "event_id": str(event.get("event_id") or ""),
        "kind": str(event.get("kind") or ""),
        "occurred_at": str(event.get("occurred_at") or ""),
        "context_scope": context_scope,
        "context_event_ids": [str(message.get("event_id") or "") for message in messages],
        "from_handle": str(event.get("from_handle") or ""),
        "to_handle": str(event.get("to_handle") or ""),
        "subject": str(event.get("subject") or ""),
        "conversation_key": str(event.get("conversation_key") or ""),
        "partner_role": str(event.get("partner_role") or ""),
        "features": booleans,
        "labels": labels,
        "counts": counts,
        "details_found": details,
        "calculated_signals": signals,
        "memory_gates": memory_categories,
        "memory_candidates": memory_candidates,
        "memory_store": memory_store,
        "intent": intent_result or {},
        "duration_ms": duration_ms,
        "raw_agent_output": agent_response,
        "memory_agent_output": memory_agent_response,
    }


def fetch_latest_events(conn: str, cohort_handle: str, limit: int) -> list[dict[str, Any]]:
    where = intent.communication_filter()
    if cohort_handle:
        where += f"\n  AND {intent.handle_match_sql(cohort_handle)}"
    query = f"""
SELECT {intent.event_json_select()}
FROM events
WHERE {where}
ORDER BY occurred_at DESC, id::text DESC
LIMIT {max(1, limit)};
"""
    rows = intent.run_psql(conn, query)
    return sorted(rows, key=lambda row: (intent.parse_time(row.get("occurred_at")), str(row.get("event_id"))))


def select_origin(conn: str, origin_event_id: str, cohort_handle: str, discovery_hours: int) -> tuple[dict[str, Any], str]:
    if origin_event_id:
        origin = intent.fetch_origin_by_id(conn, origin_event_id)
        if not cohort_handle:
            cohort_handle = intent.infer_cohort_handle(origin)
        return origin, cohort_handle
    if cohort_handle:
        origin = intent.fetch_origin_by_cohort(conn, cohort_handle)
        return origin, cohort_handle
    cohort_handle = intent.fetch_mixed_channel_cohort(conn, discovery_hours)
    origin = intent.fetch_origin_by_cohort(conn, cohort_handle)
    return origin, cohort_handle


def run_extraction() -> dict[str, Any]:
    started_monotonic = time.monotonic()
    started_at = datetime.now(timezone.utc)
    source = getenv("SOURCE", "local").lower()
    mode = getenv("EXTRACTION_MODE", "window").lower()
    if mode not in {"single", "window", "batch"}:
        raise ExtractionError("EXTRACTION_MODE must be single, window, or batch")
    if source not in {"local", "fourpi", "closingthreads", "supabase"}:
        raise ExtractionError("SOURCE must be local, fourpi, closingthreads, or supabase")

    origin_event_id = getenv("ORIGIN_EVENT_ID") or getenv("EVENT_ID")
    cohort_handle = getenv("COHORT_HANDLE")
    window_size = positive_int("WINDOW_SIZE", 10)
    limit = positive_int("EXTRACTION_LIMIT", 25)
    lookback_hours = positive_int("TIMELINE_LOOKBACK_HOURS", 168)
    lookahead_hours = positive_int("TIMELINE_LOOKAHEAD_HOURS", 168)
    discovery_hours = positive_int("MIXED_CHANNEL_DISCOVERY_HOURS", 168)
    persist = getenv("PERSIST", "artifact")
    timeout_ms = max(positive_int("OPENAI_WINDOW_TIMEOUT_MS", 120000), 120000)
    orchestrator_url = getenv("ORCHESTRATOR_URL", DEFAULT_ORCHESTRATOR_URL)

    conn = "" if source == "supabase" else intent.db_url_for_source(source)
    supabase_events = fetch_supabase_email_events(limit) if source == "supabase" else []
    questions = fetch_questions(orchestrator_url)
    run_id = f"extract-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:8]}"

    errors: list[dict[str, Any]] = []
    results: list[dict[str, Any]] = []
    origin: dict[str, Any] | None = None
    timeline: list[dict[str, Any]] = []

    if source == "supabase" and mode in {"single", "window"}:
        origin, cohort_handle = select_supabase_origin(supabase_events, origin_event_id, cohort_handle)
        origin_event_id = str(origin.get("event_id") or "")
    elif mode in {"single", "window"}:
        origin, cohort_handle = select_origin(conn, origin_event_id, cohort_handle, discovery_hours)
        origin_event_id = str(origin.get("event_id") or "")

    if mode == "single":
        results.append(build_message_result(origin, [origin], "message", orchestrator_url, timeout_ms, questions))
    elif mode == "window":
        assert origin is not None
        if source == "supabase":
            timeline = supabase_timeline(supabase_events, origin, cohort_handle, lookback_hours, lookahead_hours)
        else:
            timeline = intent.fetch_timeline(conn, origin, cohort_handle, lookback_hours, lookahead_hours)
        windows = intent.build_windows(timeline, origin, window_size)
        for index, messages in enumerate(windows):
            window_started = time.monotonic()
            intent_payload = call_agent(
                orchestrator_url,
                {
                    "kind": "communication_window",
                    "event_id": origin_event_id,
                    "text": intent.transcript_for(messages, origin_event_id),
                    "metadata": {
                        "origin_event": intent.compact_event(origin),
                        "cohort_handle": cohort_handle,
                        "window_index": index,
                        "message_ids": [str(message.get("event_id") or "") for message in messages],
                        "kinds": [str(message.get("kind") or "") for message in messages],
                        "timestamps": [str(message.get("occurred_at") or "") for message in messages],
                        "participants": [intent.participants(message) for message in messages],
                    },
                },
                timeout_ms,
                None,
            )
            labeller = intent_payload.get("output") if isinstance(intent_payload, dict) else None
            inferred = labeller.get("output") if isinstance(labeller, dict) else {}
            result = build_message_result(
                origin,
                messages,
                "communication_window",
                orchestrator_url,
                timeout_ms,
                questions,
                inferred if isinstance(inferred, dict) else {},
            )
            result["window_index"] = index
            result["message_count"] = len(messages)
            result["message_ids"] = [str(message.get("event_id") or "") for message in messages]
            result["intent_agent_response"] = intent_payload
            result["window_duration_ms"] = int((time.monotonic() - window_started) * 1000)
            results.append(result)
    else:
        if source == "supabase":
            events = supabase_events
            if cohort_handle:
                events = [event for event in events if handle_matches_event(event, cohort_handle)]
            events = sorted(events, key=lambda row: (intent.parse_time(row.get("occurred_at")), str(row.get("event_id"))))[-limit:]
        else:
            events = fetch_latest_events(conn, cohort_handle, limit)
        if not events:
            raise ExtractionError("no email, SMS, or placeholder events found for batch extraction")
        for event in events:
            try:
                results.append(build_message_result(event, [event], "message", orchestrator_url, timeout_ms, questions))
            except ExtractionError as exc:
                errors.append({"event_id": str(event.get("event_id") or ""), "error": str(exc)})

    finished_at = datetime.now(timezone.utc)
    all_memory_candidates = [
        candidate
        for result in results
        for candidate in result.get("memory_candidates", [])
        if isinstance(candidate, dict)
    ]
    artifact = {
        "run_id": run_id,
        "created_at": started_at.isoformat(),
        "started_at": started_at.isoformat(),
        "finished_at": finished_at.isoformat(),
        "duration_ms": int((time.monotonic() - started_monotonic) * 1000),
        "source": source,
        "realtor_user_id": supabase_user_id() if source == "supabase" else "",
        "mode": mode,
        "origin_event_id": origin_event_id,
        "cohort_handle": cohort_handle,
        "window_size": window_size,
        "limit": limit,
        "persist": persist,
        "question_count": len(questions),
        "question_source": "orchestrator:/api/questions",
        "memory_gate_count": len(MEMORY_GATE_CATEGORIES),
        "memory_candidate_count": len(all_memory_candidates),
        "memory_store_path": str(memory_store_path()),
        "timeline_lookback_hours": lookback_hours,
        "timeline_lookahead_hours": lookahead_hours,
        "timeline_event_count": len(timeline),
        "timeline_event_ids": [str(message.get("event_id") or "") for message in timeline],
        "source_freshness": (
            supabase_freshness(supabase_events, origin)
            if source == "supabase"
            else {
                "live_source": source == "closingthreads",
                "source": source,
                "source_table": "events" if source == "closingthreads" else "",
                "checked_at": started_at.isoformat(),
            }
        ),
        "artifact_path": "",
        "results": results,
        "errors": errors,
    }
    ARTIFACT_DIR.mkdir(parents=True, exist_ok=True)
    artifact_path = ARTIFACT_DIR / f"{run_id}.json"
    artifact["artifact_path"] = str(artifact_path)
    artifact_path.write_text(json.dumps(artifact, indent=2), encoding="utf-8")
    return artifact


def print_summary(artifact: dict[str, Any]) -> None:
    print(f"run_id: {artifact['run_id']}")
    print(f"artifact: {artifact['artifact_path']}")
    print(f"source: {artifact['source']}")
    print(f"mode: {artifact['mode']}")
    print(f"cohort: {artifact.get('cohort_handle') or '-'}")
    print("")
    print("row | event | context | positive labels | details | calculated signals | memory candidates")
    print("----|-------|---------|-----------------|---------|-------------------|------------------")
    for index, result in enumerate(artifact.get("results", []), start=1):
        labels = result.get("labels") if isinstance(result.get("labels"), dict) else {}
        positives = [key for key, value in labels.items() if value and not str(value).startswith("not_")]
        print(
            f"{index} | {result.get('event_id')} | {result.get('context_scope')} | "
            f"{len(positives)} | {len(result.get('details_found') or [])} | "
            f"{len(result.get('calculated_signals') or [])} | "
            f"{len(result.get('memory_candidates') or [])}"
        )


def main() -> int:
    parser = argparse.ArgumentParser(description="Run multi-channel communication extraction")
    parser.add_argument("--json", action="store_true", help="print only the JSON artifact")
    args = parser.parse_args()
    try:
        artifact = run_extraction()
    except (ExtractionError, intent.ExperimentError) as exc:
        payload = {"status": "error", "error": str(exc)}
        print(json.dumps(payload) if args.json else f"error: {exc}", file=sys.stderr if not args.json else sys.stdout)
        return 1
    if args.json:
        print(json.dumps(artifact))
    else:
        print_summary(artifact)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
