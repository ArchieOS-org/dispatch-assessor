"""OpenAI-compatible labeling agent.

This wrapper sends email/SMS labeling prompts to an OpenAI chat-completions
endpoint. Set OPENAI_API_KEY for api.openai.com, or OPENAI_BASE_URL for a
compatible endpoint.
"""

from __future__ import annotations

import json
import os
import sys
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any

DEFAULT_OPENAI_BASE_URL = "https://api.openai.com/v1"
DEFAULT_OPENAI_MODEL = "gpt-4.1-mini"
ALLOWED_OUTCOMES = ("no", "yes", "unclear")
MEMORY_GATE_OUTCOMES = ("false", "true")
BOOLEAN_ALIASES = {
    "false": "no",
    "true": "yes",
}


def _env_int(name: str, default: int, minimum: int | None = None, maximum: int | None = None) -> int:
    raw = os.environ.get(name)
    try:
        value = int(str(raw).strip()) if raw is not None and str(raw).strip() else default
    except ValueError:
        value = default
    if minimum is not None:
        value = max(minimum, value)
    if maximum is not None:
        value = min(maximum, value)
    return value


def _read_input() -> dict[str, Any]:
    raw = sys.stdin.read() if not sys.stdin.isatty() else "{}"
    if not raw:
        return {}
    try:
        payload = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise SystemExit(f"invalid JSON payload: {exc}") from exc
    if not isinstance(payload, dict):
        raise SystemExit("input payload must be a JSON object")
    return payload


def _base_url() -> str:
    openai_base = (os.environ.get("OPENAI_BASE_URL") or os.environ.get("OPENAI_API_BASE") or "").strip()
    if openai_base:
        return openai_base.rstrip("/")
    return DEFAULT_OPENAI_BASE_URL


def _headers() -> dict[str, str]:
    headers = {"Content-Type": "application/json"}
    api_key = os.environ.get("OPENAI_API_KEY")
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    return headers


def _request_json(method: str, url: str, payload: dict[str, Any] | None, timeout: float) -> dict[str, Any]:
    body = None if payload is None else json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(url, data=body, method=method, headers=_headers())
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            if not raw:
                return {"status_code": resp.status}
            parsed = json.loads(raw)
            if isinstance(parsed, dict):
                parsed.setdefault("status_code", resp.status)
                return parsed
            return {"status_code": resp.status, "payload": parsed}
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            error_payload = json.loads(raw)
        except json.JSONDecodeError:
            error_payload = {"raw": raw}
        return {
            "status": "error",
            "status_code": exc.code,
            "error": str(exc),
            "payload": error_payload,
        }
    except Exception as exc:  # noqa: BLE001
        return {"status": "error", "error": str(exc)}


def _discover_model(base_url: str, timeout: float) -> str | None:
    configured = os.environ.get("OPENAI_MODEL", "").strip()
    if configured:
        return configured
    if "api.openai.com" in base_url:
        return DEFAULT_OPENAI_MODEL

    response = _request_json("GET", f"{base_url}/models", None, timeout)
    data = response.get("data")
    if isinstance(data, list):
        for item in data:
            if isinstance(item, dict) and item.get("id"):
                return str(item["id"])
    return None


def _provider(base_url: str) -> str:
    return "openai" if "api.openai.com" in base_url else "openai_compatible"


def _configuration_error(base_url: str) -> str:
    if _provider(base_url) == "openai" and not os.environ.get("OPENAI_API_KEY"):
        return "OPENAI_API_KEY is not set for https://api.openai.com/v1"
    return ""


def _input_text(payload: dict[str, Any]) -> str:
    return str(
        payload.get("text")
        or payload.get("body")
        or payload.get("content")
        or ""
    ).strip()


def _questions(payload: dict[str, Any]) -> list[dict[str, str]]:
    metadata = payload.get("metadata") if isinstance(payload.get("metadata"), dict) else {}
    raw = metadata.get("questions") if isinstance(metadata, dict) else None
    if not isinstance(raw, list):
        return []
    out = []
    for index, item in enumerate(raw, start=1):
        if isinstance(item, dict):
            text = str(item.get("question") or item.get("prompt") or item.get("text") or "").strip()
            question_id = str(item.get("id") or item.get("name") or f"question_{index:02d}").strip()
            feature = str(item.get("feature") or item.get("maps_to") or "").strip()
            negative = str(item.get("negative") or item.get("no") or "").strip()
            positive = str(item.get("positive") or item.get("yes") or "").strip()
        else:
            text = str(item).strip()
            question_id = f"question_{index:02d}"
            feature = ""
            negative = ""
            positive = ""
        if text:
            out.append({
                "id": question_id,
                "feature": feature,
                "question": text,
                "negative": negative or f"not_{question_id}",
                "positive": positive or question_id,
            })
    return out


def _default_questions() -> list[dict[str, str]]:
    return [
        {
            "id": "explicit_action",
            "feature": "action_requested",
            "question": "Does this communication explicitly ask someone to take an action?",
            "negative": "not_explicit_action",
            "positive": "explicit_action",
        },
        {
            "id": "time_sensitive",
            "feature": "time_sensitive",
            "question": "Does this communication explicitly indicate urgency, a deadline, or time sensitivity?",
            "negative": "not_time_sensitive",
            "positive": "time_sensitive",
        },
        {
            "id": "deal_relevance",
            "feature": "deal_relevance",
            "question": "Does this communication directly discuss a real estate deal or transaction?",
            "negative": "not_deal_relevance",
            "positive": "deal_relevance",
        },
    ]


def _prompt(payload: dict[str, Any]) -> list[dict[str, str]]:
    metadata = payload.get("metadata") if isinstance(payload.get("metadata"), dict) else {}
    kind = str(payload.get("kind") or "unknown").strip()
    if kind == "communication_window":
        user = {
            "context": {
                "event_id": payload.get("event_id"),
                "kind": kind,
                "metadata": metadata,
            },
            "transcript": _input_text(payload),
            "output_schema": {
                "purpose": "string",
                "intent": "string",
                "requested_action": "string or null",
                "urgency": "string",
                "responsible_party": "string or null",
                "timeline_stage": "string",
                "what_changed_with_added_context": "string",
                "confidence": "number from 0 to 1",
            },
        }
        return [
            {
                "role": "system",
                "content": (
                    "You infer purpose and intent from email/SMS communication windows "
                    "for a mortgage and real-estate closing workflow. Return strict JSON "
                    "with exactly these keys: purpose, intent, requested_action, urgency, "
                    "responsible_party, timeline_stage, what_changed_with_added_context, "
                    "confidence. Do not include markdown or extra keys."
                ),
            },
            {"role": "user", "content": json.dumps(user, ensure_ascii=False)},
        ]

    questions = _questions(payload)
    if not questions:
        questions = _default_questions()

    context = {
        "event_id": payload.get("event_id"),
        "kind": kind,
        "metadata": metadata,
    }

    user = {
        "context": context,
        "questions": questions,
        "message_text": _input_text(payload),
    }

    return [
        {
            "role": "system",
            "content": (
                "You label communications for a mortgage and real-estate closing workflow. "
                "Answer every supplied question. Return strict JSON with keys: "
                "answers, labels, confidence, rationale. answers must be an array of "
                "objects with question and answer fields. Do not include markdown."
            ),
        },
        {"role": "user", "content": json.dumps(user, ensure_ascii=False)},
    ]


def _chat_completion(base_url: str, model: str, payload: dict[str, Any], timeout: float) -> dict[str, Any]:
    max_tokens = int(os.environ.get("OPENAI_MAX_TOKENS") or "512")
    request_payload = {
        "model": model,
        "messages": _prompt(payload),
        "temperature": 0,
        "max_tokens": max_tokens,
    }
    return _request_json("POST", f"{base_url}/chat/completions", request_payload, timeout)


def _chat_completion_messages(
    base_url: str,
    model: str,
    messages: list[dict[str, str]],
    timeout: float,
    max_tokens: int,
) -> dict[str, Any]:
    request_payload = {
        "model": model,
        "messages": messages,
        "temperature": 0,
        "max_tokens": max_tokens,
        "stop": ["\n"],
    }
    if _provider(base_url) != "openai":
        request_payload["chat_template_kwargs"] = {"enable_thinking": False}
    return _request_json("POST", f"{base_url}/chat/completions", request_payload, timeout)


def _is_memory_gate(question: dict[str, str]) -> bool:
    question_id = str(question.get("id") or "")
    return question_id.startswith("memory_")


def _memory_prompt(payload: dict[str, Any]) -> list[dict[str, str]]:
    metadata = payload.get("metadata") if isinstance(payload.get("metadata"), dict) else {}
    categories = payload.get("categories") if isinstance(payload.get("categories"), list) else []
    user = {
        "event_id": payload.get("event_id"),
        "categories": categories,
        "message_text": _input_text(payload),
        "communication_metadata": {
            "from_handle": metadata.get("from_handle"),
            "to_handle": metadata.get("to_handle"),
            "subject": metadata.get("subject"),
            "occurred_at": metadata.get("occurred_at"),
            "context_event_ids": metadata.get("context_event_ids"),
        },
        "output_schema": {
            "candidates": [
                {
                    "category": "one of the supplied category ids",
                    "value": "short memory candidate stated by the message",
                    "evidence": "short exact quote or close span from the message",
                    "confidence": "number from 0 to 1",
                    "sensitivity": "normal or sensitive",
                }
            ]
        },
    }
    return [
        {
            "role": "system",
            "content": (
                "Extract possible client memory candidates from real-estate communications. "
                "Return strict JSON with exactly one key: candidates. candidates must be an array. "
                "Only include memories explicitly supported by the supplied text and only for the supplied categories. "
                "Do not infer. Do not include transaction facts unless they reveal a personal memory. "
                "Use sensitivity=sensitive for health, disability, medical, or accessibility information. "
                "Return an empty candidates array when there is no explicit memory. No markdown."
            ),
        },
        {"role": "user", "content": json.dumps(user, ensure_ascii=False)},
    ]


def _enum_prompt(payload: dict[str, Any], question: dict[str, str], repair: bool = False) -> list[dict[str, str]]:
    metadata = payload.get("metadata") if isinstance(payload.get("metadata"), dict) else {}
    submitted_text = _input_text(payload)
    allowed_outputs = list(MEMORY_GATE_OUTCOMES if _is_memory_gate(question) else ALLOWED_OUTCOMES)
    user = {
        "question": question["question"],
        "allowed_outputs": allowed_outputs,
        "submitted_text": submitted_text,
        "communication_metadata": {
            "event_id": payload.get("event_id"),
            "kind": payload.get("kind") or "unknown",
            "from_handle": metadata.get("from_handle"),
            "to_handle": metadata.get("to_handle"),
            "subject": metadata.get("subject"),
            "occurrence": metadata.get("occurrence"),
            "status": metadata.get("status"),
        },
    }
    if repair:
        user["repair"] = f"The previous output was invalid. Return only one of: {', '.join(allowed_outputs)}."
    outcome_rule = (
        "For memory questions, choose true only when submitted_text explicitly exposes the requested client memory. "
        "Choose false when explicit evidence is absent or ambiguous."
        if _is_memory_gate(question)
        else (
            "Choose yes only when submitted_text explicitly supports the prompt. Choose no when submitted_text is "
            "about something else or lacks that evidence. No is the default when explicit evidence is absent. "
            "Do not infer missing lifecycle stages, transaction sides, or likely next steps. Use unclear only when "
            "the submitted text is too ambiguous to decide."
        )
    )
    return [
        {
            "role": "system",
            "content": (
                "You are a literal communication evidence checker. Return exactly one allowed outcome. "
                "Output only the outcome text. No punctuation. No quotes. No markdown. No explanation. "
                f"Evaluate the question only against submitted_text. {outcome_rule}"
            ),
        },
        {"role": "user", "content": json.dumps(user, ensure_ascii=False)},
    ]


def _normalize_outcome(raw: str) -> str | None:
    value = raw.strip().strip("\"'`.,:;!?()[]{}").lower().replace("_", " ")
    value = " ".join(value.split())
    value = BOOLEAN_ALIASES.get(value, value)
    if value in ALLOWED_OUTCOMES:
        return value
    return None


def _boolean_answer(answer: str | None) -> bool | None:
    if answer == "yes":
        return True
    if answer == "no":
        return False
    return None


def _label_for_answer(question: dict[str, str], answer: str | None) -> str | None:
    if answer == "yes":
        return question.get("positive") or question.get("id")
    if answer == "no":
        return question.get("negative") or f"not_{question.get('id')}"
    return None


def _classify_question(
    base_url: str,
    model: str,
    payload: dict[str, Any],
    question: dict[str, str],
    timeout: float,
    max_tokens: int,
    retries: int,
) -> dict[str, Any]:
    attempts = []
    for attempt in range(retries + 1):
        response = _chat_completion_messages(
            base_url,
            model,
            _enum_prompt(payload, question, repair=attempt > 0),
            timeout,
            max_tokens,
        )
        if response.get("status") == "error":
            attempts.append({"attempt": attempt + 1, "status": "error", "error": response.get("error"), "raw": response})
            continue
        content = _content(response)
        normalized = _normalize_outcome(content)
        usage = response.get("usage") if isinstance(response.get("usage"), dict) else {}
        attempts.append({
            "attempt": attempt + 1,
            "raw": content,
            "normalized": normalized,
            "usage": usage,
        })
        if normalized in ALLOWED_OUTCOMES:
            label = _label_for_answer(question, normalized)
            return {
                "id": question.get("id"),
                "feature": question.get("feature"),
                "question": question["question"],
                "answer": normalized,
                "boolean_answer": _boolean_answer(normalized),
                "label": label,
                "ok": True,
                "attempts": attempts,
                "usage": usage,
            }
    return {
        "id": question.get("id"),
        "feature": question.get("feature"),
        "question": question["question"],
        "answer": None,
        "boolean_answer": None,
        "label": None,
        "ok": False,
            "error": "invalid_enum_output",
        "attempts": attempts,
    }


def _content(response: dict[str, Any]) -> str:
    choices = response.get("choices")
    if not isinstance(choices, list) or not choices:
        return ""
    first = choices[0]
    if not isinstance(first, dict):
        return ""
    message = first.get("message")
    if isinstance(message, dict):
        return str(message.get("content") or "").strip()
    return str(first.get("text") or "").strip()


def _parse_content(content: str) -> Any:
    if not content:
        return None
    try:
        return json.loads(content)
    except json.JSONDecodeError:
        if "</think>" in content:
            after_think = content.rsplit("</think>", 1)[1].strip()
            try:
                return json.loads(after_think)
            except json.JSONDecodeError:
                pass
        extracted_object = _extract_last_json(content, object_only=True)
        if extracted_object is not None:
            return extracted_object
        extracted = _extract_last_json(content)
        if extracted is not None:
            return extracted
        return {"raw": content}


def _extract_last_json(content: str, object_only: bool = False) -> Any:
    starts = [index for index, char in enumerate(content) if char in "[{"]
    for start in reversed(starts):
        if object_only and content[start] != "{":
            continue
        stack: list[str] = []
        in_string = False
        escaped = False
        for index in range(start, len(content)):
            char = content[index]
            if in_string:
                if escaped:
                    escaped = False
                elif char == "\\":
                    escaped = True
                elif char == '"':
                    in_string = False
                continue
            if char == '"':
                in_string = True
                continue
            if char in "[{":
                stack.append("]" if char == "[" else "}")
                continue
            if char in "]}":
                if not stack or stack.pop() != char:
                    break
                if not stack:
                    candidate = content[start:index + 1]
                    try:
                        return json.loads(candidate)
                    except json.JSONDecodeError:
                        break
    return None


def main() -> int:
    payload = _read_input()
    base_url = _base_url()
    timeout = float(os.environ.get("OPENAI_TIMEOUT_SECONDS") or "30")
    config_error = _configuration_error(base_url)
    if config_error:
        print(json.dumps({
            "status": "error",
            "error": config_error,
            "base_url": base_url,
            "provider": _provider(base_url),
            "trace_id": os.environ.get("TRACE_ID"),
        }))
        return 2

    model = _discover_model(base_url, timeout)
    if not model:
        print(json.dumps({
            "status": "error",
            "error": "OpenAI model selection failed",
            "base_url": base_url,
            "trace_id": os.environ.get("TRACE_ID"),
        }))
        return 2

    if str(payload.get("kind") or "unknown").strip() == "memory_extraction":
        max_tokens = _env_int("OPENAI_MEMORY_MAX_TOKENS", 512, minimum=64, maximum=2048)
        response = _chat_completion_messages(
            base_url,
            model,
            _memory_prompt(payload),
            timeout,
            max_tokens,
        )
        if response.get("status") == "error":
            response["base_url"] = base_url
            response["trace_id"] = os.environ.get("TRACE_ID")
            print(json.dumps(response))
            return 1
        content = _content(response)
        result = {
            "status": "ok",
            "mode": "memory_extraction",
            "trace_id": os.environ.get("TRACE_ID"),
            "event_id": payload.get("event_id"),
            "kind": payload.get("kind") or "unknown",
            "base_url": base_url,
            "model": model,
            "provider": _provider(base_url),
            "input_chars": len(_input_text(payload)),
            "output": _parse_content(content),
            "raw_content": content,
            "usage": response.get("usage"),
        }
        print(json.dumps(result))
        return 0

    if str(payload.get("kind") or "unknown").strip() != "communication_window":
        questions = _questions(payload) or _default_questions()
        max_tokens = _env_int("OPENAI_MAX_TOKENS", 1, minimum=1, maximum=8)
        retries = _env_int("OPENAI_ENUM_RETRIES", 2, minimum=0, maximum=5)
        requested_concurrency = _env_int("OPENAI_CONCURRENCY", 4, minimum=1, maximum=16)
        concurrency = min(requested_concurrency, max(len(questions), 1))
        submitted_text = _input_text(payload)
        print(json.dumps({
            "event": "classification_started",
            "question_count": len(questions),
            "concurrency": concurrency,
            "input_chars": len(submitted_text),
            "input_preview": submitted_text[:240],
        }), file=sys.stderr, flush=True)
        answers: list[dict[str, Any] | None] = [None] * len(questions)
        total_prompt_tokens = 0
        total_completion_tokens = 0

        with ThreadPoolExecutor(max_workers=concurrency) as executor:
            futures = {
                executor.submit(_classify_question, base_url, model, payload, question, timeout, max_tokens, retries): (index, question)
                for index, question in enumerate(questions, start=1)
            }
            for future in as_completed(futures):
                index, question = futures[future]
                try:
                    result = future.result()
                except Exception as exc:  # noqa: BLE001
                    result = {
                        "id": question.get("id"),
                        "feature": question.get("feature"),
                        "question": question["question"],
                        "answer": None,
                        "boolean_answer": None,
                        "label": None,
                        "ok": False,
                        "error": str(exc),
                        "attempts": [],
                    }
                result["index"] = index
                answers[index - 1] = result
                for attempt in result.get("attempts", []):
                    usage = attempt.get("usage") if isinstance(attempt, dict) and isinstance(attempt.get("usage"), dict) else {}
                    total_prompt_tokens += int(usage.get("prompt_tokens") or 0)
                    total_completion_tokens += int(usage.get("completion_tokens") or 0)
                print(json.dumps({
                    "event": "question_classified",
                    "index": index,
                    "count": len(questions),
                    "id": question.get("id"),
                    "answer": result.get("answer"),
                    "boolean_answer": result.get("boolean_answer"),
                    "ok": result.get("ok"),
                    "input_chars": len(submitted_text),
                }), file=sys.stderr, flush=True)
                if not result.get("ok"):
                    print(json.dumps({
                        "event": "question_classification_failed",
                        "index": index,
                        "count": len(questions),
                        "id": question.get("id"),
                        "error": result.get("error"),
                        "attempts": result.get("attempts", []),
                    }), file=sys.stderr, flush=True)

        ordered_answers = [item for item in answers if item is not None]

        output = {
            "answers": ordered_answers,
            "labels": {
                item["id"]: item.get("label")
                for item in ordered_answers
                if item.get("id") and item.get("ok")
            },
            "booleans": {
                item["id"]: item.get("boolean_answer")
                for item in ordered_answers
                if item.get("id") and item.get("ok")
            },
            "counts": {
                "questions": len(questions),
                "ok": sum(1 for item in ordered_answers if item.get("ok")),
                "failed": sum(1 for item in ordered_answers if not item.get("ok")),
                "concurrency": concurrency,
            },
        }
        failed_count = sum(1 for item in ordered_answers if not item.get("ok"))
        result = {
            "status": "error" if failed_count == len(ordered_answers) else "ok",
            "mode": "per_question_boolean",
            "trace_id": os.environ.get("TRACE_ID"),
            "event_id": payload.get("event_id"),
            "kind": payload.get("kind") or "unknown",
            "base_url": base_url,
            "model": model,
            "provider": _provider(base_url),
            "input_chars": len(submitted_text),
            "output": output,
            "usage": {
                "prompt_tokens": total_prompt_tokens,
                "completion_tokens": total_completion_tokens,
                "total_tokens": total_prompt_tokens + total_completion_tokens,
            },
        }
        print(json.dumps(result))
        return 1 if result["status"] == "error" else 0

    response = _chat_completion(base_url, model, payload, timeout)
    if response.get("status") == "error":
        response["base_url"] = base_url
        response["trace_id"] = os.environ.get("TRACE_ID")
        print(json.dumps(response))
        return 1

    content = _content(response)
    result = {
        "status": "ok",
        "trace_id": os.environ.get("TRACE_ID"),
        "event_id": payload.get("event_id"),
        "kind": payload.get("kind") or "unknown",
        "base_url": base_url,
        "model": model,
        "provider": _provider(base_url),
        "output": _parse_content(content),
        "raw_content": content,
        "usage": response.get("usage"),
    }
    print(json.dumps(result))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
