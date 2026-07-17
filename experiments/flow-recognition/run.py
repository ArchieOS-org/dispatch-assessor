#!/usr/bin/env python3
"""Recognize real-estate flow positions and recommend configured workflows.

The runner consumes extraction artifacts when available, maps positive evidence
labels into the four real-estate flows, evaluates configured recommend-only
workflows, optionally inspects ClosingThreads Sign templates, and writes one
artifact under experiments/flow-recognition/.
"""

from __future__ import annotations

import argparse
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
from typing import Any


ROOT = Path(__file__).resolve().parents[2]
ARTIFACT_DIR = ROOT / "experiments" / "flow-recognition"
EXTRACTION_DIR = ROOT / "experiments" / "extractions"
EXTRACTION_RUNNER = ROOT / "experiments" / "extractions" / "run.py"
QUESTION_SET = ROOT / "email-listener" / "questions" / "phase-drift-v2.portable.yaml"
DEFAULT_WORKFLOW_CONFIG = ROOT / "config" / "closingthreads-workflows.yaml"
DEFAULT_SIGN_BASE_URL = "https://sign.closingthreads.com"


class FlowRecognitionError(RuntimeError):
    pass


FLOW_ORDER = ("sell", "buy", "lease_out", "lease_in")
SIDE_LABELS = {
    "sell": {"selling_side", "relationship_seller_revealed"},
    "buy": {"buying_side", "relationship_buyer_revealed"},
    "lease_out": {"leasing_out_side", "relationship_lessor_revealed"},
    "lease_in": {"leasing_in_side", "relationship_tenant_revealed"},
}
SUPPRESSION_LABELS = {
    "marketing_email",
    "newsletter_or_market_update",
    "personal_non_deal_message",
    "admin_email",
    "not_deal",
    "not_deal_relevance",
}
PRE_FLOW_LABELS = {
    "lead_stage",
    "client_search",
    "valuation_visit",
    "seller_consult_requested",
    "seller_value_question",
    "past_client_reengagement",
    "warm_referral_introduction",
    "client_motivation",
    "client_timeline",
    "budget_or_price_range",
    "must_have_criteria",
}
CONCRETE_LABELS = {
    "application_pending",
    "closed_stage",
    "representation_paperwork",
    "transaction_paperwork",
    "offer_drafted",
    "offer_received_narrow",
    "listing_agreement_sent",
    "listing_agreement_signed",
    "offer_sent_for_signature",
    "offer_signed_by_client",
    "counteroffer_received",
    "counteroffer_sent",
    "conditional_acceptance_reported",
    "condition_waiver_requested",
    "condition_waiver_signed",
    "deal_now_firm",
    "deposit_instructions_sent",
    "deposit_requested",
    "deposit_delivered",
    "deposit_received",
    "lawyer_info_requested",
    "lawyer_info_provided",
    "lawyer_handoff_completed",
    "closing_documents_sent",
    "closing_documents_signed",
    "closing_completed_reported",
    "lease_agreement_sent",
    "lease_agreement_signed",
    "tenant_insurance_requested",
    "first_last_deposit_requested",
    "first_last_deposit_received",
    "keys_released",
    "signature_missing",
    "missing_signature_blocker",
}
DETAIL_REQUIREMENT_TYPES = {
    "client_name": {"PERSON_NAME"},
    "property_address": {"PROPERTY_ADDRESS", "POSTAL_CODE", "MLS_NUMBER"},
    "money_amount": {"MONEY_AMOUNT"},
    "closing_date": {"DATE"},
    "lawyer_contact": {"EMAIL", "PHONE", "PERSON_NAME"},
    "email": {"EMAIL"},
    "phone": {"PHONE"},
    "signer_role": {"PERSON_NAME"},
    "lease_start_date": {"DATE"},
}


def getenv(name: str, default: str = "") -> str:
    return os.environ.get(name, default).strip()


def positive_int(name: str, default: int) -> int:
    raw = getenv(name)
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise FlowRecognitionError(f"{name} must be an integer") from exc
    if value < 0:
        raise FlowRecognitionError(f"{name} must be non-negative")
    return value


def parse_scalar(value: str) -> Any:
    value = value.strip()
    if value == "":
        return ""
    if (value.startswith('"') and value.endswith('"')) or (value.startswith("'") and value.endswith("'")):
        return value[1:-1]
    lowered = value.lower()
    if lowered == "true":
        return True
    if lowered == "false":
        return False
    try:
        if "." in value:
            return float(value)
        return int(value)
    except ValueError:
        return value


def parse_simple_yaml(path: Path) -> dict[str, Any]:
    """Parse the small YAML subset used by the workflow registry."""

    if not path.exists():
        raise FlowRecognitionError(f"workflow config not found: {path}")
    lines: list[tuple[int, str]] = []
    for raw in path.read_text(encoding="utf-8").splitlines():
        if not raw.strip() or raw.lstrip().startswith("#"):
            continue
        lines.append((len(raw) - len(raw.lstrip(" ")), raw.strip()))

    def parse_node(index: int, indent: int) -> tuple[Any, int]:
        if index >= len(lines):
            return {}, index
        _, content = lines[index]
        if content.startswith("- "):
            return parse_list(index, indent)
        return parse_dict(index, indent)

    def parse_dict(index: int, indent: int) -> tuple[dict[str, Any], int]:
        out: dict[str, Any] = {}
        while index < len(lines):
            line_indent, content = lines[index]
            if line_indent < indent or content.startswith("- "):
                break
            if line_indent > indent:
                index += 1
                continue
            if ":" not in content:
                index += 1
                continue
            key, value = [part.strip() for part in content.split(":", 1)]
            index += 1
            if value:
                out[key] = parse_scalar(value)
                continue
            if index >= len(lines):
                out[key] = {}
                continue
            child_indent = lines[index][0]
            if child_indent < indent:
                out[key] = {}
                continue
            out[key], index = parse_node(index, child_indent)
        return out, index

    def parse_list(index: int, indent: int) -> tuple[list[Any], int]:
        out: list[Any] = []
        while index < len(lines):
            line_indent, content = lines[index]
            if line_indent != indent or not content.startswith("- "):
                break
            item = content[2:].strip()
            index += 1
            if ":" not in item:
                out.append(parse_scalar(item))
                continue
            key, value = [part.strip() for part in item.split(":", 1)]
            obj: dict[str, Any] = {}
            if value:
                obj[key] = parse_scalar(value)
            elif index < len(lines) and lines[index][0] > line_indent:
                obj[key], index = parse_node(index, lines[index][0])
            else:
                obj[key] = {}
            if index < len(lines) and lines[index][0] > line_indent and not lines[index][1].startswith("- "):
                extra, index = parse_dict(index, lines[index][0])
                obj.update(extra)
            out.append(obj)
        return out, index

    parsed, next_index = parse_node(0, lines[0][0] if lines else 0)
    if next_index < len(lines) or not isinstance(parsed, dict):
        raise FlowRecognitionError(f"invalid workflow config YAML: {path}")
    return parsed


def parse_question_maps(path: Path = QUESTION_SET) -> tuple[dict[str, list[str]], dict[str, list[str]], dict[str, int]]:
    text = path.read_text(encoding="utf-8")
    stage_order: dict[str, list[str]] = {}
    current_flow = ""
    in_flows = False
    for raw in text.splitlines():
        if raw.strip() == "flows:":
            in_flows = True
            continue
        if in_flows and raw and raw[0] not in " -":
            break
        if not in_flows:
            continue
        stripped = raw.strip()
        if stripped.endswith(":") and not stripped.startswith("- "):
            current_flow = stripped[:-1]
            stage_order[current_flow] = []
        elif stripped.startswith("- ") and current_flow:
            stage_order[current_flow].append(stripped[2:].strip())

    maps: dict[str, dict[str, list[str]]] = {}
    current_question = ""
    in_questions = False
    in_maps = False
    active_flow = ""
    for raw in text.splitlines():
        stripped = raw.strip()
        indent = len(raw) - len(raw.lstrip(" "))
        if stripped == "questions:":
            in_questions = True
            continue
        if not in_questions:
            continue
        if raw and raw[0] not in " -":
            break
        if stripped.startswith("- name:"):
            current_question = stripped.split(":", 1)[1].strip()
            maps.setdefault(current_question, {})
            in_maps = False
            active_flow = ""
            continue
        if not current_question:
            continue
        if stripped == "maps_to:":
            in_maps = True
            active_flow = ""
            continue
        if in_maps:
            if indent <= 2 and stripped and not stripped.startswith("- "):
                in_maps = False
                active_flow = ""
                continue
            if stripped.endswith(":") and not stripped.startswith("- "):
                active_flow = stripped[:-1]
                maps[current_question].setdefault(active_flow, [])
            elif stripped.startswith("- ") and active_flow:
                maps[current_question].setdefault(active_flow, []).append(stripped[2:].strip())

    question_stage_map: dict[str, list[str]] = {}
    question_flow_map: dict[str, list[str]] = {}
    for question, flow_map in maps.items():
        stages: list[str] = []
        flows: list[str] = []
        for flow, flow_stages in flow_map.items():
            if flow_stages:
                flows.append(flow)
            for stage in flow_stages:
                stages.append(f"{flow}:{stage}")
        if stages:
            question_stage_map[question] = stages
            question_flow_map[question] = sorted(set(flows), key=lambda item: FLOW_ORDER.index(item) if item in FLOW_ORDER else 99)
    stage_index = {
        f"{flow}:{stage}": idx
        for flow, stages in stage_order.items()
        for idx, stage in enumerate(stages)
    }
    return question_stage_map, question_flow_map, stage_index


def validate_workflows(config: dict[str, Any], stage_index: dict[str, int]) -> list[dict[str, Any]]:
    workflows = config.get("workflows")
    if not isinstance(workflows, list) and isinstance(config.get("action_families"), list):
        workflows = compile_action_families(config)
    if not isinstance(workflows, list):
        raise FlowRecognitionError("workflow config must contain workflows or action_families list")
    global_suppression_labels = list_field(config.get("suppression_labels")) or sorted(SUPPRESSION_LABELS)
    validated: list[dict[str, Any]] = []
    for item in workflows:
        if not isinstance(item, dict):
            raise FlowRecognitionError("each workflow must be an object")
        workflow = dict(item)
        flow = str(workflow.get("flow") or "").strip()
        stage = str(workflow.get("stage") or "").strip()
        mode = str(workflow.get("mode") or "").strip()
        workflow_id = str(workflow.get("id") or "").strip()
        if not workflow_id:
            raise FlowRecognitionError("workflow missing id")
        if flow not in FLOW_ORDER:
            raise FlowRecognitionError(f"workflow {workflow_id} has unknown flow {flow}")
        if f"{flow}:{stage}" not in stage_index:
            raise FlowRecognitionError(f"workflow {workflow_id} has unknown stage {flow}:{stage}")
        if mode != "recommend_only":
            raise FlowRecognitionError(f"workflow {workflow_id} uses unsupported mode {mode}; v1 is recommend_only")
        trigger = workflow.get("trigger")
        if not isinstance(trigger, dict):
            raise FlowRecognitionError(f"workflow {workflow_id} missing trigger")
        labels = trigger.get("any_labels")
        if not isinstance(labels, list) or not labels:
            raise FlowRecognitionError(f"workflow {workflow_id} trigger.any_labels must be non-empty")
        trigger["any_labels"] = [str(label).strip() for label in labels if str(label).strip()]
        trigger["required_confidence"] = float(trigger.get("required_confidence") or 0.75)
        for key in ("required_details", "recommended_documents", "tool_candidates", "suppression_labels"):
            workflow[key] = list_field(workflow.get(key))
        if not workflow["suppression_labels"]:
            workflow["suppression_labels"] = list(global_suppression_labels)
        validated.append(workflow)
    return validated


def compile_action_families(config: dict[str, Any]) -> list[dict[str, Any]]:
    """Expand compact v2 action families into the v1 matcher contract."""

    defaults = config.get("defaults") if isinstance(config.get("defaults"), dict) else {}
    mode = str(defaults.get("mode") or config.get("mode") or "").strip()
    default_tools = list_field(defaults.get("tool_candidates"))
    default_policy = str(defaults.get("presentation_policy") or "").strip()
    workflows: list[dict[str, Any]] = []
    for family in config.get("action_families") or []:
        if not isinstance(family, dict):
            raise FlowRecognitionError("each action family must be an object")
        family_id = str(family.get("id") or "").strip()
        routes = family.get("routes")
        if not family_id or not isinstance(routes, list) or not routes:
            raise FlowRecognitionError("each action family requires id and routes")
        family_labels = list_field(family.get("labels"))
        if not family_labels:
            raise FlowRecognitionError(f"action family {family_id} requires labels")
        for route in routes:
            if not isinstance(route, dict):
                raise FlowRecognitionError(f"action family {family_id} route must be an object")
            flow = str(route.get("flow") or "").strip()
            trigger_labels = sorted(set(family_labels + list_field(route.get("labels")) + list(SIDE_LABELS.get(flow, set()))))
            workflow_id = str(route.get("id") or f"{flow}_{family_id}").strip()
            workflows.append({
                "id": workflow_id,
                "title": route.get("title") or family.get("title") or workflow_id,
                "goal": route.get("goal") or family.get("goal") or family_id,
                "why": route.get("why") or family.get("why") or "",
                "flow": flow,
                "stage": route.get("stage"),
                "mode": route.get("mode") or family.get("mode") or mode,
                "trigger": {
                    "any_labels": trigger_labels,
                    "required_confidence": route.get("required_confidence") or family.get("required_confidence") or 0.75,
                },
                "required_details": list_field(route.get("required_details")) or list_field(family.get("required_details")),
                "recommended_documents": list_field(route.get("documents")) or list_field(family.get("documents")),
                "recommended_action": route.get("action") or family.get("action") or "",
                "tool_candidates": list_field(route.get("tool_candidates")) or list_field(family.get("tool_candidates")) or list(default_tools),
                "presentation_policy": route.get("presentation_policy") or family.get("presentation_policy") or default_policy,
                "suppression_labels": list_field(route.get("suppression_labels")) or list_field(family.get("suppression_labels")),
            })
    return workflows


def load_workflow_config(path: Path) -> tuple[dict[str, Any], list[dict[str, Any]], dict[str, list[str]], dict[str, list[str]], dict[str, int]]:
    question_stage_map, question_flow_map, stage_index = parse_question_maps()
    config = parse_simple_yaml(path)
    workflows = validate_workflows(config, stage_index)
    return config, workflows, question_stage_map, question_flow_map, stage_index


def positive_label_keys(result: dict[str, Any]) -> set[str]:
    labels = result.get("labels") if isinstance(result.get("labels"), dict) else {}
    features = result.get("features") if isinstance(result.get("features"), dict) else {}
    positives: set[str] = set()
    for key, value in features.items():
        if value is True:
            positives.add(str(key))
    for key, value in labels.items():
        text = str(value or "")
        normalized = text.lower().replace("_", " ").strip()
        is_negative = normalized.startswith("not ") or normalized.startswith("no ") or normalized in {"false", "none"}
        if text and not is_negative:
            positives.add(str(key))
            positives.add(text)
    return positives


def suppression_label_keys(result: dict[str, Any]) -> set[str]:
    labels = result.get("labels") if isinstance(result.get("labels"), dict) else {}
    features = result.get("features") if isinstance(result.get("features"), dict) else {}
    suppressions: set[str] = set()
    for key, value in features.items():
        if value is True and str(key) in SUPPRESSION_LABELS:
            suppressions.add(str(key))
    for key, value in labels.items():
        text = str(value or "").strip()
        if not text:
            continue
        normalized = text.lower().replace("_", " ").strip()
        normalized_key = normalized.replace(" ", "_")
        if normalized.startswith("not ") or normalized.startswith("no "):
            if normalized_key in {"not_deal", "not_deal_relevance", "no_deal"}:
                suppressions.add("not_deal")
            continue
        if normalized_key in SUPPRESSION_LABELS:
            suppressions.add(normalized_key)
            continue
        if str(key) in SUPPRESSION_LABELS and normalized in {"yes", "true"}:
            suppressions.add(str(key))
    return suppressions


def detail_types(result: dict[str, Any]) -> set[str]:
    details = result.get("details_found") if isinstance(result.get("details_found"), list) else []
    return {str(item.get("type") or "") for item in details if isinstance(item, dict)}


def workflow_missing_details(workflow: dict[str, Any], found_types: set[str]) -> list[str]:
    missing: list[str] = []
    for required in workflow.get("required_details") or []:
        accepted = DETAIL_REQUIREMENT_TYPES.get(str(required), set())
        if accepted and not (found_types & accepted):
            missing.append(str(required))
    return missing


def list_field(value: Any) -> list[str]:
    return [str(item).strip() for item in value] if isinstance(value, list) else []


def recognize_result(
    result: dict[str, Any],
    previous: dict[str, Any] | None,
    workflows: list[dict[str, Any]],
    question_stage_map: dict[str, list[str]],
    question_flow_map: dict[str, list[str]],
    stage_index: dict[str, int],
) -> dict[str, Any]:
    labels = positive_label_keys(result)
    suppression_labels = suppression_label_keys(result)
    found_types = detail_types(result)
    flow_scores = {flow: 0.0 for flow in FLOW_ORDER}
    flow_evidence: dict[str, list[str]] = {flow: [] for flow in FLOW_ORDER}
    stage_scores: dict[str, float] = {}
    stage_evidence: dict[str, list[str]] = {}

    for label in sorted(labels):
        for flow in SIDE_LABELS:
            if label in SIDE_LABELS[flow]:
                flow_scores[flow] += 2.0
                flow_evidence[flow].append(label)
        for flow in question_flow_map.get(label, []):
            flow_scores[flow] += 1.0
            flow_evidence[flow].append(label)
        for stage_key in question_stage_map.get(label, []):
            flow = stage_key.split(":", 1)[0]
            weight = 2.0 if label in CONCRETE_LABELS else 1.0
            stage_scores[stage_key] = stage_scores.get(stage_key, 0.0) + weight
            stage_evidence.setdefault(stage_key, []).append(label)
            flow_scores[flow] += weight
            flow_evidence[flow].append(label)

    candidate_flows = []
    max_score = max(flow_scores.values()) if flow_scores else 0.0
    for flow in FLOW_ORDER:
        score = flow_scores[flow]
        if score <= 0:
            continue
        confidence = min(0.99, score / max(6.0, max_score + 2.0))
        candidate_flows.append({
            "flow": flow,
            "score": round(score, 3),
            "confidence": round(confidence, 3),
            "evidence_labels": sorted(set(flow_evidence[flow])),
        })
    candidate_flows.sort(key=lambda item: (-item["score"], FLOW_ORDER.index(item["flow"])))

    selected_stages = []
    best_stage_by_flow: dict[str, tuple[str, float]] = {}
    for stage_key, score in stage_scores.items():
        flow, stage = stage_key.split(":", 1)
        current = best_stage_by_flow.get(flow)
        if current is None:
            best_stage_by_flow[flow] = (stage_key, score)
            continue
        current_stage_key, current_score = current
        if score > current_score or (score == current_score and stage_index.get(stage_key, -1) > stage_index.get(current_stage_key, -1)):
            best_stage_by_flow[flow] = (stage_key, score)
    for flow in FLOW_ORDER:
        if flow not in best_stage_by_flow:
            continue
        stage_key, score = best_stage_by_flow[flow]
        _, stage = stage_key.split(":", 1)
        selected_stages.append({
            "flow": flow,
            "stage": stage,
            "score": round(score, 3),
            "confidence": round(min(0.99, score / 5.0), 3),
            "evidence_labels": sorted(set(stage_evidence.get(stage_key, []))),
        })

    pre_flow_labels = sorted(label for label in labels if label in PRE_FLOW_LABELS)
    watch_signals = []
    if pre_flow_labels and not any(stage["confidence"] >= 0.75 for stage in selected_stages):
        watch_signals.append({
            "kind": "pre_flow",
            "title": "Possible early real-estate flow signal",
            "evidence_labels": pre_flow_labels,
            "explanation": "The selected window has early intent evidence but not enough concrete stage evidence to recommend documents.",
        })

    configured_suppression_labels: set[str] = set()
    for workflow in workflows:
        configured_suppression_labels.update(list_field(workflow.get("suppression_labels")))
    if not configured_suppression_labels:
        configured_suppression_labels = set(SUPPRESSION_LABELS)
    suppression_reasons = sorted((labels | suppression_labels) & configured_suppression_labels)
    workflow_recommendations = []
    document_recommendations = []
    if not suppression_reasons:
        for workflow in workflows:
            flow = workflow["flow"]
            stage = workflow["stage"]
            stage_match = next((item for item in selected_stages if item["flow"] == flow and item["stage"] == stage), None)
            trigger = workflow.get("trigger") or {}
            trigger_labels = [label for label in trigger.get("any_labels", []) if label in labels]
            workflow_suppression = sorted(labels & set(list_field(workflow.get("suppression_labels"))))
            required_confidence = float(trigger.get("required_confidence") or 0.75)
            confidence = max([stage_match["confidence"] if stage_match else 0.0, min(0.99, len(trigger_labels) / 2.5)])
            has_flow_side_evidence = bool(labels & SIDE_LABELS.get(flow, set()))
            if workflow_suppression or not has_flow_side_evidence:
                continue
            if not trigger_labels or confidence < required_confidence:
                continue
            missing = workflow_missing_details(workflow, found_types)
            recommendation = {
                "workflow_id": workflow["id"],
                "title": workflow.get("title") or workflow["id"],
                "goal": workflow.get("goal") or "",
                "why": workflow.get("why") or "",
                "flow": flow,
                "stage": stage,
                "mode": workflow.get("mode"),
                "confidence": round(confidence, 3),
                "trigger_labels": sorted(trigger_labels),
                "evidence_labels": sorted(set(trigger_labels + (stage_match.get("evidence_labels") if stage_match else []))),
                "missing_details": missing,
                "recommended_documents": workflow.get("recommended_documents") or [],
                "recommended_action": workflow.get("recommended_action") or "",
                "tool_candidates": workflow.get("tool_candidates") or [],
                "presentation_policy": workflow.get("presentation_policy") or "Show recommendation only; do not execute tools automatically.",
                "execution_notice": "Recommend-only: no tools, signing requests, payments, or messages were executed.",
                "status": "ready" if not missing else "needs_more_detail",
            }
            workflow_recommendations.append(recommendation)
            for doc in recommendation["recommended_documents"]:
                document_recommendations.append({
                    "document_key": doc,
                    "workflow_id": workflow["id"],
                    "goal": recommendation["goal"],
                    "flow": flow,
                    "stage": stage,
                    "confidence": recommendation["confidence"],
                    "status": recommendation["status"],
                })

    selected_flow = candidate_flows[0]["flow"] if candidate_flows else ""
    selected_stage = next((stage["stage"] for stage in selected_stages if stage["flow"] == selected_flow), "")
    previous_signature = ""
    if previous:
        previous_signature = f"{previous.get('selected_flow')}:{previous.get('selected_stage')}"
    signature = f"{selected_flow}:{selected_stage}"
    changed = previous is not None and signature != previous_signature
    conflicts = []
    if len(candidate_flows) > 1 and candidate_flows[1]["score"] >= candidate_flows[0]["score"] * 0.8:
        conflicts.append("Multiple flows have similar evidence in this window.")
    if len(selected_stages) > 1:
        conflicts.append("More than one active flow stage is present.")

    return {
        "window_index": result.get("window_index"),
        "row_index": result.get("row_index"),
        "event_id": result.get("event_id"),
        "kind": result.get("kind") or "",
        "context_event_ids": result.get("context_event_ids") or result.get("message_ids") or [],
        "conversation_key": result.get("conversation_key") or "",
        "partner_role": result.get("partner_role") or "",
        "contact_handle": result.get("contact_handle") or result.get("cohort_handle") or "",
        "from_handle": result.get("from_handle") or "",
        "to_handle": result.get("to_handle") or "",
        "subject": result.get("subject") or "",
        "occurred_at": result.get("occurred_at") or "",
        "message_count": result.get("message_count") or len(result.get("context_event_ids") or []),
        "selected_flow": selected_flow,
        "selected_stage": selected_stage,
        "candidate_flows": candidate_flows,
        "selected_stages": selected_stages,
        "positive_labels": sorted(labels),
        "details_found": result.get("details_found") or [],
        "watch_signals": watch_signals,
        "suppression_reasons": suppression_reasons,
        "workflow_recommendations": workflow_recommendations,
        "document_recommendations": document_recommendations,
        "conflicts": conflicts,
        "changed_from_previous_window": changed,
        "change_summary": "Flow or stage changed with added context." if changed else "No flow/stage change from prior window.",
    }


def load_extraction_artifact(run_id_or_path: str) -> dict[str, Any]:
    value = run_id_or_path.strip()
    if not value:
        raise FlowRecognitionError("EXTRACTION_RUN_ID is required when no live extraction should be run")
    path = Path(value)
    if not path.exists():
        path = EXTRACTION_DIR / f"{value.removesuffix('.json')}.json"
    if not path.exists():
        raise FlowRecognitionError(f"extraction artifact not found: {run_id_or_path}")
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict) or not isinstance(data.get("results"), list):
        raise FlowRecognitionError(f"invalid extraction artifact: {path}")
    data["_artifact_path"] = str(path)
    return data


def run_extraction_if_needed() -> dict[str, Any]:
    import importlib.util

    spec = importlib.util.spec_from_file_location("extraction_runner", EXTRACTION_RUNNER)
    if spec is None or spec.loader is None:
        raise FlowRecognitionError(f"could not load extraction runner at {EXTRACTION_RUNNER}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    try:
        return module.run_extraction()
    except Exception as exc:  # noqa: BLE001
        raise FlowRecognitionError(f"extraction failed before flow recognition: {exc}") from exc


def result_sort_key(item: dict[str, Any]) -> tuple[int, str]:
    if item.get("window_index") is not None:
        return int(item.get("window_index") or 0), str(item.get("event_id") or "")
    return 9999, str(item.get("occurred_at") or item.get("event_id") or "")


def contact_handle_for_result(result: dict[str, Any], realtor_user_id: str = "") -> str:
    from_handle = str(result.get("from_handle") or "").strip()
    to_handle = str(result.get("to_handle") or "").strip()
    agent_hints = [str(realtor_user_id or "").strip().lower()]
    for raw in (getenv("DUNCAN_HANDLES"), getenv("DUNCAN_FILTER"), getenv("AGENT_HANDLES")):
        agent_hints.extend(item.strip().lower() for item in raw.split(",") if item.strip())
    handles = [from_handle, to_handle]
    non_agent = [
        handle
        for handle in handles
        if handle and not any(hint and hint in handle.lower() for hint in agent_hints)
    ]
    if non_agent:
        return non_agent[0]
    return from_handle or to_handle


def prepared_results_for_recognition(extraction: dict[str, Any], requested_window_size: int) -> list[dict[str, Any]]:
    mode = str(extraction.get("mode") or "").strip()
    realtor_user_id = str(extraction.get("realtor_user_id") or "")
    results = [item for item in extraction.get("results", []) if isinstance(item, dict)]
    results.sort(key=result_sort_key)
    prepared: list[dict[str, Any]] = []
    for index, result in enumerate(results, start=1):
        item = dict(result)
        if item.get("window_index") is not None:
            window_index = int(item.get("window_index") or 0)
            if window_index < 1 or window_index > requested_window_size:
                continue
        elif mode == "window":
            continue
        item.setdefault("row_index", index)
        item.setdefault("contact_handle", contact_handle_for_result(item, realtor_user_id))
        prepared.append(item)
    return prepared


def normalize_template(item: dict[str, Any]) -> dict[str, Any]:
    name = str(item.get("name") or item.get("title") or item.get("external_id") or item.get("id") or "")
    external_id = str(item.get("external_id") or "")
    key_source = external_id or name
    key = re.sub(r"[^a-z0-9]+", "_", key_source.lower()).strip("_")
    return {
        "id": item.get("id"),
        "key": key,
        "name": name,
        "external_id": external_id,
        "documents": item.get("documents") if isinstance(item.get("documents"), list) else [],
        "submitters": item.get("submitters") if isinstance(item.get("submitters"), list) else [],
        "metadata": item.get("metadata") if isinstance(item.get("metadata"), dict) else {},
    }


def fetch_closingthreads_templates() -> dict[str, Any]:
    token = getenv("CLOSINGTHREADS_SIGN_TOKEN")
    base_url = getenv("CLOSINGTHREADS_SIGN_BASE_URL", DEFAULT_SIGN_BASE_URL).rstrip("/")
    started = time.monotonic()
    if not token:
        return {
            "status": "unavailable",
            "source": "not_configured",
            "base_url": base_url,
            "templates": [],
            "duration_ms": int((time.monotonic() - started) * 1000),
            "message": "CLOSINGTHREADS_SIGN_TOKEN is not configured.",
        }
    req = urllib.request.Request(
        f"{base_url}/api/templates",
        method="GET",
        headers={"Accept": "application/json", "X-Auth-Token": token},
    )
    try:
        with urllib.request.urlopen(req, timeout=float(getenv("CLOSINGTHREADS_SIGN_TIMEOUT", "20"))) as resp:
            raw = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        status = "auth_failed" if exc.code in {401, 403} else "error"
        return {
            "status": status,
            "source": "live_api",
            "base_url": base_url,
            "templates": [],
            "duration_ms": int((time.monotonic() - started) * 1000),
            "http_status": exc.code,
            "message": "ClosingThreads Sign template fetch failed.",
        }
    except Exception as exc:  # noqa: BLE001
        return {
            "status": "error",
            "source": "live_api",
            "base_url": base_url,
            "templates": [],
            "duration_ms": int((time.monotonic() - started) * 1000),
            "message": str(exc),
        }
    templates = raw.get("templates") if isinstance(raw, dict) else raw
    if not isinstance(templates, list):
        templates = []
    return {
        "status": "ok",
        "source": "live_api",
        "base_url": base_url,
        "templates": [normalize_template(item) for item in templates if isinstance(item, dict)],
        "duration_ms": int((time.monotonic() - started) * 1000),
    }


def run_flow_recognition() -> dict[str, Any]:
    started_monotonic = time.monotonic()
    started_at = datetime.now(timezone.utc)
    config_path = Path(getenv("WORKFLOW_CONFIG", str(DEFAULT_WORKFLOW_CONFIG)))
    config_started = time.monotonic()
    config, workflows, question_stage_map, question_flow_map, stage_index = load_workflow_config(config_path)
    config_duration_ms = int((time.monotonic() - config_started) * 1000)

    extraction_run_id = getenv("EXTRACTION_RUN_ID")
    extraction_started = time.monotonic()
    extraction = load_extraction_artifact(extraction_run_id) if extraction_run_id else run_extraction_if_needed()
    extraction_duration_ms = int((time.monotonic() - extraction_started) * 1000)

    requested_window_size = positive_int("WINDOW_SIZE", int(extraction.get("window_size") or 10))
    source = getenv("SOURCE", str(extraction.get("source") or "local"))
    run_id = f"flow-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:8]}"
    recognition_started = time.monotonic()
    rows = []
    previous: dict[str, Any] | None = None
    results = prepared_results_for_recognition(extraction, requested_window_size)
    for result in results:
        row = recognize_result(result, previous, workflows, question_stage_map, question_flow_map, stage_index)
        rows.append(row)
        previous = row if result.get("window_index") is not None else None
    recognition_duration_ms = int((time.monotonic() - recognition_started) * 1000)
    template_catalog = fetch_closingthreads_templates()

    document_keys = {template.get("key") for template in template_catalog.get("templates", []) if isinstance(template, dict)}
    if document_keys:
        for row in rows:
            for rec in row.get("document_recommendations", []):
                key = str(rec.get("document_key") or "")
                rec["template_matched"] = key in document_keys
    finished_at = datetime.now(timezone.utc)
    all_recommendations = [rec for row in rows for rec in row.get("workflow_recommendations", [])]
    artifact = {
        "run_id": run_id,
        "created_at": started_at.isoformat(),
        "started_at": started_at.isoformat(),
        "finished_at": finished_at.isoformat(),
        "duration_ms": int((time.monotonic() - started_monotonic) * 1000),
        "timings": {
            "config_load_ms": config_duration_ms,
            "extraction_ms": extraction_duration_ms,
            "recognition_ms": recognition_duration_ms,
            "template_fetch_ms": template_catalog.get("duration_ms", 0),
        },
        "source": source,
        "cohort_handle": extraction.get("cohort_handle") or getenv("COHORT_HANDLE"),
        "origin_event_id": extraction.get("origin_event_id") or getenv("ORIGIN_EVENT_ID"),
        "mode": extraction.get("mode") or getenv("EXTRACTION_MODE"),
        "window_size": requested_window_size,
        "extraction_run_id": extraction.get("run_id", extraction_run_id),
        "extraction_artifact_path": extraction.get("_artifact_path") or extraction.get("artifact_path") or "",
        "extraction_source_freshness": extraction.get("source_freshness") if isinstance(extraction.get("source_freshness"), dict) else {},
        "workflow_config": {
            "path": str(config_path),
            "workflow_set": config.get("workflow_set"),
            "workflow_count": len(workflows),
        },
        "template_catalog": template_catalog,
        "results": rows,
        "summary": {
            "window_count": len(rows),
            "row_count": len(rows),
            "workflow_recommendation_count": len(all_recommendations),
            "document_recommendation_count": sum(len(row.get("document_recommendations", [])) for row in rows),
            "watch_signal_count": sum(len(row.get("watch_signals", [])) for row in rows),
            "conflict_count": sum(1 for row in rows if row.get("conflicts")),
        },
        "artifact_path": "",
    }
    ARTIFACT_DIR.mkdir(parents=True, exist_ok=True)
    artifact_path = ARTIFACT_DIR / f"{run_id}.json"
    artifact["artifact_path"] = str(artifact_path)
    artifact_path.write_text(json.dumps(artifact, indent=2), encoding="utf-8")
    return artifact


def print_summary(artifact: dict[str, Any]) -> None:
    print(f"run_id: {artifact['run_id']}")
    print(f"artifact: {artifact['artifact_path']}")
    print(f"source: {artifact.get('source')}")
    print(f"extraction: {artifact.get('extraction_run_id')}")
    print("")
    print("window | flow | stage | workflows | watch | conflicts")
    print("-------|------|-------|-----------|-------|----------")
    for row in artifact.get("results", []):
        print(
            f"+{row.get('window_index')} | {row.get('selected_flow') or '-'} | "
            f"{row.get('selected_stage') or '-'} | {len(row.get('workflow_recommendations') or [])} | "
            f"{len(row.get('watch_signals') or [])} | {len(row.get('conflicts') or [])}"
        )


def main() -> int:
    parser = argparse.ArgumentParser(description="Run flow recognition over an extraction artifact")
    parser.add_argument("--json", action="store_true", help="print only the JSON artifact")
    args = parser.parse_args()
    try:
        artifact = run_flow_recognition()
    except FlowRecognitionError as exc:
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
