import importlib.util
import os
import tempfile
import unittest
from pathlib import Path


RUNNER = Path(__file__).resolve().parent / "run.py"
spec = importlib.util.spec_from_file_location("extraction_runner", RUNNER)
extraction_runner = importlib.util.module_from_spec(spec)
assert spec.loader is not None
spec.loader.exec_module(extraction_runner)


class ExtractionRunTests(unittest.TestCase):
    def test_regex_details_extracts_conservative_property_address(self):
        details = extraction_runner.regex_details({
            "subject": "Lawyer file for 12 King Street",
            "body": "Please use 12 King Street, Unit 804 for the closing package.",
        })
        addresses = [item for item in details if item["type"] == "PROPERTY_ADDRESS"]
        self.assertTrue(addresses)
        self.assertIn("12 KING STREET", {item["normalized"] for item in addresses})

    def test_memory_extraction_is_skipped_when_memory_gate_is_false(self):
        old_call_agent = extraction_runner.call_agent
        calls = []
        try:
            def fake_call_agent(_url, payload, _timeout_ms, _questions=None):
                calls.append(payload)
                return {
                    "output": {"output": {
                        "booleans": {"memory_pets": False},
                        "labels": {"memory_pets": "not memory pets"},
                        "counts": {"questions": 1},
                    }}
                }

            extraction_runner.call_agent = fake_call_agent
            event = {
                "event_id": "evt-no-memory",
                "kind": "email",
                "occurred_at": "2026-07-08T12:00:00Z",
                "from_handle": "client@example.com",
                "to_handle": "agent@example.com",
                "subject": "Showing",
                "body": "Can we see the condo tomorrow?",
            }
            result = extraction_runner.build_message_result(
                event,
                [event],
                "message",
                "http://orchestrator.test",
                120000,
                [{
                    "id": "memory_pets",
                    "feature": "memory_pets",
                    "question": "Pets?",
                    "negative": "not memory pets",
                    "positive": "memory pets",
                }],
            )
        finally:
            extraction_runner.call_agent = old_call_agent

        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0]["kind"], "email")
        self.assertEqual(result["memory_gates"], [])
        self.assertEqual(result["memory_candidates"], [])
        self.assertEqual(result["memory_store"]["status"], "skipped")

    def test_positive_memory_gate_runs_secondary_extraction_and_stores_candidate(self):
        old_env = os.environ.copy()
        old_call_agent = extraction_runner.call_agent
        calls = []
        temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(temp_dir.cleanup)
        store_path = Path(temp_dir.name) / "memory-candidates.jsonl"
        try:
            os.environ["MEMORY_STORE_PATH"] = str(store_path)

            def fake_call_agent(_url, payload, _timeout_ms, _questions=None):
                calls.append(payload)
                if payload["kind"] == "memory_extraction":
                    return {
                        "output": {"output": {
                            "candidates": [{
                                "category": "pets",
                                "value": "Client has a golden retriever.",
                                "evidence": "our golden retriever needs a yard",
                                "confidence": 0.91,
                                "sensitivity": "normal",
                            }]
                        }}
                    }
                return {
                    "output": {"output": {
                        "booleans": {"memory_pets": True},
                        "labels": {"memory_pets": "memory pets"},
                        "counts": {"questions": 1},
                    }}
                }

            extraction_runner.call_agent = fake_call_agent
            event = {
                "event_id": "evt-pet",
                "kind": "email",
                "occurred_at": "2026-07-08T12:00:00Z",
                "from_handle": "client@example.com",
                "to_handle": "agent@example.com",
                "subject": "Yard question",
                "body": "Our golden retriever needs a yard, so townhomes may be tough.",
            }
            result = extraction_runner.build_message_result(
                event,
                [event],
                "message",
                "http://orchestrator.test",
                120000,
                [{
                    "id": "memory_pets",
                    "feature": "memory_pets",
                    "question": "Pets?",
                    "negative": "not memory pets",
                    "positive": "memory pets",
                }],
            )
        finally:
            extraction_runner.call_agent = old_call_agent
            os.environ.clear()
            os.environ.update(old_env)

        self.assertEqual([call["kind"] for call in calls], ["email", "memory_extraction"])
        self.assertEqual(calls[1]["categories"][0]["category"], "pets")
        self.assertEqual(len(result["memory_candidates"]), 1)
        self.assertEqual(result["memory_candidates"][0]["category"], "pets")
        self.assertEqual(result["memory_store"]["status"], "stored")
        self.assertEqual(result["memory_store"]["stored_count"], 1)
        stored = store_path.read_text(encoding="utf-8").strip().splitlines()
        self.assertEqual(len(stored), 1)
        self.assertIn("golden retriever", stored[0])

    def test_supabase_fetch_limit_honors_explicit_smaller_value(self):
        old_env = os.environ.copy()
        old_fetch = extraction_runner.supabase_fetch
        try:
            os.environ.clear()
            os.environ.update({
                "SOURCE": "supabase",
                "REALTOR_USER_ID": "realtor-1",
                "SUPABASE_URL": "https://example.supabase.co",
                "SUPABASE_SERVICE_KEY": "service-key",
                "SUPABASE_FETCH_LIMIT": "50",
            })
            calls = []

            def fake_fetch(_table, params):
                calls.append(params)
                return []

            extraction_runner.supabase_fetch = fake_fetch
            extraction_runner.fetch_supabase_email_events(1000)
        finally:
            os.environ.clear()
            os.environ.update(old_env)
            extraction_runner.supabase_fetch = old_fetch

        self.assertEqual(calls[0]["limit"], "50")

    def test_supabase_fetch_can_select_explicit_event_ids(self):
        old_env = os.environ.copy()
        old_fetch = extraction_runner.supabase_fetch
        try:
            os.environ.clear()
            os.environ.update({
                "SOURCE": "supabase",
                "REALTOR_USER_ID": "realtor-1",
                "SUPABASE_URL": "https://example.supabase.co",
                "SUPABASE_SERVICE_KEY": "service-key",
                "SUPABASE_FETCH_LIMIT": "1",
                "SUPABASE_EVENT_IDS": "gmail-1,173676af-6da1-4f37-bab7-9674d29d4600",
            })
            calls = []

            def fake_fetch(_table, params):
                calls.append(params)
                return []

            extraction_runner.supabase_fetch = fake_fetch
            extraction_runner.fetch_supabase_email_events(1)
        finally:
            os.environ.clear()
            os.environ.update(old_env)
            extraction_runner.supabase_fetch = old_fetch

        self.assertEqual(calls[0]["limit"], "2")
        self.assertEqual(
            calls[0]["or"],
            "(id.in.(173676af-6da1-4f37-bab7-9674d29d4600),gmail_message_id.in.(gmail-1))",
        )

    def test_supabase_batch_artifact_records_live_source_freshness(self):
        old_env = os.environ.copy()
        old_fetch_events = extraction_runner.fetch_supabase_email_events
        old_fetch_questions = extraction_runner.fetch_questions
        old_call_agent = extraction_runner.call_agent
        try:
            os.environ.clear()
            os.environ.update({
                "SOURCE": "supabase",
                "EXTRACTION_MODE": "batch",
                "REALTOR_USER_ID": "realtor-1",
                "SUPABASE_URL": "https://example.supabase.co",
                "SUPABASE_SERVICE_KEY": "service-key",
                "EXTRACTION_LIMIT": "1",
            })
            extraction_runner.fetch_supabase_email_events = lambda _limit: [{
                "event_id": "evt-latest",
                "kind": "email",
                "occurred_at": "2026-06-28T22:00:00Z",
                "from_handle": "client@example.com",
                "to_handle": "agent@example.com",
                "subject": "Offer update",
                "body": "Please review the offer.",
                "raw": {"source_system": "supabase"},
            }]
            extraction_runner.fetch_questions = lambda _url: [{
                "id": "offer_stage",
                "feature": "offer_stage",
                "question": "Offer?",
                "negative": "not_offer",
                "positive": "offer_stage",
            }]
            extraction_runner.call_agent = lambda *_args, **_kwargs: {
                "output": {"output": {
                    "booleans": {"offer_stage": True},
                    "labels": {"offer_stage": "offer_stage"},
                    "counts": {},
                }}
            }

            artifact = extraction_runner.run_extraction()
        finally:
            os.environ.clear()
            os.environ.update(old_env)
            extraction_runner.fetch_supabase_email_events = old_fetch_events
            extraction_runner.fetch_questions = old_fetch_questions
            extraction_runner.call_agent = old_call_agent
            artifact_path = Path(locals().get("artifact", {}).get("artifact_path", ""))
            if artifact_path.exists():
                artifact_path.unlink()

        freshness = artifact["source_freshness"]
        self.assertTrue(freshness["live_source"])
        self.assertEqual(freshness["source_table"], "email_cache")
        self.assertEqual(freshness["fetched_event_count"], 1)
        self.assertEqual(freshness["latest_event_id"], "evt-latest")
        self.assertEqual(freshness["latest_event_at"], "2026-06-28T22:00:00Z")
        self.assertEqual(artifact["results"][0]["event_id"], "evt-latest")
        self.assertEqual(artifact["results"][0]["from_handle"], "client@example.com")
        self.assertEqual(artifact["results"][0]["to_handle"], "agent@example.com")


if __name__ == "__main__":
    unittest.main()
