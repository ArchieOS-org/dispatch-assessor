import importlib.util
import json
import os
import re
import tempfile
import unittest
from pathlib import Path


RUNNER = Path(__file__).resolve().parent / "run.py"
spec = importlib.util.spec_from_file_location("flow_runner", RUNNER)
flow_runner = importlib.util.module_from_spec(spec)
assert spec.loader is not None
spec.loader.exec_module(flow_runner)


class FlowRecognitionTests(unittest.TestCase):
    def setUp(self):
        (
            self.config,
            self.workflows,
            self.question_stage_map,
            self.question_flow_map,
            self.stage_index,
        ) = flow_runner.load_workflow_config(flow_runner.DEFAULT_WORKFLOW_CONFIG)

    def recognize(self, labels, details=None):
        result = {
            "window_index": 1,
            "event_id": "evt-1",
            "context_event_ids": ["evt-1"],
            "features": {label: True for label in labels},
            "labels": {label: label for label in labels},
            "details_found": details or [],
        }
        return flow_runner.recognize_result(
            result,
            None,
            self.workflows,
            self.question_stage_map,
            self.question_flow_map,
            self.stage_index,
        )

    def recognize_raw(self, label_values, features=None, details=None):
        result = {
            "window_index": 1,
            "event_id": "evt-1",
            "context_event_ids": ["evt-1"],
            "features": features or {},
            "labels": label_values,
            "details_found": details or [],
        }
        return flow_runner.recognize_result(
            result,
            None,
            self.workflows,
            self.question_stage_map,
            self.question_flow_map,
            self.stage_index,
        )

    def test_workflows_inherit_top_level_suppression_labels(self):
        self.assertIn("not_deal", self.config["suppression_labels"])
        self.assertTrue(all("not_deal" in item["suppression_labels"] for item in self.workflows))

    def test_workflow_trigger_labels_exist_in_question_set(self):
        question_text = flow_runner.QUESTION_SET.read_text(encoding="utf-8")
        question_names = set(re.findall(r"^- name: ([A-Za-z0-9_]+)", question_text, flags=re.MULTILINE))
        answer_labels = set()
        for raw in question_text.splitlines():
            stripped = raw.strip()
            if stripped.startswith("'yes':") or stripped.startswith("yes:") or stripped.startswith("'no':") or stripped.startswith("no:"):
                answer_labels.add(stripped.split(":", 1)[1].strip().replace(" ", "_"))
        known_labels = question_names | answer_labels
        missing = [
            (workflow["id"], label)
            for workflow in self.workflows
            for label in workflow["trigger"]["any_labels"]
            if label not in known_labels
        ]
        self.assertEqual(missing, [])

    def test_every_configured_workflow_is_reachable_and_recommend_only(self):
        detail_types = [
            {"type": "PERSON_NAME"},
            {"type": "PROPERTY_ADDRESS"},
            {"type": "MONEY_AMOUNT"},
            {"type": "DATE"},
            {"type": "EMAIL"},
            {"type": "PHONE"},
        ]
        failures = []
        for workflow in self.workflows:
            row = self.recognize(workflow["trigger"]["any_labels"], detail_types)
            rec = next((item for item in row["workflow_recommendations"] if item["workflow_id"] == workflow["id"]), None)
            if rec is None:
                failures.append((workflow["id"], "not recommended", row["workflow_recommendations"]))
                continue
            if rec["mode"] != "recommend_only":
                failures.append((workflow["id"], "wrong mode", rec["mode"]))
            if rec["status"] != "ready" or rec["missing_details"]:
                failures.append((workflow["id"], "not ready", rec["missing_details"]))
            if not rec["goal"] or not rec["presentation_policy"] or not rec["execution_notice"]:
                failures.append((workflow["id"], "missing metadata", rec))
        self.assertEqual(failures, [])

    def test_single_sell_flow_recommends_listing_workflow_when_evidence_is_concrete(self):
        row = self.recognize(
            ["selling_side", "representation_paperwork", "listing_agreement_sent"],
            [{"type": "PERSON_NAME"}, {"type": "MLS_NUMBER"}],
        )
        self.assertEqual(row["selected_flow"], "sell")
        self.assertEqual(row["selected_stage"], "paperwork_signed")
        rec = next(item for item in row["workflow_recommendations"] if item["workflow_id"] == "seller_listing_agreement_needed")
        self.assertEqual(rec["goal"], "present_seller_listing_package")
        self.assertIn("closingthreads_sign.prepare_submission", rec["tool_candidates"])
        self.assertIn("Recommend-only", rec["execution_notice"])

    def test_buyer_representation_package_recommendation(self):
        row = self.recognize(
            ["buying_side", "client_search", "property_interest_expressed", "showing_requested_signal"],
            [{"type": "PERSON_NAME"}],
        )
        recs = {item["workflow_id"]: item for item in row["workflow_recommendations"]}
        self.assertIn("buyer_representation_needed", recs)
        self.assertEqual(recs["buyer_representation_needed"]["goal"], "present_buyer_representation_package")
        self.assertEqual(recs["buyer_representation_needed"]["status"], "ready")

    def test_lease_out_package_recommendation(self):
        row = self.recognize(
            ["leasing_out_side", "representation_paperwork", "lease_agreement_form"],
            [{"type": "PERSON_NAME"}, {"type": "PROPERTY_ADDRESS"}],
        )
        recs = {item["workflow_id"]: item for item in row["workflow_recommendations"]}
        self.assertIn("lease_out_landlord_package_needed", recs)
        self.assertEqual(recs["lease_out_landlord_package_needed"]["flow"], "lease_out")

    def test_lease_in_package_recommendation(self):
        row = self.recognize(
            ["leasing_in_side", "application_pending", "lease_agreement_form"],
            [{"type": "PERSON_NAME"}, {"type": "PROPERTY_ADDRESS"}],
        )
        recs = {item["workflow_id"]: item for item in row["workflow_recommendations"]}
        self.assertIn("lease_in_tenant_package_needed", recs)
        self.assertEqual(recs["lease_in_tenant_package_needed"]["goal"], "present_listing_or_lease_package")

    def test_missing_signature_blocker_followup_recommendation(self):
        row = self.recognize(
            ["buying_side", "transaction_paperwork", "signature_missing", "missing_signature_blocker"],
            [{"type": "PERSON_NAME"}],
        )
        recs = {item["workflow_id"]: item for item in row["workflow_recommendations"]}
        self.assertIn("missing_signature_blocker_followup", recs)
        self.assertEqual(recs["missing_signature_blocker_followup"]["tool_candidates"], ["human_review"])

    def test_pref_flow_watch_signal_does_not_recommend_documents(self):
        row = self.recognize(["client_search", "budget_or_price_range"])
        self.assertGreaterEqual(len(row["watch_signals"]), 1)
        self.assertEqual(row["workflow_recommendations"], [])
        self.assertEqual(row["document_recommendations"], [])

    def test_marketing_or_personal_labels_suppress_recommendations(self):
        row = self.recognize(
            ["buying_side", "offer_stage", "offer_sent_for_signature", "marketing_email"],
            [{"type": "PERSON_NAME"}, {"type": "PROPERTY_ADDRESS"}],
        )
        self.assertIn("marketing_email", row["suppression_reasons"])
        self.assertEqual(row["workflow_recommendations"], [])
        self.assertEqual(row["document_recommendations"], [])

    def test_no_deal_label_suppresses_recommendations(self):
        row = self.recognize_raw(
            {
                "deal_relevance": "not deal",
                "buying_side": "buying_side",
                "offer_stage": "offer_stage",
                "offer_sent_for_signature": "offer_sent_for_signature",
            },
            {"buying_side": True, "offer_stage": True, "offer_sent_for_signature": True},
            [{"type": "PERSON_NAME"}, {"type": "PROPERTY_ADDRESS"}],
        )
        self.assertIn("not_deal", row["suppression_reasons"])
        self.assertNotIn("not deal", row["positive_labels"])
        self.assertEqual(row["workflow_recommendations"], [])

    def test_negative_suppression_label_does_not_suppress(self):
        row = self.recognize_raw(
            {
                "marketing_email": "not_marketing_email",
                "admin_email": "not_admin_email",
                "personal_non_deal_message": "not_personal_non_deal_message",
                "selling_side": "selling_side",
                "representation_paperwork": "representation_paperwork",
                "listing_agreement_sent": "listing_agreement_sent",
            },
            details=[{"type": "PERSON_NAME"}, {"type": "MLS_NUMBER"}],
        )
        self.assertEqual(row["suppression_reasons"], [])
        self.assertTrue(row["workflow_recommendations"])

    def test_simultaneous_sell_and_buy_keeps_multiple_stages(self):
        row = self.recognize(
            ["selling_side", "listing_agreement_sent", "buying_side", "offer_sent_for_signature", "offer_stage"],
            [{"type": "PERSON_NAME"}, {"type": "MLS_NUMBER"}],
        )
        flows = {item["flow"] for item in row["candidate_flows"]}
        self.assertIn("sell", flows)
        self.assertIn("buy", flows)
        self.assertGreaterEqual(len(row["selected_stages"]), 2)
        self.assertTrue(row["conflicts"])

    def test_workflow_config_rejects_side_effect_mode(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "bad.yaml"
            path.write_text(
                """spec_version: 1
workflow_set: bad
workflows:
- id: bad_side_effect
  title: Bad
  flow: buy
  stage: offer_submitted
  mode: create_submission
  trigger:
    any_labels:
    - offer_stage
    required_confidence: 0.8
""",
                encoding="utf-8",
            )
            with self.assertRaises(flow_runner.FlowRecognitionError):
                flow_runner.load_workflow_config(path)

    def test_artifact_run_from_existing_extraction_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            artifact = Path(tmp) / "extract-test.json"
            artifact.write_text(
                json.dumps(
                    {
                        "run_id": "extract-test",
                        "source": "local",
                        "cohort_handle": "client@example.com",
                        "origin_event_id": "evt-1",
                        "window_size": 2,
                        "source_freshness": {
                            "live_source": True,
                            "fetched_event_count": 1,
                            "latest_event_id": "evt-1",
                            "latest_event_at": "2026-06-28T22:00:00Z",
                            "checked_at": "2026-06-28T22:00:01Z",
                        },
                        "results": [
                            {
                                "window_index": 1,
                                "event_id": "evt-1",
                                "context_event_ids": ["evt-1"],
                                "features": {"offer_stage": True, "offer_sent_for_signature": True, "buying_side": True},
                                "labels": {
                                    "offer_stage": "offer_stage",
                                    "offer_sent_for_signature": "offer_sent_for_signature",
                                    "buying_side": "buying_side",
                                },
                                "details_found": [{"type": "PERSON_NAME"}, {"type": "MLS_NUMBER"}],
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )
            old_env = os.environ.copy()
            try:
                os.environ["EXTRACTION_RUN_ID"] = str(artifact)
                os.environ["WINDOW_SIZE"] = "2"
                os.environ.pop("CLOSINGTHREADS_SIGN_TOKEN", None)
                out = flow_runner.run_flow_recognition()
            finally:
                os.environ.clear()
                os.environ.update(old_env)
            artifact_path = Path(out.get("artifact_path") or "")
            if artifact_path.exists():
                artifact_path.unlink()
            self.assertEqual(out["summary"]["window_count"], 1)
            self.assertEqual(out["template_catalog"]["status"], "unavailable")
            self.assertEqual(out["extraction_source_freshness"]["latest_event_id"], "evt-1")
            self.assertTrue(out["results"][0]["workflow_recommendations"])

    def test_batch_extraction_rows_are_recognized_with_contact_handles(self):
        with tempfile.TemporaryDirectory() as tmp:
            artifact = Path(tmp) / "extract-batch.json"
            artifact.write_text(
                json.dumps(
                    {
                        "run_id": "extract-batch",
                        "source": "supabase",
                        "mode": "batch",
                        "realtor_user_id": "realtor-1",
                        "source_freshness": {"live_source": True, "fetched_event_count": 1},
                        "results": [
                            {
                                "event_id": "evt-1",
                                "occurred_at": "2026-06-28T22:00:00Z",
                                "context_event_ids": ["evt-1"],
                                "from_handle": "duncan@example.com",
                                "to_handle": "client@example.com",
                                "features": {
                                    "selling_side": True,
                                    "representation_paperwork": True,
                                    "listing_agreement_sent": True,
                                },
                                "labels": {
                                    "selling_side": "selling_side",
                                    "representation_paperwork": "representation_paperwork",
                                    "listing_agreement_sent": "listing_agreement_sent",
                                },
                                "details_found": [{"type": "PERSON_NAME"}, {"type": "MLS_NUMBER"}],
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )
            old_env = os.environ.copy()
            try:
                os.environ["EXTRACTION_RUN_ID"] = str(artifact)
                os.environ["DUNCAN_HANDLES"] = "duncan@example.com"
                os.environ.pop("CLOSINGTHREADS_SIGN_TOKEN", None)
                out = flow_runner.run_flow_recognition()
            finally:
                os.environ.clear()
                os.environ.update(old_env)
            artifact_path = Path(out.get("artifact_path") or "")
            if artifact_path.exists():
                artifact_path.unlink()

            self.assertEqual(out["mode"], "batch")
            self.assertEqual(out["summary"]["row_count"], 1)
            self.assertEqual(out["results"][0]["contact_handle"], "client@example.com")
            self.assertEqual(out["results"][0]["selected_flow"], "sell")
            self.assertTrue(out["results"][0]["workflow_recommendations"])


if __name__ == "__main__":
    unittest.main()
