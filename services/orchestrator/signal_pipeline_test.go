package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPlanSignalDriftFallsBackToNPlusOne(t *testing.T) {
	policy := defaultSignalPolicy()
	messages := []map[string]interface{}{
		signalTestMessage("evt-0", "email", "matter-a", "2026-07-17T10:00:00Z", nil, "buy"),
		signalTestMessage("evt-1", "sms", "matter-a", "2026-07-17T10:01:00Z", nil, "buy"),
		signalTestMessage("evt-2", "placeholder", "matter-a", "2026-07-17T10:02:00Z", nil, "buy"),
		signalTestMessage("evt-3", "email", "matter-a", "2026-07-17T10:03:00Z", []string{"buying_side", "offer_stage"}, "buy"),
		signalTestMessage("evt-4", "sms", "matter-a", "2026-07-17T10:04:00Z", nil, "buy"),
		signalTestMessage("evt-5", "placeholder", "matter-a", "2026-07-17T10:05:00Z", nil, "buy"),
		signalTestMessage("evt-6", "email", "matter-a", "2026-07-17T10:06:00Z", nil, "buy"),
	}

	plans, summary, err := planSignalDrift(messages, "evt-3", policy)
	if err != nil {
		t.Fatalf("planSignalDrift() error = %v", err)
	}
	if len(plans) != 1 || intFrom(plans[0]["applied_radius"]) != 1 {
		t.Fatalf("plans = %#v, want one N+1 plan", plans)
	}
	selected := mapSlice(plans[0]["selected_messages"])
	if got := signalEventIDs(selected); strings.Join(got, ",") != "evt-2,evt-3,evt-4" {
		t.Fatalf("selected IDs = %v, want N+1 context", got)
	}
	radiusCounts, ok := summary["applied_radius_counts"].(map[string]int)
	if !ok || radiusCounts["n_plus_1"] != 1 {
		t.Fatalf("summary = %#v, want one N+1 plan", summary)
	}
}

func TestPlanSignalDriftExpandsAcrossEmailSMSAndPlaceholder(t *testing.T) {
	policy := defaultSignalPolicy()
	messages := []map[string]interface{}{
		signalTestMessage("evt-0", "placeholder", "matter-a", "2026-07-17T10:00:00Z", nil, "buy"),
		signalTestMessage("evt-1", "email", "matter-a", "2026-07-17T10:01:00Z", nil, "buy"),
		signalTestMessage("evt-2", "sms", "matter-a", "2026-07-17T10:02:00Z", nil, "buy"),
		signalTestMessage("evt-3", "email", "matter-a", "2026-07-17T10:03:00Z", []string{"buying_side", "offer_stage"}, "buy"),
		signalTestMessage("evt-4", "placeholder", "matter-a", "2026-07-17T10:04:00Z", nil, "buy"),
		signalTestMessage("evt-5", "sms", "matter-a", "2026-07-17T10:05:00Z", []string{"condition_deadline_approaching"}, "buy"),
		signalTestMessage("evt-6", "email", "matter-a", "2026-07-17T10:06:00Z", nil, "buy"),
	}

	plans, summary, err := planSignalDrift(messages, "evt-3", policy)
	if err != nil {
		t.Fatalf("planSignalDrift() error = %v", err)
	}
	if len(plans) != 1 || intFrom(plans[0]["applied_radius"]) != 3 {
		t.Fatalf("plans = %#v, want one N+3 plan", plans)
	}
	if got := stringSlice(plans[0]["outer_signal_event_ids"]); len(got) != 1 || got[0] != "evt-5" {
		t.Fatalf("outer signal IDs = %v, want evt-5", got)
	}
	if len(mapSlice(plans[0]["selected_messages"])) != 7 {
		t.Fatalf("selected messages = %#v, want all seven N+3 messages", plans[0]["selected_messages"])
	}
	channels, ok := summary["channel_counts"].(map[string]int)
	if !ok || channels["email"] != 3 || channels["sms"] != 2 || channels["placeholder"] != 2 {
		t.Fatalf("channel counts = %#v", channels)
	}
}

func TestPlanSignalDriftReportsUnassessedOuterMessages(t *testing.T) {
	policy := defaultSignalPolicy()
	outerBefore := signalTestMessage("evt-0", "sms", "matter-a", "2026-07-17T10:00:00Z", nil, "buy")
	delete(outerBefore, "positive_labels")
	outerAfter := signalTestMessage("evt-4", "placeholder", "matter-a", "2026-07-17T10:04:00Z", nil, "buy")
	delete(outerAfter, "positive_labels")
	messages := []map[string]interface{}{
		outerBefore,
		signalTestMessage("evt-1", "email", "matter-a", "2026-07-17T10:01:00Z", []string{}, "buy"),
		signalTestMessage("evt-2", "email", "matter-a", "2026-07-17T10:02:00Z", []string{"buying_side", "offer_stage"}, "buy"),
		signalTestMessage("evt-3", "sms", "matter-a", "2026-07-17T10:03:00Z", []string{}, "buy"),
		outerAfter,
	}
	plans, summary, err := planSignalDrift(messages, "evt-2", policy)
	if err != nil {
		t.Fatalf("planSignalDrift() error = %v", err)
	}
	needed := stringSlice(plans[0]["assessment_needed_event_ids"])
	if strings.Join(needed, ",") != "evt-0,evt-4" || intFrom(plans[0]["applied_radius"]) != 1 {
		t.Fatalf("needed/radius = %v/%v", needed, plans[0]["applied_radius"])
	}
	if intFrom(summary["assessment_needed_count"]) != 2 {
		t.Fatalf("summary = %#v, want two assessment-needed messages", summary)
	}
	envelope := mapOrEmpty(plans[0]["api_payload"])
	if len(stringSlice(envelope["assessment_needed_event_ids"])) != 2 {
		t.Fatalf("envelope = %#v", envelope)
	}
}

func TestPlanSignalDriftDoesNotCrossConversationBoundaries(t *testing.T) {
	policy := defaultSignalPolicy()
	messages := []map[string]interface{}{
		signalTestMessage("a-1", "email", "matter-a", "2026-07-17T10:00:00Z", []string{"buying_side", "offer_stage"}, "buy"),
		signalTestMessage("b-1", "sms", "matter-b", "2026-07-17T10:00:30Z", []string{"selling_side"}, "sell"),
		signalTestMessage("a-2", "sms", "matter-a", "2026-07-17T10:01:00Z", nil, "buy"),
	}
	plans, _, err := planSignalDrift(messages, "a-1", policy)
	if err != nil {
		t.Fatalf("planSignalDrift() error = %v", err)
	}
	selected := signalEventIDs(mapSlice(plans[0]["selected_messages"]))
	if strings.Join(selected, ",") != "a-1,a-2" {
		t.Fatalf("selected IDs = %v, crossed into matter-b", selected)
	}
}

func TestPlanSignalDriftKeepsPartnerConversationSeparate(t *testing.T) {
	policy := defaultSignalPolicy()
	origin := signalTestMessage("client-1", "email", "matter-client", "2026-07-17T10:00:00Z", []string{"buying_side", "offer_stage"}, "buy")
	origin["details_found"] = []interface{}{map[string]interface{}{"type": "PROPERTY_ADDRESS", "value": "12 King Street"}}
	partner := signalTestMessage("lawyer-1", "email", "matter-lawyer", "2026-07-17T11:00:00Z", nil, "")
	partner["partner_role"] = "lawyer"
	partner["details_found"] = []interface{}{map[string]interface{}{"type": "PROPERTY_ADDRESS", "value": "12 king street"}}

	plans, _, err := planSignalDrift([]map[string]interface{}{origin, partner}, "client-1", policy)
	if err != nil {
		t.Fatalf("planSignalDrift() error = %v", err)
	}
	candidates := mapSlice(plans[0]["partner_candidates"])
	if len(candidates) != 1 || firstString(candidates[0]["event_id"]) != "lawyer-1" || firstString(candidates[0]["match_strength"]) != "strong" {
		t.Fatalf("partner candidates = %#v", candidates)
	}
	selected := signalEventIDs(mapSlice(plans[0]["selected_messages"]))
	if strings.Contains(strings.Join(selected, ","), "lawyer-1") {
		t.Fatalf("partner conversation was merged into context: %v", selected)
	}
}

func TestPlanSignalDriftRejectsInvalidClosedEnum(t *testing.T) {
	message := signalTestMessage("evt-1", "email", "matter-a", "2026-07-17T10:00:00Z", nil, "buy")
	message["answers"] = map[string]interface{}{"offer_stage": "probably"}
	if _, _, err := planSignalDrift([]map[string]interface{}{message}, "evt-1", defaultSignalPolicy()); err == nil || !strings.Contains(err.Error(), "exactly yes, no, or unclear") {
		t.Fatalf("error = %v, want closed-enum validation error", err)
	}
}

func TestEstimateLabelingCostDefaults(t *testing.T) {
	payload, err := estimateLabelingCost(labelingCostRequest{})
	if err != nil {
		t.Fatalf("estimateLabelingCost() error = %v", err)
	}
	totals := mapOrEmpty(payload["totals"])
	if intFrom(totals["messages"]) != 500000 || intFrom(totals["base_question_calls"]) != 113000000 || intFrom(totals["batch_files_at_50000_requests"]) != 2306 {
		t.Fatalf("totals = %#v", totals)
	}
	scenarios := mapSlice(payload["scenarios"])
	if len(scenarios) != 4 || firstString(scenarios[1]["id"]) != "gpt-4.1-mini-batch" || floatFrom(scenarios[1]["estimated_total_cost_usd"]) != 10926.65 {
		t.Fatalf("scenarios = %#v", scenarios)
	}
}

func TestEstimateLabelingCostUsesObservedOpenAIRates(t *testing.T) {
	observed := tokenUsageAggregate{
		Model: "gpt-4.1-mini",
		Channels: map[string]tokenUsageChannelAggregate{
			"email": {SampleCount: 1, QuestionCalls: 226, PromptTokens: 90400, CompletionTokens: 226},
			"sms":   {SampleCount: 1, QuestionCalls: 226, PromptTokens: 56500, CompletionTokens: 226},
		},
	}
	payload, err := estimateLabelingCostWithObserved(labelingCostRequest{}, observed)
	if err != nil {
		t.Fatalf("estimateLabelingCostWithObserved() error = %v", err)
	}
	basis := mapOrEmpty(payload["usage_basis"])
	if firstString(basis["source"]) != "observed_openai" || intFrom(basis["sample_count"]) != 2 {
		t.Fatalf("usage basis = %#v", basis)
	}
	totals := mapOrEmpty(payload["totals"])
	if intFrom(totals["expected_input_tokens"]) != 37459500000 {
		t.Fatalf("expected input tokens = %v", totals["expected_input_tokens"])
	}
}

func TestParseOpenAITokenUsageKeepsMetadataOnly(t *testing.T) {
	raw := json.RawMessage(`{
		"status":"ok",
		"trace_id":"trace-1",
		"provider":"openai",
		"model":"gpt-4.1-mini",
		"kind":"email",
		"input_chars":971,
		"output":{"counts":{"questions":226,"ok":226}},
		"usage":{"prompt_tokens":90400,"completion_tokens":226,"total_tokens":90626}
	}`)
	observation, ok, err := parseOpenAITokenUsage(raw)
	if err != nil || !ok {
		t.Fatalf("parseOpenAITokenUsage() = %#v, %v, %v", observation, ok, err)
	}
	if observation.QuestionCount != 226 || observation.PromptTokens != 90400 || observation.Channel != "email" {
		t.Fatalf("observation = %#v", observation)
	}
	encoded, err := json.Marshal(observation)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(encoded), "message") || strings.Contains(string(encoded), "answer") {
		t.Fatalf("usage observation contains message-level data: %s", encoded)
	}
}

func TestSignalPlanHandlerRejectsInvalidOutcome(t *testing.T) {
	body := []byte(`{"messages":[{"event_id":"evt-1","kind":"email","answers":{"offer_stage":"maybe"}}]}`)
	req := httptest.NewRequest(http.MethodPost, "/api/signals/plan", bytes.NewReader(body))
	rec := httptest.NewRecorder()
	signalPlanHandler(rec, req)
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "yes, no, or unclear") {
		t.Fatalf("status/body = %d/%s", rec.Code, rec.Body.String())
	}
}

func TestGeneratedSkillsDocumentIsServed(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/.well-known/skills.md", nil)
	rec := httptest.NewRecorder()
	skillsDocumentHandler(rec, req)
	if rec.Code != http.StatusOK || !strings.HasPrefix(rec.Header().Get("Content-Type"), "text/markdown") {
		t.Fatalf("status/content-type = %d/%q; body = %s", rec.Code, rec.Header().Get("Content-Type"), rec.Body.String())
	}
	for _, name := range []string{"assess_message", "recognize_flow", "plan_signal_drift", "estimate_labeling_cost", "read_workflow_rules"} {
		if !strings.Contains(rec.Body.String(), "`"+name+"`") {
			t.Fatalf("skills document missing %s", name)
		}
	}
	root, err := projectRoot()
	if err != nil {
		t.Fatal(err)
	}
	generated, err := os.ReadFile(filepath.Join(root, ".well-known", "skills.md"))
	if err != nil {
		t.Fatal(err)
	}
	if len(generated) == 0 {
		t.Fatal("generated skill document is empty")
	}
}

func signalTestMessage(eventID, kind, conversation, occurredAt string, labels []string, flow string) map[string]interface{} {
	row := map[string]interface{}{
		"event_id":         eventID,
		"kind":             kind,
		"conversation_key": conversation,
		"occurred_at":      occurredAt,
		"positive_labels":  labels,
		"selected_flow":    flow,
	}
	return row
}

func signalEventIDs(rows []map[string]interface{}) []string {
	out := make([]string, 0, len(rows))
	for _, row := range rows {
		out = append(out, firstString(row["event_id"]))
	}
	return out
}
