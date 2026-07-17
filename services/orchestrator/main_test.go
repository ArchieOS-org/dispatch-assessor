package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

func TestLoadConfigResolvesRepoRelativeDefaults(t *testing.T) {
	t.Setenv("CT_AGENTS_ROOT", "")
	t.Setenv("CT_WEBUI_DIR", "")

	root, err := projectRoot()
	if err != nil {
		t.Fatalf("projectRoot() error = %v", err)
	}

	cfg := loadConfig()
	if cfg.AgentsRoot != filepath.Join(root, "agents") {
		t.Fatalf("AgentsRoot = %q, want %q", cfg.AgentsRoot, filepath.Join(root, "agents"))
	}
	if cfg.WebUIDir != filepath.Join(root, "services", "orchestrator", "webui") {
		t.Fatalf("WebUIDir = %q, want %q", cfg.WebUIDir, filepath.Join(root, "services", "orchestrator", "webui"))
	}
}

func TestInternalOrchestratorURLUsesLoopbackWhenUIIsOpenedOverTailnet(t *testing.T) {
	t.Setenv("CT_INTERNAL_ORCHESTRATOR_URL", "")
	req := httptest.NewRequest(http.MethodPost, "/api/extractions/run", nil)
	req.Host = "100.64.0.1:23030"

	got := internalOrchestratorURL(req, Config{Address: "0.0.0.0:23030"})
	if got != "http://127.0.0.1:23030" {
		t.Fatalf("internalOrchestratorURL() = %q, want loopback URL", got)
	}
}

func TestInternalOrchestratorURLAllowsExplicitOverride(t *testing.T) {
	t.Setenv("CT_INTERNAL_ORCHESTRATOR_URL", "http://127.0.0.1:9999/")
	req := httptest.NewRequest(http.MethodPost, "/api/extractions/run", nil)
	req.Host = "100.64.0.1:23030"

	got := internalOrchestratorURL(req, Config{Address: "0.0.0.0:23030"})
	if got != "http://127.0.0.1:9999" {
		t.Fatalf("internalOrchestratorURL() = %q, want override without trailing slash", got)
	}
}

func TestSupabaseExtractionEnvUsesLoopbackOrchestratorAndRealtorID(t *testing.T) {
	t.Setenv("CT_INTERNAL_ORCHESTRATOR_URL", "")
	req := httptest.NewRequest(http.MethodPost, "/api/extractions/run", nil)
	req.Host = "100.64.0.1:23030"

	env := buildExtractionEnv(req, Config{Address: "0.0.0.0:23030"}, "supabase", "window", "artifact", extractionRunRequest{
		RealtorUserID: "realtor-123",
		WindowSize:    intPtr(10),
		Limit:         intPtr(25),
	})
	values := envMap(env)
	if values["ORCHESTRATOR_URL"] != "http://127.0.0.1:23030" {
		t.Fatalf("ORCHESTRATOR_URL = %q, want loopback URL", values["ORCHESTRATOR_URL"])
	}
	if values["SOURCE"] != "supabase" || values["REALTOR_USER_ID"] != "realtor-123" || values["SUPABASE_EMAIL_USER_ID"] != "realtor-123" {
		t.Fatalf("supabase env missing source/realtor fields: %#v", values)
	}
}

func TestFlowRecognitionEnvIncludesBatchModeAndLimit(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/api/flow-recognition/run", nil)
	req.Host = "100.64.0.1:23030"

	env := buildFlowRecognitionEnv(req, Config{Address: "0.0.0.0:23030"}, "closingthreads", flowRecognitionRunRequest{
		Mode:       "batch",
		WindowSize: intPtr(10),
		Limit:      intPtr(25),
	})
	values := envMap(env)
	if values["SOURCE"] != "closingthreads" || values["EXTRACTION_MODE"] != "batch" || values["EXTRACTION_LIMIT"] != "25" || values["WINDOW_SIZE"] != "10" {
		t.Fatalf("flow recognition env missing batch settings: %#v", values)
	}
}

func TestUISmokeEndpointCoversSimplifiedUIInputControls(t *testing.T) {
	root, err := projectRoot()
	if err != nil {
		t.Fatalf("projectRoot() error = %v", err)
	}
	data, err := os.ReadFile(filepath.Join(root, "services", "orchestrator", "webui", "index.html"))
	if err != nil {
		t.Fatalf("ReadFile(index.html) error = %v", err)
	}

	controlsInUI := uiInputControls(string(data))
	expectedControls := map[string]string{
		"questionSearch":     "input",
		"sampleMessage":      "textarea",
		"costEmails":         "input",
		"costSMS":            "input",
		"costQuestions":      "input",
		"costRetry":          "input",
		"costEmailTokens":    "input",
		"costSMSTokens":      "input",
		"costOverhead":       "input",
		"costUseObserved":    "input",
		"workflowYamlEditor": "textarea",
	}
	if len(controlsInUI) != len(expectedControls) {
		t.Fatalf("UI controls = %#v, want %#v", controlsInUI, expectedControls)
	}
	for id, kind := range expectedControls {
		if controlsInUI[id] != kind {
			t.Fatalf("control %s kind = %q, want %q; all controls %#v", id, controlsInUI[id], kind, controlsInUI)
		}
	}

	body := map[string]interface{}{
		"agent":                  "labeller/openai_matrix",
		"manual_text":            "Plaintext email body for smoke testing.",
		"classifier_concurrency": 8,
		"intent_source":          "fourpi",
		"intent_cohort":          "client@example.com",
		"intent_origin":          "evt_123",
		"intent_window_size":     3,
		"extraction_source":      "fourpi",
		"extraction_mode":        "window",
		"extraction_cohort":      "client@example.com",
		"extraction_event":       "evt_123",
		"extraction_realtor_id":  "realtor-user-id",
		"extraction_window_size": 3,
		"extraction_limit":       25,
		"flow_source":            "fourpi",
		"flow_cohort":            "client@example.com",
		"flow_event":             "evt_123",
		"flow_realtor_id":        "realtor-user-id",
		"flow_extraction_run_id": "extract-test-good",
		"flow_window_size":       3,
	}
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("Marshal smoke body error = %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/api/ui/smoke", bytes.NewReader(raw))
	rec := httptest.NewRecorder()
	uiSmokeHandler(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}

	var resp struct {
		Status   string           `json:"status"`
		Count    int              `json:"count"`
		Controls []uiSmokeControl `json:"controls"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("Unmarshal response error = %v; body = %s", err, rec.Body.String())
	}
	if resp.Status != "ok" || resp.Count != len(expectedControls) {
		t.Fatalf("response status/count = %q/%d, want ok/%d", resp.Status, resp.Count, len(expectedControls))
	}

	seen := make(map[string]uiSmokeControl, len(resp.Controls))
	for _, control := range resp.Controls {
		seen[control.ID] = control
	}
	for id, kind := range expectedControls {
		control, ok := seen[id]
		if !ok {
			t.Fatalf("smoke response missing control %s; got %#v", id, seen)
		}
		if control.Kind != kind {
			t.Fatalf("smoke control %s kind = %q, want %q", id, control.Kind, kind)
		}
		if !control.OK {
			t.Fatalf("smoke control %s was not ok: %#v", id, control)
		}
	}
}

func TestUISmokeEndpointRejectsInvalidWindowSize(t *testing.T) {
	body := []byte(`{
		"agent":"labeller/openai_matrix",
		"manual_text":"text",
		"classifier_concurrency":8,
		"intent_source":"local",
		"intent_cohort":"",
		"intent_origin":"",
		"intent_window_size":99,
		"extraction_source":"local",
		"extraction_mode":"window",
		"extraction_cohort":"",
		"extraction_event":"",
		"extraction_realtor_id":"",
		"extraction_window_size":3,
		"extraction_limit":25,
		"flow_source":"local",
		"flow_cohort":"",
		"flow_event":"",
		"flow_realtor_id":"",
		"flow_extraction_run_id":"",
		"flow_window_size":3
	}`)
	req := httptest.NewRequest(http.MethodPost, "/api/ui/smoke", bytes.NewReader(body))
	rec := httptest.NewRecorder()
	uiSmokeHandler(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d; body = %s", rec.Code, http.StatusBadRequest, rec.Body.String())
	}
}

func TestUISmokeEndpointRejectsInvalidClassifierConcurrency(t *testing.T) {
	body := []byte(`{
		"agent":"labeller/openai_matrix",
		"manual_text":"text",
		"classifier_concurrency":99,
		"intent_source":"local",
		"intent_cohort":"",
		"intent_origin":"",
		"intent_window_size":3,
		"extraction_source":"local",
		"extraction_mode":"window",
		"extraction_cohort":"",
		"extraction_event":"",
		"extraction_realtor_id":"",
		"extraction_window_size":3,
		"extraction_limit":25,
		"flow_source":"local",
		"flow_cohort":"",
		"flow_event":"",
		"flow_realtor_id":"",
		"flow_extraction_run_id":"",
		"flow_window_size":3
	}`)
	req := httptest.NewRequest(http.MethodPost, "/api/ui/smoke", bytes.NewReader(body))
	rec := httptest.NewRecorder()
	uiSmokeHandler(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d; body = %s", rec.Code, http.StatusBadRequest, rec.Body.String())
	}
}

func TestExtractionRunEndpointRejectsInvalidMode(t *testing.T) {
	body := []byte(`{"source":"local","mode":"sideways","window_size":3,"limit":25}`)
	req := httptest.NewRequest(http.MethodPost, "/api/extractions/run", bytes.NewReader(body))
	rec := httptest.NewRecorder()
	extractionRunHandler(Config{})(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d; body = %s", rec.Code, http.StatusBadRequest, rec.Body.String())
	}
}

func TestFlowRecognitionRunEndpointRejectsInvalidWindowSize(t *testing.T) {
	body := []byte(`{"source":"local","window_size":0}`)
	req := httptest.NewRequest(http.MethodPost, "/api/flow-recognition/run", bytes.NewReader(body))
	rec := httptest.NewRecorder()
	flowRecognitionRunHandler(Config{})(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d; body = %s", rec.Code, http.StatusBadRequest, rec.Body.String())
	}
}

func TestFlowRecognitionRunEndpointRejectsInvalidMode(t *testing.T) {
	body := []byte(`{"source":"closingthreads","mode":"sideways","limit":25}`)
	req := httptest.NewRequest(http.MethodPost, "/api/flow-recognition/run", bytes.NewReader(body))
	rec := httptest.NewRecorder()
	flowRecognitionRunHandler(Config{})(rec, req)
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "invalid_mode") {
		t.Fatalf("status/body = %d/%s, want invalid_mode", rec.Code, rec.Body.String())
	}
}

func TestFlowRecognitionRunEndpointRejectsInvalidLimit(t *testing.T) {
	body := []byte(`{"source":"closingthreads","mode":"batch","limit":201}`)
	req := httptest.NewRequest(http.MethodPost, "/api/flow-recognition/run", bytes.NewReader(body))
	rec := httptest.NewRecorder()
	flowRecognitionRunHandler(Config{})(rec, req)
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "invalid_limit") {
		t.Fatalf("status/body = %d/%s, want invalid_limit", rec.Code, rec.Body.String())
	}
}

func TestEventsStreamFlushesInitialComment(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(eventsStreamHandler))
	defer server.Close()

	client := http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get(server.URL + "/events/stream")
	if err != nil {
		t.Fatalf("GET /events/stream error = %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusOK)
	}
	if got := resp.Header.Get("Content-Type"); !strings.Contains(got, "text/event-stream") {
		t.Fatalf("Content-Type = %q, want text/event-stream", got)
	}
	buf := make([]byte, len(": connected\n\n"))
	n, err := resp.Body.Read(buf)
	if err != nil {
		t.Fatalf("stream initial read error = %v", err)
	}
	if string(buf[:n]) != ": connected\n\n" {
		t.Fatalf("initial stream bytes = %q, want %q", string(buf[:n]), ": connected\n\n")
	}
}

func TestOpenAIStatusWithoutKeyReturnsNotConfigured(t *testing.T) {
	t.Setenv("OPENAI_BASE_URL", "https://api.openai.com/v1")
	t.Setenv("OPENAI_API_BASE", "")
	t.Setenv("OPENAI_API_KEY", "")
	t.Setenv("OPENAI_MODEL", "gpt-4.1-mini")

	req := httptest.NewRequest(http.MethodGet, "/api/openai/status", nil)
	rec := httptest.NewRecorder()
	openAIStatusHandler(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d; body = %s", rec.Code, http.StatusOK, rec.Body.String())
	}
	var resp struct {
		Status        string `json:"status"`
		Configured    bool   `json:"configured"`
		Reachable     bool   `json:"reachable"`
		Authenticated bool   `json:"authenticated"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("Unmarshal response error = %v; body = %s", err, rec.Body.String())
	}
	if resp.Status != "not_configured" || resp.Configured || resp.Reachable || resp.Authenticated {
		t.Fatalf("unexpected status payload: %#v", resp)
	}
}

func TestOpenAIStatusChecksConfiguredEndpoint(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/models" {
			t.Fatalf("path = %q, want /v1/models", r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer test-openai-key" {
			t.Fatalf("missing OpenAI authorization header")
		}
		writeJSON(w, http.StatusOK, map[string]interface{}{"data": []interface{}{}})
	}))
	defer server.Close()
	t.Setenv("OPENAI_BASE_URL", server.URL+"/v1")
	t.Setenv("OPENAI_API_KEY", "test-openai-key")
	t.Setenv("OPENAI_MODEL", "test-model")

	req := httptest.NewRequest(http.MethodGet, "/api/openai/status", nil)
	rec := httptest.NewRecorder()
	openAIStatusHandler(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d; body = %s", rec.Code, http.StatusOK, rec.Body.String())
	}
	var resp struct {
		Status        string `json:"status"`
		Configured    bool   `json:"configured"`
		Reachable     bool   `json:"reachable"`
		Authenticated bool   `json:"authenticated"`
		Model         string `json:"model"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("Unmarshal response error = %v; body = %s", err, rec.Body.String())
	}
	if resp.Status != "ok" || !resp.Configured || !resp.Reachable || !resp.Authenticated || resp.Model != "test-model" {
		t.Fatalf("unexpected status payload: %#v", resp)
	}
	if strings.Contains(rec.Body.String(), "test-openai-key") {
		t.Fatal("status response exposed the OpenAI API key")
	}
}

func TestComplianceDocumentsWithoutTokenReturnsUnavailable(t *testing.T) {
	t.Setenv("CLOSINGTHREADS_SIGN_TOKEN", "")
	req := httptest.NewRequest(http.MethodGet, "/api/compliance-documents", nil)
	rec := httptest.NewRecorder()
	complianceDocumentsHandler(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d; body = %s", rec.Code, http.StatusOK, rec.Body.String())
	}
	var resp struct {
		Status string `json:"status"`
		Source string `json:"source"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("Unmarshal response error = %v; body = %s", err, rec.Body.String())
	}
	if resp.Status != "unavailable" || resp.Source != "not_configured" {
		t.Fatalf("status/source = %q/%q, want unavailable/not_configured", resp.Status, resp.Source)
	}
}

func TestSupabaseStatusWithoutEnvReturnsNotConfigured(t *testing.T) {
	t.Setenv("SUPABASE_URL", "")
	t.Setenv("SUPABASE_SERVICE_KEY", "")
	t.Setenv("SUPABASE_KEY", "")
	t.Setenv("SUPABASE_PUBLISHABLE_KEY", "")
	t.Setenv("REALTOR_USER_ID", "")
	t.Setenv("SUPABASE_EMAIL_USER_ID", "")
	t.Setenv("EMAIL_USER_ID", "")

	req := httptest.NewRequest(http.MethodGet, "/api/supabase/status", nil)
	rec := httptest.NewRecorder()
	supabaseStatusHandler(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d; body = %s", rec.Code, http.StatusOK, rec.Body.String())
	}
	var resp struct {
		Status         string `json:"status"`
		Configured     bool   `json:"configured"`
		SupabaseURLSet bool   `json:"supabase_url_set"`
		KeySet         bool   `json:"key_set"`
		RealtorUserSet bool   `json:"realtor_user_set"`
		LatestEventID  string `json:"latest_event_id"`
		LatestEventAt  string `json:"latest_event_at"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("Unmarshal response error = %v; body = %s", err, rec.Body.String())
	}
	if resp.Status != "not_configured" || resp.Configured || resp.SupabaseURLSet || resp.KeySet || resp.RealtorUserSet {
		t.Fatalf("unexpected status payload: %#v", resp)
	}
	if resp.LatestEventID != "" || resp.LatestEventAt != "" {
		t.Fatalf("latest event fields should be empty when unconfigured: %#v", resp)
	}
}

func TestSupabaseStatusFetchesLatestConfiguredRow(t *testing.T) {
	var seenPath string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenPath = r.URL.String()
		if r.Header.Get("apikey") != "service-key" || r.Header.Get("Authorization") != "Bearer service-key" {
			t.Fatalf("missing Supabase auth headers")
		}
		writeJSON(w, http.StatusOK, []map[string]string{{
			"id":               "row-1",
			"gmail_message_id": "gmail-1",
			"internal_date":    "2026-06-28T22:00:00Z",
		}})
	}))
	defer server.Close()
	t.Setenv("SUPABASE_URL", server.URL)
	t.Setenv("SUPABASE_SERVICE_KEY", "service-key")
	t.Setenv("REALTOR_USER_ID", "realtor-1")
	t.Setenv("SUPABASE_EMAIL_TABLE", "email_cache")
	t.Setenv("SUPABASE_EMAIL_ORDER_COL", "internal_date")

	req := httptest.NewRequest(http.MethodGet, "/api/supabase/status", nil)
	rec := httptest.NewRecorder()
	supabaseStatusHandler(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d; body = %s", rec.Code, http.StatusOK, rec.Body.String())
	}
	var resp struct {
		Status        string `json:"status"`
		Configured    bool   `json:"configured"`
		LatestEventID string `json:"latest_event_id"`
		LatestEventAt string `json:"latest_event_at"`
		RowCount      int    `json:"row_count"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("Unmarshal response error = %v; body = %s", err, rec.Body.String())
	}
	if resp.Status != "ok" || !resp.Configured || resp.RowCount != 1 || resp.LatestEventID != "gmail-1" || resp.LatestEventAt != "2026-06-28T22:00:00Z" {
		t.Fatalf("unexpected status payload: %#v", resp)
	}
	if !strings.Contains(seenPath, "/rest/v1/email_cache?") || !strings.Contains(seenPath, "user_id=eq.realtor-1") || !strings.Contains(seenPath, "order=internal_date.desc.nullslast") {
		t.Fatalf("unexpected Supabase query path: %s", seenPath)
	}
}

func TestWorkflowsEndpointReturnsConfigText(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/api/workflows", nil)
	rec := httptest.NewRecorder()
	workflowsHandler(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d; body = %s", rec.Code, http.StatusOK, rec.Body.String())
	}
	var resp struct {
		Raw string `json:"raw"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("Unmarshal response error = %v; body = %s", err, rec.Body.String())
	}
	if !strings.Contains(resp.Raw, "workflow_set: closingthreads-real-estate-v2") {
		t.Fatalf("workflow config missing expected workflow_set; raw starts %.80q", resp.Raw)
	}
	if !strings.Contains(resp.Raw, "goals:") || !strings.Contains(resp.Raw, "functions:") || !strings.Contains(resp.Raw, "action_families:") || !strings.Contains(resp.Raw, "tool_candidates:") || !strings.Contains(resp.Raw, "presentation_policy:") {
		t.Fatalf("workflow config missing expanded recommend-only metadata")
	}
	if !strings.Contains(resp.Raw, "- not_deal") {
		t.Fatalf("workflow config missing no-deal suppression labels")
	}
}

func TestWorkflowsEndpointSavesValidatedConfigWithBackup(t *testing.T) {
	root, err := projectRoot()
	if err != nil {
		t.Fatalf("projectRoot() error = %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(root, "config", "closingthreads-workflows.yaml"))
	if err != nil {
		t.Fatalf("ReadFile workflow config error = %v", err)
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "workflows.yaml")
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatalf("WriteFile temp workflow config error = %v", err)
	}
	t.Setenv("CT_WORKFLOW_CONFIG", path)

	updated := string(raw) + "\n# saved from test\n"
	body, err := json.Marshal(workflowUpdateRequest{Raw: updated})
	if err != nil {
		t.Fatalf("Marshal update request error = %v", err)
	}
	req := httptest.NewRequest(http.MethodPut, "/api/workflows", bytes.NewReader(body))
	rec := httptest.NewRecorder()
	workflowsHandler(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d; body = %s", rec.Code, http.StatusOK, rec.Body.String())
	}
	var resp struct {
		Backup    string `json:"backup"`
		Validated bool   `json:"validated"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("Unmarshal response error = %v; body = %s", err, rec.Body.String())
	}
	if !resp.Validated || resp.Backup == "" {
		t.Fatalf("validated/backup = %v/%q, want validated backup", resp.Validated, resp.Backup)
	}
	if _, err := os.Stat(resp.Backup); err != nil {
		t.Fatalf("backup file missing: %v", err)
	}
	saved, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile saved workflow config error = %v", err)
	}
	if !strings.Contains(string(saved), "# saved from test") {
		t.Fatalf("saved config missing test marker")
	}
}

func TestWorkflowsEndpointRejectsSideEffectMode(t *testing.T) {
	path := filepath.Join(t.TempDir(), "workflows.yaml")
	t.Setenv("CT_WORKFLOW_CONFIG", path)
	body, err := json.Marshal(workflowUpdateRequest{Raw: "workflow_set: test\nmode: auto_execute\nworkflows:\n- id: bad\n  mode: auto_execute\n"})
	if err != nil {
		t.Fatalf("Marshal update request error = %v", err)
	}
	req := httptest.NewRequest(http.MethodPut, "/api/workflows", bytes.NewReader(body))
	rec := httptest.NewRecorder()
	workflowsHandler(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d; body = %s", rec.Code, http.StatusBadRequest, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "recommend_only") {
		t.Fatalf("response should mention recommend_only; body = %s", rec.Body.String())
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("invalid config should not be written; stat err = %v", err)
	}
}

func TestAdjacentSignalsEndpointSummarizesNeighboringEmails(t *testing.T) {
	dir, err := flowRecognitionArtifactDir()
	if err != nil {
		t.Fatalf("flowRecognitionArtifactDir() error = %v", err)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("MkdirAll() error = %v", err)
	}
	path := filepath.Join(dir, "flow-adjacent-test.json")
	payload := []byte(`{
		"run_id":"flow-adjacent-test",
		"created_at":"2026-06-29T12:00:00Z",
		"source":"supabase",
		"mode":"batch",
		"extraction_source_freshness":{"live_source":true,"fetched_event_count":3,"latest_event_at":"2026-06-29T11:59:00Z"},
		"results":[
			{"row_index":1,"event_id":"evt-1","subject":"Initial showing note","from_handle":"agent@example.com","to_handle":"client@example.com","occurred_at":"2026-06-29T11:00:00Z","positive_labels":["buyer_interest"],"candidate_flows":[{"flow":"buy","confidence":0.45,"evidence_labels":["buyer_interest"]}]},
			{"row_index":2,"event_id":"evt-2","subject":"Listing paperwork","from_handle":"client@example.com","to_handle":"agent@example.com","occurred_at":"2026-06-29T11:10:00Z","selected_flow":"sell","selected_stage":"representation","positive_labels":["seller_representation","listing_package"],"candidate_flows":[{"flow":"sell","confidence":0.82,"evidence_labels":["seller_representation","listing_package"]}],"workflow_recommendations":[{"workflow_id":"seller-listing"}]},
			{"row_index":3,"event_id":"evt-3","subject":"Weekend plans","from_handle":"friend@example.com","to_handle":"agent@example.com","occurred_at":"2026-06-29T11:20:00Z","positive_labels":["personal"],"suppression_reasons":["personal"]}
		]
	}`)
	if err := os.WriteFile(path, payload, 0o644); err != nil {
		t.Fatalf("WriteFile(artifact) error = %v", err)
	}
	t.Cleanup(func() { _ = os.Remove(path) })

	req := httptest.NewRequest(http.MethodGet, "/api/adjacent-signals?run_id=flow-adjacent-test", nil)
	rec := httptest.NewRecorder()
	adjacentSignalsHandler(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d; body = %s", rec.Code, http.StatusOK, rec.Body.String())
	}
	var resp struct {
		Status  string `json:"status"`
		RunID   string `json:"run_id"`
		Summary struct {
			RowCount        int            `json:"row_count"`
			SignalRowCount  int            `json:"signal_row_count"`
			SuppressedCount int            `json:"suppressed_row_count"`
			Flows           map[string]int `json:"flows"`
		} `json:"summary"`
		Signals []struct {
			EventID        string `json:"event_id"`
			Flow           string `json:"flow"`
			AdjacentEmails []struct {
				Relation string `json:"relation"`
				EventID  string `json:"event_id"`
			} `json:"adjacent_emails"`
		} `json:"signals"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("Unmarshal response error = %v; body = %s", err, rec.Body.String())
	}
	if resp.Status != "ok" || resp.RunID != "flow-adjacent-test" {
		t.Fatalf("unexpected status/run_id: %#v", resp)
	}
	if resp.Summary.RowCount != 3 || resp.Summary.SignalRowCount != 2 || resp.Summary.SuppressedCount != 1 {
		t.Fatalf("unexpected summary: %#v", resp.Summary)
	}
	if resp.Summary.Flows["sell"] != 1 || resp.Summary.Flows["buy"] != 1 || resp.Summary.Flows["lease_out"] != 0 || resp.Summary.Flows["lease_in"] != 0 {
		t.Fatalf("unexpected flow counts: %#v", resp.Summary.Flows)
	}
	if len(resp.Signals) != 2 {
		t.Fatalf("signals len = %d, want 2; %#v", len(resp.Signals), resp.Signals)
	}
	var sellSignal *struct {
		EventID        string `json:"event_id"`
		Flow           string `json:"flow"`
		AdjacentEmails []struct {
			Relation string `json:"relation"`
			EventID  string `json:"event_id"`
		} `json:"adjacent_emails"`
	}
	for index := range resp.Signals {
		if resp.Signals[index].EventID == "evt-2" {
			sellSignal = &resp.Signals[index]
		}
	}
	if sellSignal == nil || sellSignal.Flow != "sell" || len(sellSignal.AdjacentEmails) != 3 {
		t.Fatalf("missing sell signal with adjacent rows: %#v", resp.Signals)
	}
	if sellSignal.AdjacentEmails[0].Relation != "previous" || sellSignal.AdjacentEmails[0].EventID != "evt-1" ||
		sellSignal.AdjacentEmails[1].Relation != "current" || sellSignal.AdjacentEmails[1].EventID != "evt-2" ||
		sellSignal.AdjacentEmails[2].Relation != "next" || sellSignal.AdjacentEmails[2].EventID != "evt-3" {
		t.Fatalf("unexpected adjacent rows for sell signal: %#v", sellSignal.AdjacentEmails)
	}
}

func TestSignalCrawlRoutesAndSeparatesUsefulNeighbors(t *testing.T) {
	artifact := map[string]interface{}{
		"run_id": "flow-crawl-test",
		"results": []map[string]interface{}{
			{
				"event_id": "evt-1", "subject": "Showing notes", "from_handle": "client@example.com", "to_handle": "agent@example.com", "occurred_at": "2026-06-29T10:00:00Z",
				"positive_labels": []interface{}{"buyer_interest"},
				"candidate_flows": []interface{}{map[string]interface{}{"flow": "buy", "confidence": 0.70, "evidence_labels": []interface{}{"buyer_interest"}}},
			},
			{
				"event_id": "evt-2", "subject": "Listing paperwork", "from_handle": "client@example.com", "to_handle": "agent@example.com", "occurred_at": "2026-06-29T11:00:00Z",
				"positive_labels": []interface{}{"selling_side", "relationship_seller_revealed", "listing_agreement_sent"},
				"candidate_flows": []interface{}{map[string]interface{}{"flow": "sell", "confidence": 0.92, "evidence_labels": []interface{}{"selling_side", "listing_agreement_sent"}}},
			},
			{
				"event_id": "evt-3", "subject": "Seller signatures", "from_handle": "agent@example.com", "to_handle": "client@example.com", "occurred_at": "2026-06-29T12:00:00Z",
				"positive_labels": []interface{}{"selling_side", "representation_paperwork"},
				"candidate_flows": []interface{}{map[string]interface{}{"flow": "sell", "confidence": 0.81, "evidence_labels": []interface{}{"representation_paperwork"}}},
			},
			{
				"event_id": "evt-4", "subject": "Newsletter", "from_handle": "client@example.com", "to_handle": "agent@example.com", "occurred_at": "2026-06-29T13:00:00Z",
				"positive_labels":     []interface{}{"marketing_email"},
				"suppression_reasons": []interface{}{"marketing_email"},
			},
		},
	}
	sourceEvents := []map[string]interface{}{
		{"event_id": "evt-0", "kind": "sms", "from_handle": "client@example.com", "to_handle": "agent@example.com", "occurred_at": "2026-06-29T09:00:00Z", "subject": ""},
		{"event_id": "evt-5", "kind": "sms", "from_handle": "agent@example.com", "to_handle": "client@example.com", "occurred_at": "2026-06-29T14:00:00Z", "subject": ""},
		{"event_id": "evt-x", "kind": "email", "from_handle": "other@example.com", "to_handle": "agent@example.com", "occurred_at": "2026-06-29T14:05:00Z", "subject": "Unrelated"},
	}
	crawls, summary := buildSignalCrawlSummary(artifact, signalCrawlOptions{Radius: 2, PositiveThreshold: 3, OriginEventID: "evt-2"}, sourceEvents)
	if len(crawls) != 1 {
		t.Fatalf("crawl count = %d, want 1; summary = %#v", len(crawls), summary)
	}
	traffic := mapOrEmpty(crawls[0]["traffic_cop"])
	if traffic["route"] != "seller" || traffic["next_step"] != "seller_flow_review" {
		t.Fatalf("traffic cop = %#v, want seller route", traffic)
	}
	useful := mapSlice(crawls[0]["useful_neighbors"])
	if len(useful) != 1 || firstString(useful[0]["event_id"]) != "evt-3" {
		t.Fatalf("useful neighbors = %#v, want evt-3", useful)
	}
	rejected := mapSlice(crawls[0]["rejected_neighbors"])
	rejectedIDs := map[string]bool{}
	for _, item := range rejected {
		rejectedIDs[firstString(item["event_id"])] = true
	}
	for _, want := range []string{"evt-1"} {
		if !rejectedIDs[want] {
			t.Fatalf("rejected neighbors missing %s: %#v", want, rejected)
		}
	}
	if intFrom(crawls[0]["applied_radius"]) != 1 {
		t.Fatalf("applied radius = %v, want N+1 fallback", crawls[0]["applied_radius"])
	}
	for _, outside := range []string{"evt-0", "evt-4", "evt-5"} {
		if rejectedIDs[outside] {
			t.Fatalf("N+1 fallback should not retain outside event %s: %#v", outside, rejected)
		}
	}
	routes, ok := summary["routes"].(map[string]int)
	if !ok || routes["seller"] != 1 {
		t.Fatalf("routes = %#v, want one seller", routes)
	}
}

func TestSignalCrawlSuppressesAndFlagsAmbiguousRoutes(t *testing.T) {
	suppressed := map[string]interface{}{
		"results": []map[string]interface{}{
			{
				"event_id": "evt-s", "positive_labels": []interface{}{"selling_side", "listing_agreement_sent", "relationship_seller_revealed"}, "suppression_reasons": []interface{}{"personal_non_deal_message"},
				"candidate_flows": []interface{}{map[string]interface{}{"flow": "sell", "confidence": 0.90}},
			},
		},
	}
	crawls, _ := buildSignalCrawlSummary(suppressed, signalCrawlOptions{Radius: 1, PositiveThreshold: 3}, nil)
	if len(crawls) != 0 {
		t.Fatalf("suppressed crawl count = %d, want 0", len(crawls))
	}

	ambiguous := map[string]interface{}{
		"results": []map[string]interface{}{
			{
				"event_id": "evt-a", "positive_labels": []interface{}{"selling_side", "buying_side", "offer_stage"},
				"candidate_flows": []interface{}{
					map[string]interface{}{"flow": "sell", "confidence": 0.90},
					map[string]interface{}{"flow": "buy", "confidence": 0.80},
				},
			},
		},
	}
	crawls, _ = buildSignalCrawlSummary(ambiguous, signalCrawlOptions{Radius: 1, PositiveThreshold: 3}, nil)
	if len(crawls) != 1 {
		t.Fatalf("ambiguous crawl count = %d, want 1", len(crawls))
	}
	traffic := mapOrEmpty(crawls[0]["traffic_cop"])
	if traffic["route"] != "uncertain" || traffic["next_step"] != "human_review" {
		t.Fatalf("ambiguous traffic = %#v, want human review", traffic)
	}
}

func TestUIRendersSimplifiedOperatorWorkflow(t *testing.T) {
	root, err := projectRoot()
	if err != nil {
		t.Fatalf("projectRoot() error = %v", err)
	}
	data, err := os.ReadFile(filepath.Join(root, "services", "orchestrator", "webui", "index.html"))
	if err != nil {
		t.Fatalf("ReadFile(index.html) error = %v", err)
	}
	html := string(data)
	for _, want := range []string{
		"Needs attention",
		"Analyze latest",
		"Recommended next action",
		"Question reference",
		"Workflow rules",
		"Recommendation only. No documents, messages, or tools were sent.",
		"/api/flow-recognition/run",
		"/api/signal-crawl?run_id=",
		"/api/signals/estimate",
		"Corpus cost estimate",
		"Potential partner conversations",
		"Needs matrix assessment",
		"/.well-known/skills.md",
		"/api/openai/status",
	} {
		if !strings.Contains(html, want) {
			t.Fatalf("UI missing workflow metadata marker %q", want)
		}
	}
	for _, removed := range []string{
		"Activity Metrics",
		"Smoke inputs",
		`id="classifierConcurrency"`,
		`id="intentWindowSize"`,
		`id="extractionSource"`,
		`id="flowSource"`,
		`id="signalCrawlRadius"`,
		`id="streamState"`,
	} {
		if strings.Contains(html, removed) {
			t.Fatalf("simplified UI still contains obsolete control %q", removed)
		}
	}
}

func TestExtractionListIgnoresMalformedArtifacts(t *testing.T) {
	dir, err := extractionArtifactDir()
	if err != nil {
		t.Fatalf("extractionArtifactDir() error = %v", err)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("MkdirAll() error = %v", err)
	}
	goodPath := filepath.Join(dir, "extract-test-good.json")
	badPath := filepath.Join(dir, "extract-test-bad.json")
	if err := os.WriteFile(goodPath, []byte(`{"run_id":"extract-test-good","created_at":"2026-06-25T00:00:00Z","source":"local","mode":"single","results":[{}]}`), 0o644); err != nil {
		t.Fatalf("WriteFile(good) error = %v", err)
	}
	if err := os.WriteFile(badPath, []byte(`not-json`), 0o644); err != nil {
		t.Fatalf("WriteFile(bad) error = %v", err)
	}
	t.Cleanup(func() {
		_ = os.Remove(goodPath)
		_ = os.Remove(badPath)
	})

	req := httptest.NewRequest(http.MethodGet, "/api/extractions", nil)
	rec := httptest.NewRecorder()
	extractionListHandler(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d; body = %s", rec.Code, http.StatusOK, rec.Body.String())
	}
	var resp struct {
		Count int `json:"count"`
		Runs  []struct {
			RunID string `json:"run_id"`
		} `json:"runs"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("Unmarshal response error = %v; body = %s", err, rec.Body.String())
	}
	foundGood := false
	foundBad := false
	for _, run := range resp.Runs {
		if run.RunID == "extract-test-good" {
			foundGood = true
		}
		if run.RunID == "extract-test-bad" {
			foundBad = true
		}
	}
	if !foundGood || foundBad {
		t.Fatalf("artifact list foundGood=%v foundBad=%v runs=%#v", foundGood, foundBad, resp.Runs)
	}
}

func TestRunPythonAgentStopsWhenRequestContextCancels(t *testing.T) {
	root := t.TempDir()
	categoryDir := filepath.Join(root, "labeller")
	if err := os.MkdirAll(categoryDir, 0o755); err != nil {
		t.Fatalf("MkdirAll() error = %v", err)
	}
	script := filepath.Join(categoryDir, "slow.py")
	if err := os.WriteFile(script, []byte("import time\ntime.sleep(30)\nprint('{\"status\":\"late\"}')\n"), 0o755); err != nil {
		t.Fatalf("WriteFile() error = %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	start := time.Now()
	result, err := runPythonAgent(ctx, root, "labeller", "slow", json.RawMessage(`{}`), nil, 30000, "trace-test")
	if err == nil {
		t.Fatalf("runPythonAgent() error = nil, result = %#v", result)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("runPythonAgent() took %s after context cancellation", elapsed)
	}
}

func uiInputControls(html string) map[string]string {
	pattern := regexp.MustCompile(`(?s)<(input|select|textarea)\b[^>]*\bid="([^"]+)"`)
	matches := pattern.FindAllStringSubmatch(html, -1)
	controls := make(map[string]string, len(matches))
	for _, match := range matches {
		controls[match[2]] = match[1]
	}
	return controls
}

func intPtr(value int) *int {
	return &value
}

func envMap(items []string) map[string]string {
	out := make(map[string]string, len(items))
	for _, item := range items {
		key, value, ok := strings.Cut(item, "=")
		if ok {
			out[key] = value
		}
	}
	return out
}
