package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	defaultAddress        = "0.0.0.0:9100"
	defaultAgentsRoot     = "./agents"
	defaultRequestTimeout = 30000
)

type Config struct {
	Address          string
	AgentsRoot       string
	RequestTimeoutMS int
	WebUIDir         string
	QuestionsPath    string
}

type Event struct {
	Timestamp string                 `json:"timestamp"`
	Level     string                 `json:"level"`
	TraceID   string                 `json:"trace_id,omitempty"`
	Source    string                 `json:"source"`
	Event     string                 `json:"event"`
	Category  string                 `json:"category,omitempty"`
	Agent     string                 `json:"agent,omitempty"`
	Details   map[string]interface{} `json:"details,omitempty"`
}

const maxRecentEvents = 300

type runRequest struct {
	Category  string            `json:"category"`
	Agent     string            `json:"agent"`
	Input     json.RawMessage   `json:"input"`
	TraceID   string            `json:"trace_id"`
	TimeoutMS int               `json:"timeout_ms"`
	Env       map[string]string `json:"env"`
}

type agentInfo struct {
	Name       string `json:"name"`
	Category   string `json:"category"`
	Path       string `json:"path"`
	EntryPoint string `json:"entry_point"`
}

type runResponse struct {
	TraceID    string          `json:"trace_id"`
	Category   string          `json:"category"`
	Agent      string          `json:"agent"`
	ExitCode   int             `json:"exit_code"`
	Stdout     string          `json:"stdout"`
	Stderr     string          `json:"stderr"`
	DurationMS int64           `json:"duration_ms"`
	Output     json.RawMessage `json:"output"`
}

type healthResponse struct {
	Status string `json:"status"`
	Time   string `json:"time"`
}

type questionSpec struct {
	ID       string `json:"id"`
	Feature  string `json:"feature"`
	Question string `json:"question"`
	Negative string `json:"negative,omitempty"`
	Positive string `json:"positive,omitempty"`
}

type questionSourceCounts struct {
	Total   int
	Derived int
}

type eventIngestRequest struct {
	Timestamp string                 `json:"timestamp"`
	Level     string                 `json:"level"`
	Event     string                 `json:"event"`
	Source    string                 `json:"source"`
	Category  string                 `json:"category"`
	Agent     string                 `json:"agent"`
	TraceID   string                 `json:"trace_id"`
	Details   map[string]interface{} `json:"details"`
}

type intentWindowExperimentRequest struct {
	Source                 string `json:"source"`
	OriginEventID          string `json:"origin_event_id"`
	CohortHandle           string `json:"cohort_handle"`
	WindowSize             *int   `json:"window_size"`
	TimelineLookbackHours  *int   `json:"timeline_lookback_hours"`
	TimelineLookaheadHours *int   `json:"timeline_lookahead_hours"`
}

type extractionRunRequest struct {
	Source         string `json:"source"`
	Mode           string `json:"mode"`
	EventID        string `json:"event_id"`
	OriginEventID  string `json:"origin_event_id"`
	CohortHandle   string `json:"cohort_handle"`
	RealtorUserID  string `json:"realtor_user_id"`
	SupabaseUserID string `json:"supabase_user_id"`
	WindowSize     *int   `json:"window_size"`
	Limit          *int   `json:"limit"`
	Persist        string `json:"persist"`
}

type flowRecognitionRunRequest struct {
	Source          string `json:"source"`
	Mode            string `json:"mode"`
	EventID         string `json:"event_id"`
	OriginEventID   string `json:"origin_event_id"`
	CohortHandle    string `json:"cohort_handle"`
	RealtorUserID   string `json:"realtor_user_id"`
	SupabaseUserID  string `json:"supabase_user_id"`
	ExtractionRunID string `json:"extraction_run_id"`
	WindowSize      *int   `json:"window_size"`
	Limit           *int   `json:"limit"`
}

type workflowUpdateRequest struct {
	Raw string `json:"raw"`
}

type uiSmokeRequest struct {
	Agent                 string `json:"agent"`
	ManualText            string `json:"manual_text"`
	ClassifierConcurrency *int   `json:"classifier_concurrency"`
	IntentSource          string `json:"intent_source"`
	IntentCohort          string `json:"intent_cohort"`
	IntentOrigin          string `json:"intent_origin"`
	IntentWindowSize      *int   `json:"intent_window_size"`
	ExtractionSource      string `json:"extraction_source"`
	ExtractionMode        string `json:"extraction_mode"`
	ExtractionCohort      string `json:"extraction_cohort"`
	ExtractionEvent       string `json:"extraction_event"`
	ExtractionRealtorID   string `json:"extraction_realtor_id"`
	ExtractionWindowSize  *int   `json:"extraction_window_size"`
	ExtractionLimit       *int   `json:"extraction_limit"`
	FlowSource            string `json:"flow_source"`
	FlowCohort            string `json:"flow_cohort"`
	FlowEvent             string `json:"flow_event"`
	FlowRealtorID         string `json:"flow_realtor_id"`
	FlowExtractionRunID   string `json:"flow_extraction_run_id"`
	FlowWindowSize        *int   `json:"flow_window_size"`
}

type uiSmokeControl struct {
	ID      string `json:"id"`
	Kind    string `json:"kind"`
	Value   string `json:"value"`
	OK      bool   `json:"ok"`
	Message string `json:"message,omitempty"`
}

type streamRegistry struct {
	mu      sync.RWMutex
	events  []Event
	clients map[int]chan Event
	nextID  int
}

var (
	recentEvents = streamRegistry{events: make([]Event, 0, maxRecentEvents), clients: make(map[int]chan Event)}
)

func (r *streamRegistry) add(evt Event) {
	r.mu.Lock()
	defer r.mu.Unlock()

	evt.Timestamp = strings.TrimSpace(evt.Timestamp)
	if evt.Timestamp == "" {
		evt.Timestamp = time.Now().UTC().Format(time.RFC3339Nano)
	}
	if evt.Level == "" {
		evt.Level = "info"
	}
	if evt.Source == "" {
		evt.Source = "orchestrator"
	}
	if evt.Event == "" {
		evt.Event = "unknown"
	}

	r.events = append(r.events, evt)
	if len(r.events) > maxRecentEvents {
		extra := len(r.events) - maxRecentEvents
		r.events = append([]Event(nil), r.events[extra:]...)
	}

	for id, ch := range r.clients {
		select {
		case ch <- evt:
		default:
			delete(r.clients, id)
			close(ch)
		}
	}
}

func (r *streamRegistry) snapshot() []Event {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Event, len(r.events))
	copy(out, r.events)
	return out
}

func (r *streamRegistry) addClient() (int, <-chan Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	ch := make(chan Event, 128)
	id := r.nextID
	r.nextID++
	r.clients[id] = ch
	return id, ch
}

func (r *streamRegistry) removeClient(id int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if ch, ok := r.clients[id]; ok {
		delete(r.clients, id)
		close(ch)
	}
}

func main() {
	cfg := loadConfig()

	mux := http.NewServeMux()
	mux.HandleFunc("/health", healthHandler)
	mux.HandleFunc("/api/openai/status", openAIStatusHandler)
	mux.HandleFunc("/agents", listAgentsHandler(cfg.AgentsRoot))
	mux.HandleFunc("/agents/run", runAgentHandler(cfg))
	mux.HandleFunc("/api/events", apiEventsHandler)
	mux.HandleFunc("/api/questions", apiQuestionsHandler(cfg))
	mux.HandleFunc("/api/ui/smoke", uiSmokeHandler)
	mux.HandleFunc("/events/stream", eventsStreamHandler)
	mux.HandleFunc("/events/ingest", ingestEventHandler)
	mux.HandleFunc("/api/experiments/intent-window", intentWindowExperimentHandler(cfg))
	mux.HandleFunc("/api/flow-recognition/run", flowRecognitionRunHandler(cfg))
	mux.HandleFunc("/api/flow-recognition/", flowRecognitionArtifactHandler)
	mux.HandleFunc("/api/flow-recognition", flowRecognitionListHandler)
	mux.HandleFunc("/api/adjacent-signals", adjacentSignalsHandler)
	mux.HandleFunc("/api/signal-crawl", signalCrawlHandler)
	mux.HandleFunc("/api/signals/plan", signalPlanHandler)
	mux.HandleFunc("/api/signals/estimate", labelingCostHandler)
	mux.HandleFunc("/api/supabase/status", supabaseStatusHandler)
	mux.HandleFunc("/api/postgres/status", postgresStatusHandler)
	mux.HandleFunc("/api/compliance-documents", complianceDocumentsHandler)
	mux.HandleFunc("/api/workflows", workflowsHandler)
	mux.HandleFunc("/api/extractions/run", extractionRunHandler(cfg))
	mux.HandleFunc("/api/extractions/catalog", extractionCatalogHandler)
	mux.HandleFunc("/api/extractions/", extractionArtifactHandler)
	mux.HandleFunc("/api/extractions", extractionListHandler)
	mux.HandleFunc("/.well-known/skills.md", skillsDocumentHandler)
	mux.Handle("/ui/", http.StripPrefix("/ui/", http.FileServer(http.Dir(cfg.WebUIDir))))
	mux.HandleFunc("/ui", webUIHandler(cfg.WebUIDir))
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" {
			http.Redirect(w, r, "/ui", http.StatusFound)
			return
		}
		writeError(w, http.StatusNotFound, "not_found", map[string]interface{}{"path": r.URL.Path})
	})

	log.Printf("starting orchestrator on %s with agents root %s", cfg.Address, cfg.AgentsRoot)
	if err := http.ListenAndServe(cfg.Address, mux); err != nil {
		log.Fatal(err)
	}
}

func loadConfig() Config {
	timeout := defaultRequestTimeout
	if v := strings.TrimSpace(os.Getenv("CT_REQUEST_TIMEOUT_MS")); v != "" {
		if parsed, err := parseIntOrZero(v); err == nil {
			timeout = parsed
		}
	}
	return Config{
		Address:          envOrDefault("CT_ADDRESS", defaultAddress),
		AgentsRoot:       envOrDefault("CT_AGENTS_ROOT", defaultAgentsRootPath()),
		WebUIDir:         envOrDefault("CT_WEBUI_DIR", defaultWebUIPath()),
		QuestionsPath:    strings.TrimSpace(os.Getenv("CT_CLASSIFIER_QUESTIONS_FILE")),
		RequestTimeoutMS: timeout,
	}
}

func defaultAgentsRootPath() string {
	if root, err := projectRoot(); err == nil {
		return filepath.Join(root, "agents")
	}
	return defaultAgentsRoot
}

func defaultWebUIPath() string {
	if root, err := projectRoot(); err == nil {
		candidate := filepath.Join(root, "services", "orchestrator", "webui")
		if _, err := os.Stat(candidate); err == nil {
			return candidate
		}
	}

	candidates := []string{
		"./services/orchestrator/webui",
		"./webui",
	}
	for _, candidate := range candidates {
		if _, err := os.Stat(candidate); err == nil {
			return candidate
		}
	}
	return candidates[0]
}

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func parseIntOrZero(value string) (int, error) {
	var parsed int
	_, err := fmt.Sscanf(value, "%d", &parsed)
	return parsed, err
}

func envIntOrDefault(key string, fallback int) int {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil || parsed <= 0 {
		return fallback
	}
	return parsed
}

func isCommunicationSource(source string, allowSupabase bool) bool {
	switch strings.ToLower(strings.TrimSpace(source)) {
	case "local", "fourpi", "closingthreads":
		return true
	case "supabase":
		return allowSupabase
	default:
		return false
	}
}

func healthHandler(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, healthResponse{
		Status: "ok",
		Time:   time.Now().UTC().Format(time.RFC3339Nano),
	})
}

func openAIStatusHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", map[string]interface{}{"method": r.Method})
		return
	}

	start := time.Now()
	baseURL := strings.TrimRight(envOrDefault("OPENAI_BASE_URL", envOrDefault("OPENAI_API_BASE", "https://api.openai.com/v1")), "/")
	apiKey := strings.TrimSpace(os.Getenv("OPENAI_API_KEY"))
	model := envOrDefault("OPENAI_MODEL", "gpt-4.1-mini")
	provider := openAIProvider(baseURL)
	payload := map[string]interface{}{
		"status":        "checking",
		"configured":    apiKey != "" || provider != "openai",
		"reachable":     false,
		"authenticated": false,
		"provider":      provider,
		"model":         model,
		"checked_at":    time.Now().UTC().Format(time.RFC3339Nano),
		"duration_ms":   int64(0),
	}
	defer func() {
		payload["duration_ms"] = time.Since(start).Milliseconds()
		writeJSON(w, http.StatusOK, payload)
	}()

	if provider == "openai" && apiKey == "" {
		payload["status"] = "not_configured"
		payload["message"] = "OPENAI_API_KEY is not configured."
		return
	}

	req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, baseURL+"/models", nil)
	if err != nil {
		payload["status"] = "error"
		payload["message"] = "The configured OpenAI base URL is invalid."
		return
	}
	req.Header.Set("Accept", "application/json")
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}

	client := http.Client{Timeout: 8 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		payload["status"] = "unreachable"
		payload["message"] = "Could not reach the configured OpenAI API endpoint."
		return
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
	payload["reachable"] = true
	payload["http_status"] = resp.StatusCode

	switch resp.StatusCode {
	case http.StatusOK:
		payload["status"] = "ok"
		payload["authenticated"] = true
		payload["message"] = "OpenAI API credentials accepted."
	case http.StatusUnauthorized:
		payload["status"] = "auth_failed"
		payload["message"] = "OpenAI rejected the configured API key."
	case http.StatusForbidden:
		payload["status"] = "permission_denied"
		payload["message"] = "OpenAI denied this API status check for the configured credential."
	case http.StatusTooManyRequests:
		payload["status"] = "rate_limited"
		payload["authenticated"] = true
		payload["message"] = "OpenAI is reachable, but the API is currently rate limited."
	default:
		payload["status"] = "error"
		payload["message"] = fmt.Sprintf("OpenAI status check returned HTTP %d.", resp.StatusCode)
	}
}

func openAIProvider(baseURL string) string {
	parsed, err := url.Parse(baseURL)
	if err == nil && strings.EqualFold(parsed.Hostname(), "api.openai.com") {
		return "openai"
	}
	return "openai_compatible"
}

func listAgentsHandler(agentsRoot string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", map[string]interface{}{"method": r.Method})
			return
		}
		agents, err := discoverAgents(agentsRoot)
		if err != nil {
			writeError(w, http.StatusInternalServerError, "agent_discovery_failed", map[string]interface{}{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]interface{}{"agents": agents})
	}
}

func apiEventsHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", map[string]interface{}{"method": r.Method})
		return
	}
	limit := maxRecentEvents
	if value := strings.TrimSpace(r.URL.Query().Get("limit")); value != "" {
		if parsed, err := strconv.Atoi(value); err == nil && parsed > 0 {
			if parsed > maxRecentEvents {
				parsed = maxRecentEvents
			}
			limit = parsed
		}
	}
	all := recentEvents.snapshot()
	if len(all) > limit {
		all = all[len(all)-limit:]
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{"count": len(all), "events": all})
}

func apiQuestionsHandler(cfg Config) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", map[string]interface{}{"method": r.Method})
			return
		}
		questions, source, err := loadQuestionSpecs(cfg)
		if err != nil {
			writeError(w, http.StatusInternalServerError, "questions_load_failed", map[string]interface{}{"error": err.Error()})
			return
		}
		stats := questionSourceStats(source, len(questions))
		writeJSON(w, http.StatusOK, map[string]interface{}{
			"count":         len(questions),
			"prompt_count":  len(questions),
			"total_count":   stats.Total,
			"derived_count": stats.Derived,
			"source":        source,
			"questions":     questions,
		})
	}
}

func uiSmokeHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", map[string]interface{}{"method": r.Method})
		return
	}

	var req uiSmokeRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", map[string]interface{}{"error": err.Error()})
		return
	}

	agent := strings.TrimSpace(req.Agent)
	intentSource := strings.ToLower(strings.TrimSpace(req.IntentSource))
	extractionSource := strings.ToLower(strings.TrimSpace(req.ExtractionSource))
	extractionMode := strings.ToLower(strings.TrimSpace(req.ExtractionMode))
	manualText := strings.TrimSpace(req.ManualText)
	flowSource := strings.ToLower(strings.TrimSpace(req.FlowSource))

	var problems []string
	if agent == "" || !strings.Contains(agent, "/") {
		problems = append(problems, "agentSelect must use category/agent")
	}
	if !isCommunicationSource(intentSource, false) {
		problems = append(problems, "intentSource must be local, fourpi, or closingthreads")
	}
	if req.IntentWindowSize == nil {
		problems = append(problems, "intentWindowSize is required")
	} else if *req.IntentWindowSize < 0 || *req.IntentWindowSize > 20 {
		problems = append(problems, "intentWindowSize must be between 0 and 20")
	}
	if req.ClassifierConcurrency == nil {
		problems = append(problems, "classifierConcurrency is required")
	} else if *req.ClassifierConcurrency < 1 || *req.ClassifierConcurrency > 16 {
		problems = append(problems, "classifierConcurrency must be between 1 and 16")
	}
	if !isCommunicationSource(extractionSource, true) {
		problems = append(problems, "extractionSource must be local, fourpi, closingthreads, or supabase")
	}
	if extractionMode != "single" && extractionMode != "window" && extractionMode != "batch" {
		problems = append(problems, "extractionMode must be single, window, or batch")
	}
	if req.ExtractionWindowSize == nil {
		problems = append(problems, "extractionWindowSize is required")
	} else if *req.ExtractionWindowSize < 0 || *req.ExtractionWindowSize > 20 {
		problems = append(problems, "extractionWindowSize must be between 0 and 20")
	}
	if req.ExtractionLimit == nil {
		problems = append(problems, "extractionLimit is required")
	} else if *req.ExtractionLimit < 1 || *req.ExtractionLimit > 200 {
		problems = append(problems, "extractionLimit must be between 1 and 200")
	}
	if !isCommunicationSource(flowSource, true) {
		problems = append(problems, "flowSource must be local, fourpi, closingthreads, or supabase")
	}
	if req.FlowWindowSize == nil {
		problems = append(problems, "flowWindowSize is required")
	} else if *req.FlowWindowSize < 1 || *req.FlowWindowSize > 20 {
		problems = append(problems, "flowWindowSize must be between 1 and 20")
	}
	if len(problems) > 0 {
		writeError(w, http.StatusBadRequest, "ui_smoke_failed", map[string]interface{}{"problems": problems})
		return
	}

	controls := []uiSmokeControl{
		{ID: "questionSearch", Kind: "input", OK: true},
		{ID: "sampleMessage", Kind: "textarea", Value: manualText, OK: true},
		{ID: "costEmails", Kind: "input", OK: true, Message: "covered by /api/signals/estimate"},
		{ID: "costSMS", Kind: "input", OK: true, Message: "covered by /api/signals/estimate"},
		{ID: "costQuestions", Kind: "input", OK: true, Message: "covered by /api/signals/estimate"},
		{ID: "costRetry", Kind: "input", OK: true, Message: "covered by /api/signals/estimate"},
		{ID: "costEmailTokens", Kind: "input", OK: true, Message: "covered by /api/signals/estimate"},
		{ID: "costSMSTokens", Kind: "input", OK: true, Message: "covered by /api/signals/estimate"},
		{ID: "costOverhead", Kind: "input", OK: true, Message: "covered by /api/signals/estimate"},
		{ID: "costUseObserved", Kind: "input", OK: true, Message: "covered by /api/signals/estimate"},
		{ID: "workflowYamlEditor", Kind: "textarea", OK: true, Message: "covered by /api/workflows"},
	}

	writeJSON(w, http.StatusOK, map[string]interface{}{
		"status":     "ok",
		"checked_at": time.Now().UTC().Format(time.RFC3339Nano),
		"count":      len(controls),
		"controls":   controls,
	})
}

func eventsStreamHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", map[string]interface{}{"method": r.Method})
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "stream_unsupported", nil)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	id, ch := recentEvents.addClient()
	defer recentEvents.removeClient(id)

	fmt.Fprintf(w, ": connected\n\n")
	flusher.Flush()

	for _, evt := range recentEvents.snapshot() {
		fmt.Fprintf(w, "event: event\n")
		fmt.Fprintf(w, "data: %s\n\n", mustJSON(evt))
		flusher.Flush()
	}

	keepalive := time.NewTicker(25 * time.Second)
	defer keepalive.Stop()

	for {
		select {
		case evt, ok := <-ch:
			if !ok {
				return
			}
			fmt.Fprintf(w, "event: event\n")
			fmt.Fprintf(w, "data: %s\n\n", mustJSON(evt))
			flusher.Flush()
		case <-keepalive.C:
			fmt.Fprintf(w, ": keepalive\n\n")
			flusher.Flush()
		case <-r.Context().Done():
			return
		}
	}
}

func ingestEventHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", map[string]interface{}{"method": r.Method})
		return
	}
	var req eventIngestRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", map[string]interface{}{"error": err.Error()})
		return
	}

	event := Event{
		Timestamp: strings.TrimSpace(req.Timestamp),
		Level:     strings.TrimSpace(req.Level),
		Source:    strings.TrimSpace(req.Source),
		Event:     strings.TrimSpace(req.Event),
		Category:  strings.TrimSpace(req.Category),
		Agent:     strings.TrimSpace(req.Agent),
		TraceID:   strings.TrimSpace(req.TraceID),
		Details:   req.Details,
	}
	emit(event)
	writeJSON(w, http.StatusCreated, map[string]interface{}{"status": "ok"})
}

func intentWindowExperimentHandler(cfg Config) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", map[string]interface{}{"method": r.Method})
			return
		}

		var req intentWindowExperimentRequest
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			writeError(w, http.StatusBadRequest, "body_read_failed", map[string]interface{}{"error": err.Error()})
			return
		}
		if strings.TrimSpace(string(body)) != "" {
			if err := json.Unmarshal(body, &req); err != nil {
				writeError(w, http.StatusBadRequest, "invalid_json", map[string]interface{}{"error": err.Error()})
				return
			}
		}

		source := strings.ToLower(strings.TrimSpace(req.Source))
		if source == "" {
			source = "closingthreads"
		}
		if !isCommunicationSource(source, false) {
			writeError(w, http.StatusBadRequest, "invalid_source", map[string]interface{}{"source": req.Source})
			return
		}

		root, err := projectRoot()
		if err != nil {
			writeError(w, http.StatusInternalServerError, "project_root_not_found", map[string]interface{}{"error": err.Error()})
			return
		}
		scriptPath := filepath.Join(root, "experiments", "intent-windows", "run.py")
		if _, err := os.Stat(scriptPath); err != nil {
			writeError(w, http.StatusInternalServerError, "experiment_runner_not_found", map[string]interface{}{"path": scriptPath, "error": err.Error()})
			return
		}

		timeoutMS := envIntOrDefault("CT_EXPERIMENT_TIMEOUT_MS", 900000)
		ctx, cancel := context.WithTimeout(r.Context(), time.Duration(timeoutMS)*time.Millisecond)
		defer cancel()

		traceID := newTraceID()
		emit(Event{Timestamp: time.Now().UTC().Format(time.RFC3339Nano), Level: "info", Source: "orchestrator", TraceID: traceID, Event: "intent_window_experiment_requested", Details: map[string]interface{}{
			"source":          source,
			"origin_event_id": strings.TrimSpace(req.OriginEventID),
			"cohort_handle":   strings.TrimSpace(req.CohortHandle),
			"window_size":     req.WindowSize,
		}})

		cmd := exec.CommandContext(ctx, "python3", scriptPath, "--json")
		cmd.Dir = root
		cmd.Env = buildIntentWindowEnv(r, cfg, source, req)

		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		start := time.Now()
		err = cmd.Run()
		durationMS := time.Since(start).Milliseconds()
		stdoutText := strings.TrimSpace(stdout.String())
		stderrText := strings.TrimSpace(stderr.String())
		if err != nil {
			if ctx.Err() == context.DeadlineExceeded {
				writeError(w, http.StatusGatewayTimeout, "experiment_timed_out", map[string]interface{}{"timeout_ms": timeoutMS})
				return
			}
			emit(Event{Timestamp: time.Now().UTC().Format(time.RFC3339Nano), Level: "error", Source: "orchestrator", TraceID: traceID, Event: "intent_window_experiment_failed", Details: map[string]interface{}{
				"duration_ms": durationMS,
				"stderr":      stderrText,
				"stdout":      stdoutText,
				"error":       err.Error(),
			}})
			writeError(w, http.StatusBadRequest, "experiment_failed", map[string]interface{}{"error": err.Error(), "stdout": stdoutText, "stderr": stderrText})
			return
		}

		var payload json.RawMessage
		if err := json.Unmarshal([]byte(stdoutText), &payload); err != nil {
			writeError(w, http.StatusInternalServerError, "experiment_invalid_output", map[string]interface{}{"stdout": stdoutText, "stderr": stderrText, "error": err.Error()})
			return
		}
		emit(Event{Timestamp: time.Now().UTC().Format(time.RFC3339Nano), Level: "success", Source: "orchestrator", TraceID: traceID, Event: "intent_window_experiment_completed", Details: map[string]interface{}{
			"duration_ms": durationMS,
		}})
		writeJSON(w, http.StatusOK, payload)
	}
}

func extractionRunHandler(cfg Config) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", map[string]interface{}{"method": r.Method})
			return
		}

		var req extractionRunRequest
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			writeError(w, http.StatusBadRequest, "body_read_failed", map[string]interface{}{"error": err.Error()})
			return
		}
		if strings.TrimSpace(string(body)) != "" {
			if err := json.Unmarshal(body, &req); err != nil {
				writeError(w, http.StatusBadRequest, "invalid_json", map[string]interface{}{"error": err.Error()})
				return
			}
		}

		source := strings.ToLower(strings.TrimSpace(req.Source))
		if source == "" {
			source = "closingthreads"
		}
		if !isCommunicationSource(source, true) {
			writeError(w, http.StatusBadRequest, "invalid_source", map[string]interface{}{"source": req.Source})
			return
		}
		mode := strings.ToLower(strings.TrimSpace(req.Mode))
		if mode == "" {
			mode = "window"
		}
		if mode != "single" && mode != "window" && mode != "batch" {
			writeError(w, http.StatusBadRequest, "invalid_mode", map[string]interface{}{"mode": req.Mode})
			return
		}
		if req.WindowSize != nil && (*req.WindowSize < 0 || *req.WindowSize > 20) {
			writeError(w, http.StatusBadRequest, "invalid_window_size", map[string]interface{}{"window_size": *req.WindowSize})
			return
		}
		if req.Limit != nil && (*req.Limit < 1 || *req.Limit > 200) {
			writeError(w, http.StatusBadRequest, "invalid_limit", map[string]interface{}{"limit": *req.Limit})
			return
		}
		persist := strings.ToLower(strings.TrimSpace(req.Persist))
		if persist == "" {
			persist = "artifact"
		}
		if persist != "artifact" && persist != "none" && persist != "event_raw" {
			writeError(w, http.StatusBadRequest, "invalid_persist", map[string]interface{}{"persist": req.Persist})
			return
		}

		root, err := projectRoot()
		if err != nil {
			writeError(w, http.StatusInternalServerError, "project_root_not_found", map[string]interface{}{"error": err.Error()})
			return
		}
		scriptPath := filepath.Join(root, "experiments", "extractions", "run.py")
		if _, err := os.Stat(scriptPath); err != nil {
			writeError(w, http.StatusInternalServerError, "extraction_runner_not_found", map[string]interface{}{"path": scriptPath, "error": err.Error()})
			return
		}

		timeoutMS := envIntOrDefault("CT_EXTRACTION_TIMEOUT_MS", 900000)
		ctx, cancel := context.WithTimeout(r.Context(), time.Duration(timeoutMS)*time.Millisecond)
		defer cancel()

		traceID := newTraceID()
		emit(Event{Timestamp: time.Now().UTC().Format(time.RFC3339Nano), Level: "info", Source: "orchestrator", TraceID: traceID, Event: "extraction_requested", Details: map[string]interface{}{
			"source":        source,
			"mode":          mode,
			"origin_event":  strings.TrimSpace(firstNonEmpty(req.OriginEventID, req.EventID)),
			"cohort_handle": strings.TrimSpace(req.CohortHandle),
			"realtor_user":  strings.TrimSpace(firstNonEmpty(req.RealtorUserID, req.SupabaseUserID)),
			"window_size":   req.WindowSize,
			"limit":         req.Limit,
		}})

		cmd := exec.CommandContext(ctx, "python3", scriptPath, "--json")
		cmd.Dir = root
		cmd.Env = buildExtractionEnv(r, cfg, source, mode, persist, req)

		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		start := time.Now()
		err = cmd.Run()
		durationMS := time.Since(start).Milliseconds()
		stdoutText := strings.TrimSpace(stdout.String())
		stderrText := strings.TrimSpace(stderr.String())
		if err != nil {
			if ctx.Err() == context.DeadlineExceeded {
				writeError(w, http.StatusGatewayTimeout, "extraction_timed_out", map[string]interface{}{"timeout_ms": timeoutMS})
				return
			}
			emit(Event{Timestamp: time.Now().UTC().Format(time.RFC3339Nano), Level: "error", Source: "orchestrator", TraceID: traceID, Event: "extraction_failed", Details: map[string]interface{}{
				"duration_ms": durationMS,
				"stderr":      stderrText,
				"stdout":      stdoutText,
				"error":       err.Error(),
			}})
			writeError(w, http.StatusBadRequest, "extraction_failed", map[string]interface{}{"error": err.Error(), "stdout": stdoutText, "stderr": stderrText})
			return
		}

		var payload json.RawMessage
		if err := json.Unmarshal([]byte(stdoutText), &payload); err != nil {
			writeError(w, http.StatusInternalServerError, "extraction_invalid_output", map[string]interface{}{"stdout": stdoutText, "stderr": stderrText, "error": err.Error()})
			return
		}
		emit(Event{Timestamp: time.Now().UTC().Format(time.RFC3339Nano), Level: "success", Source: "orchestrator", TraceID: traceID, Event: "extraction_completed", Details: map[string]interface{}{
			"duration_ms": durationMS,
		}})
		writeJSON(w, http.StatusOK, payload)
	}
}

// Skill: recognize_flow
// Purpose: Map stored matrix labels to seller, buyer, landlord, or tenant timeline stages and recommend-only workflow actions.
// Endpoint: POST /api/flow-recognition/run
// Input: A ClosingThreads extraction source, optional event or cohort scope, and an optional saved extraction run.
// Output: Timeline candidates, evidence, conflicts, watch signals, document recommendations, and workflow recommendations.
// SideEffects: Writes a flow-recognition artifact; it does not execute any recommended workflow or tool.
func flowRecognitionRunHandler(cfg Config) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", map[string]interface{}{"method": r.Method})
			return
		}

		var req flowRecognitionRunRequest
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			writeError(w, http.StatusBadRequest, "body_read_failed", map[string]interface{}{"error": err.Error()})
			return
		}
		if strings.TrimSpace(string(body)) != "" {
			if err := json.Unmarshal(body, &req); err != nil {
				writeError(w, http.StatusBadRequest, "invalid_json", map[string]interface{}{"error": err.Error()})
				return
			}
		}

		source := strings.ToLower(strings.TrimSpace(req.Source))
		if source == "" {
			source = "closingthreads"
		}
		if !isCommunicationSource(source, true) {
			writeError(w, http.StatusBadRequest, "invalid_source", map[string]interface{}{"source": req.Source})
			return
		}
		mode := strings.ToLower(strings.TrimSpace(req.Mode))
		if mode != "" && mode != "single" && mode != "window" && mode != "batch" {
			writeError(w, http.StatusBadRequest, "invalid_mode", map[string]interface{}{"mode": req.Mode})
			return
		}
		if req.WindowSize != nil && (*req.WindowSize < 1 || *req.WindowSize > 20) {
			writeError(w, http.StatusBadRequest, "invalid_window_size", map[string]interface{}{"window_size": *req.WindowSize})
			return
		}
		if req.Limit != nil && (*req.Limit < 1 || *req.Limit > 200) {
			writeError(w, http.StatusBadRequest, "invalid_limit", map[string]interface{}{"limit": *req.Limit})
			return
		}

		root, err := projectRoot()
		if err != nil {
			writeError(w, http.StatusInternalServerError, "project_root_not_found", map[string]interface{}{"error": err.Error()})
			return
		}
		scriptPath := filepath.Join(root, "experiments", "flow-recognition", "run.py")
		if _, err := os.Stat(scriptPath); err != nil {
			writeError(w, http.StatusInternalServerError, "flow_recognition_runner_not_found", map[string]interface{}{"path": scriptPath, "error": err.Error()})
			return
		}

		timeoutMS := envIntOrDefault("CT_FLOW_RECOGNITION_TIMEOUT_MS", 1200000)
		ctx, cancel := context.WithTimeout(r.Context(), time.Duration(timeoutMS)*time.Millisecond)
		defer cancel()

		traceID := newTraceID()
		emit(Event{Timestamp: time.Now().UTC().Format(time.RFC3339Nano), Level: "info", Source: "orchestrator", TraceID: traceID, Event: "flow_recognition_requested", Details: map[string]interface{}{
			"source":            source,
			"mode":              mode,
			"origin_event":      strings.TrimSpace(firstNonEmpty(req.OriginEventID, req.EventID)),
			"cohort_handle":     strings.TrimSpace(req.CohortHandle),
			"realtor_user":      strings.TrimSpace(firstNonEmpty(req.RealtorUserID, req.SupabaseUserID)),
			"extraction_run_id": strings.TrimSpace(req.ExtractionRunID),
			"window_size":       req.WindowSize,
			"limit":             req.Limit,
		}})

		cmd := exec.CommandContext(ctx, pythonExecutable(), scriptPath, "--json")
		cmd.Dir = root
		cmd.Env = buildFlowRecognitionEnv(r, cfg, source, req)

		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		start := time.Now()
		err = cmd.Run()
		durationMS := time.Since(start).Milliseconds()
		stdoutText := strings.TrimSpace(stdout.String())
		stderrText := strings.TrimSpace(stderr.String())
		if err != nil {
			if ctx.Err() == context.DeadlineExceeded {
				writeError(w, http.StatusGatewayTimeout, "flow_recognition_timed_out", map[string]interface{}{"timeout_ms": timeoutMS})
				return
			}
			emit(Event{Timestamp: time.Now().UTC().Format(time.RFC3339Nano), Level: "error", Source: "orchestrator", TraceID: traceID, Event: "flow_recognition_failed", Details: map[string]interface{}{
				"duration_ms": durationMS,
				"stderr":      stderrText,
				"stdout":      stdoutText,
				"error":       err.Error(),
			}})
			writeError(w, http.StatusBadRequest, "flow_recognition_failed", map[string]interface{}{"error": err.Error(), "stdout": stdoutText, "stderr": stderrText})
			return
		}

		var payload json.RawMessage
		if err := json.Unmarshal([]byte(stdoutText), &payload); err != nil {
			writeError(w, http.StatusInternalServerError, "flow_recognition_invalid_output", map[string]interface{}{"stdout": stdoutText, "stderr": stderrText, "error": err.Error()})
			return
		}
		emit(Event{Timestamp: time.Now().UTC().Format(time.RFC3339Nano), Level: "success", Source: "orchestrator", TraceID: traceID, Event: "flow_recognition_completed", Details: map[string]interface{}{
			"duration_ms": durationMS,
		}})
		writeJSON(w, http.StatusOK, payload)
	}
}

func flowRecognitionListHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", map[string]interface{}{"method": r.Method})
		return
	}
	dir, err := flowRecognitionArtifactDir()
	if err != nil {
		writeError(w, http.StatusInternalServerError, "project_root_not_found", map[string]interface{}{"error": err.Error()})
		return
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			writeJSON(w, http.StatusOK, map[string]interface{}{"count": 0, "runs": []interface{}{}})
			return
		}
		writeError(w, http.StatusInternalServerError, "flow_recognition_list_failed", map[string]interface{}{"error": err.Error()})
		return
	}
	type summary struct {
		RunID       string `json:"run_id"`
		CreatedAt   string `json:"created_at"`
		StartedAt   string `json:"started_at,omitempty"`
		FinishedAt  string `json:"finished_at,omitempty"`
		DurationMS  int64  `json:"duration_ms,omitempty"`
		Source      string `json:"source"`
		ResultCount int    `json:"result_count"`
	}
	runs := make([]summary, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			continue
		}
		var payload struct {
			RunID      string            `json:"run_id"`
			CreatedAt  string            `json:"created_at"`
			StartedAt  string            `json:"started_at"`
			FinishedAt string            `json:"finished_at"`
			DurationMS int64             `json:"duration_ms"`
			Source     string            `json:"source"`
			Results    []json.RawMessage `json:"results"`
		}
		if err := json.Unmarshal(data, &payload); err != nil || strings.TrimSpace(payload.RunID) == "" {
			continue
		}
		runs = append(runs, summary{
			RunID:       payload.RunID,
			CreatedAt:   payload.CreatedAt,
			StartedAt:   payload.StartedAt,
			FinishedAt:  payload.FinishedAt,
			DurationMS:  payload.DurationMS,
			Source:      payload.Source,
			ResultCount: len(payload.Results),
		})
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{"count": len(runs), "runs": runs})
}

func flowRecognitionArtifactHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", map[string]interface{}{"method": r.Method})
		return
	}
	runID := strings.Trim(strings.TrimPrefix(r.URL.Path, "/api/flow-recognition/"), "/")
	if runID == "" || strings.Contains(runID, "/") || strings.Contains(runID, "..") {
		writeError(w, http.StatusBadRequest, "invalid_run_id", map[string]interface{}{"run_id": runID})
		return
	}
	if strings.HasSuffix(runID, ".json") {
		runID = strings.TrimSuffix(runID, ".json")
	}
	dir, err := flowRecognitionArtifactDir()
	if err != nil {
		writeError(w, http.StatusInternalServerError, "project_root_not_found", map[string]interface{}{"error": err.Error()})
		return
	}
	path := filepath.Join(dir, runID+".json")
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			writeError(w, http.StatusNotFound, "flow_recognition_not_found", map[string]interface{}{"run_id": runID})
			return
		}
		writeError(w, http.StatusInternalServerError, "flow_recognition_read_failed", map[string]interface{}{"error": err.Error()})
		return
	}
	var payload json.RawMessage
	if err := json.Unmarshal(data, &payload); err != nil {
		writeError(w, http.StatusInternalServerError, "flow_recognition_invalid_artifact", map[string]interface{}{"run_id": runID, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, payload)
}

func adjacentSignalsHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", map[string]interface{}{"method": r.Method})
		return
	}
	artifact, path, err := loadAdjacentFlowArtifact(strings.TrimSpace(r.URL.Query().Get("run_id")))
	if err != nil {
		writeError(w, http.StatusInternalServerError, "adjacent_signal_load_failed", map[string]interface{}{"error": err.Error()})
		return
	}
	if artifact == nil {
		writeJSON(w, http.StatusOK, map[string]interface{}{
			"status":  "empty",
			"message": "No saved flow-recognition runs are available yet.",
			"summary": map[string]interface{}{
				"row_count":        0,
				"signal_row_count": 0,
				"flows":            map[string]int{"sell": 0, "buy": 0, "lease_out": 0, "lease_in": 0},
			},
			"signals": []interface{}{},
		})
		return
	}

	signals, summary := buildAdjacentSignalSummary(artifact)
	if questionCount := extractionQuestionCount(artifact); questionCount > 0 {
		summary["question_count"] = questionCount
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"status":                      "ok",
		"run_id":                      firstString(artifact["run_id"]),
		"created_at":                  firstString(artifact["created_at"]),
		"source":                      firstString(artifact["source"]),
		"mode":                        firstString(artifact["mode"]),
		"artifact_path":               path,
		"extraction_run_id":           firstString(artifact["extraction_run_id"]),
		"extraction_source_freshness": mapOrEmpty(artifact["extraction_source_freshness"]),
		"coverage":                    adjacentCoverageStatus(artifact, summary),
		"summary":                     summary,
		"signals":                     signals,
	})
}

type signalCrawlOptions struct {
	Radius            int
	PositiveThreshold int
	OriginEventID     string
	Policy            *signalPolicy
}

func signalCrawlHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", map[string]interface{}{"method": r.Method})
		return
	}
	policy, err := loadSignalPolicy()
	if err != nil {
		writeError(w, http.StatusInternalServerError, "signal_policy_load_failed", map[string]interface{}{"error": err.Error()})
		return
	}
	options := signalCrawlOptions{OriginEventID: strings.TrimSpace(r.URL.Query().Get("origin_event_id")), Policy: &policy}
	artifact, path, err := loadAdjacentFlowArtifact(strings.TrimSpace(r.URL.Query().Get("run_id")))
	if err != nil {
		writeError(w, http.StatusInternalServerError, "signal_crawl_load_failed", map[string]interface{}{"error": err.Error()})
		return
	}
	if artifact == nil {
		writeJSON(w, http.StatusOK, map[string]interface{}{
			"status":  "empty",
			"message": "No saved flow-recognition runs are available yet.",
			"summary": map[string]interface{}{
				"origin_count":          0,
				"useful_neighbor_count": 0,
				"routes":                trafficRouteCounts(),
			},
			"crawls": []interface{}{},
		})
		return
	}

	sourceEvents, sourceStatus := fetchSignalCrawlSourceEvents(artifact, policy.Adjacency.ExpandedRadius)
	crawls, summary := buildSignalCrawlSummary(artifact, options, sourceEvents)
	summary["source_neighbor_count"] = len(sourceEvents)
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"status":            "ok",
		"run_id":            firstString(artifact["run_id"]),
		"created_at":        firstString(artifact["created_at"]),
		"source":            firstString(artifact["source"]),
		"mode":              firstString(artifact["mode"]),
		"artifact_path":     path,
		"extraction_run_id": firstString(artifact["extraction_run_id"]),
		"options":           signalPolicyPayload(policy),
		"source_status":     sourceStatus,
		"summary":           summary,
		"crawls":            crawls,
		"notice":            "Recommend-only: the traffic cop did not execute buyer, seller, landlord, or tenant flows.",
	})
}

func loadAdjacentFlowArtifact(runID string) (map[string]interface{}, string, error) {
	dir, err := flowRecognitionArtifactDir()
	if err != nil {
		return nil, "", err
	}
	if runID != "" {
		if strings.Contains(runID, "/") || strings.Contains(runID, "..") {
			return nil, "", fmt.Errorf("invalid run_id: %s", runID)
		}
		runID = strings.TrimSuffix(runID, ".json")
		path := filepath.Join(dir, runID+".json")
		artifact, err := readFlowArtifactMap(path)
		return artifact, path, err
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, "", nil
		}
		return nil, "", err
	}
	var bestArtifact map[string]interface{}
	var bestPath string
	var bestKey string
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		artifact, err := readFlowArtifactMap(path)
		if err != nil || firstString(artifact["run_id"]) == "" {
			continue
		}
		key := firstString(artifact["created_at"])
		if key == "" {
			if info, err := entry.Info(); err == nil {
				key = info.ModTime().UTC().Format(time.RFC3339Nano)
			}
		}
		if bestArtifact == nil || key > bestKey {
			bestArtifact = artifact
			bestPath = path
			bestKey = key
		}
	}
	return bestArtifact, bestPath, nil
}

func readFlowArtifactMap(path string) (map[string]interface{}, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var artifact map[string]interface{}
	if err := json.Unmarshal(data, &artifact); err != nil {
		return nil, err
	}
	return artifact, nil
}

func buildAdjacentSignalSummary(artifact map[string]interface{}) ([]map[string]interface{}, map[string]interface{}) {
	rows := mapSlice(artifact["results"])
	flowCounts := map[string]int{"sell": 0, "buy": 0, "lease_out": 0, "lease_in": 0}
	signals := make([]map[string]interface{}, 0)
	suppressedCount := 0
	conflictCount := 0
	workflowCount := 0
	watchCount := 0
	for index, row := range rows {
		suppressionReasons := stringSlice(row["suppression_reasons"])
		conflicts := stringSlice(row["conflicts"])
		if len(suppressionReasons) > 0 {
			suppressedCount++
		}
		if len(conflicts) > 0 {
			conflictCount++
		}
		workflowCount += len(interfaceSlice(row["workflow_recommendations"]))
		watchCount += len(interfaceSlice(row["watch_signals"]))

		flow, confidence, evidence := topCandidateFlow(row)
		if flow == "" {
			flow = firstString(row["selected_flow"])
		}
		hasPositiveSignal := flow != "" || len(interfaceSlice(row["workflow_recommendations"])) > 0 || len(interfaceSlice(row["watch_signals"])) > 0
		if !hasPositiveSignal || len(suppressionReasons) > 0 {
			continue
		}
		if _, ok := flowCounts[flow]; ok {
			flowCounts[flow]++
		}
		stage := firstString(row["selected_stage"])
		if stage == "" {
			stage = topStage(row, flow)
		}
		signals = append(signals, map[string]interface{}{
			"event_id":                      firstString(row["event_id"]),
			"row_index":                     row["row_index"],
			"window_index":                  row["window_index"],
			"flow":                          flow,
			"stage":                         stage,
			"confidence":                    confidence,
			"subject":                       firstString(row["subject"]),
			"from_handle":                   firstString(row["from_handle"]),
			"to_handle":                     firstString(row["to_handle"]),
			"contact_handle":                firstString(row["contact_handle"]),
			"occurred_at":                   firstString(row["occurred_at"]),
			"positive_labels":               stringSlice(row["positive_labels"]),
			"evidence_labels":               evidence,
			"workflow_recommendation_count": len(interfaceSlice(row["workflow_recommendations"])),
			"watch_signal_count":            len(interfaceSlice(row["watch_signals"])),
			"blockers":                      conflicts,
			"adjacent_emails":               adjacentRows(rows, index),
		})
	}
	return signals, map[string]interface{}{
		"row_count":                     len(rows),
		"signal_row_count":              len(signals),
		"suppressed_row_count":          suppressedCount,
		"conflict_row_count":            conflictCount,
		"workflow_recommendation_count": workflowCount,
		"watch_signal_count":            watchCount,
		"flows":                         flowCounts,
	}
}

func adjacentRows(rows []map[string]interface{}, index int) []map[string]interface{} {
	items := make([]map[string]interface{}, 0, 3)
	for offset := -1; offset <= 1; offset++ {
		rowIndex := index + offset
		if rowIndex < 0 || rowIndex >= len(rows) {
			continue
		}
		relation := "current"
		if offset < 0 {
			relation = "previous"
		} else if offset > 0 {
			relation = "next"
		}
		row := rows[rowIndex]
		flow, confidence, evidence := topCandidateFlow(row)
		if flow == "" {
			flow = firstString(row["selected_flow"])
		}
		items = append(items, map[string]interface{}{
			"relation":          relation,
			"event_id":          firstString(row["event_id"]),
			"context_event_ids": stringSlice(row["context_event_ids"]),
			"row_index":         row["row_index"],
			"window_index":      row["window_index"],
			"subject":           firstString(row["subject"]),
			"from_handle":       firstString(row["from_handle"]),
			"to_handle":         firstString(row["to_handle"]),
			"contact_handle":    firstString(row["contact_handle"]),
			"occurred_at":       firstString(row["occurred_at"]),
			"selected_flow":     flow,
			"selected_stage":    firstString(row["selected_stage"]),
			"confidence":        confidence,
			"positive_labels":   stringSlice(row["positive_labels"]),
			"evidence_labels":   evidence,
			"suppressed":        len(stringSlice(row["suppression_reasons"])) > 0,
			"conflicts":         stringSlice(row["conflicts"]),
		})
	}
	return items
}

func buildSignalCrawlSummary(artifact map[string]interface{}, options signalCrawlOptions, sourceEvents []map[string]interface{}) ([]map[string]interface{}, map[string]interface{}) {
	policy := defaultSignalPolicy()
	if options.Policy != nil {
		policy = *options.Policy
	} else {
		if options.PositiveThreshold > 0 {
			policy.TriggerScore = float64(options.PositiveThreshold)
		}
		if options.Radius > 0 {
			policy.Adjacency.ExpandedRadius = options.Radius
		}
	}
	rows := mergeSignalCrawlMessages(mapSlice(artifact["results"]), sourceEvents)
	crawls, summary, err := planSignalDrift(rows, options.OriginEventID, policy)
	if err != nil {
		return []map[string]interface{}{}, map[string]interface{}{"row_count": len(rows), "origin_count": 0, "error": err.Error(), "routes": trafficRouteCounts()}
	}
	usefulCount := 0
	rejectedCount := 0
	for _, crawl := range crawls {
		usefulCount += len(mapSlice(crawl["useful_neighbors"]))
		rejectedCount += len(mapSlice(crawl["rejected_neighbors"]))
	}
	summary["row_count"] = len(rows)
	summary["triggered_row_count"] = len(crawls)
	summary["useful_neighbor_count"] = usefulCount
	summary["rejected_neighbor_count"] = rejectedCount
	return crawls, summary
}

func trafficCopRoute(row map[string]interface{}) map[string]interface{} {
	candidates := mapSlice(row["candidate_flows"])
	if len(candidates) == 0 {
		flow := firstString(row["selected_flow"])
		if flow == "" {
			return map[string]interface{}{
				"route":            "uncertain",
				"confidence":       0,
				"candidate_routes": []interface{}{},
				"next_step":        "human_review",
				"reason":           "No candidate flow was detected.",
			}
		}
		return map[string]interface{}{
			"route":            trafficRouteForFlow(flow),
			"confidence":       0,
			"candidate_routes": []interface{}{trafficRouteForFlow(flow)},
			"next_step":        trafficNextStep(trafficRouteForFlow(flow)),
			"reason":           "Route inferred from selected flow.",
		}
	}
	top := candidates[0]
	topFlow := firstString(top["flow"])
	topRoute := trafficRouteForFlow(topFlow)
	topConfidence := floatFrom(top["confidence"])
	candidateRoutes := []interface{}{topRoute}
	ambiguous := false
	if len(candidates) > 1 {
		second := candidates[1]
		secondRoute := trafficRouteForFlow(firstString(second["flow"]))
		secondConfidence := floatFrom(second["confidence"])
		if secondRoute != "" && secondRoute != topRoute {
			candidateRoutes = append(candidateRoutes, secondRoute)
		}
		if topConfidence > 0 && secondConfidence >= topConfidence*0.8 {
			ambiguous = true
		}
	}
	if ambiguous {
		return map[string]interface{}{
			"route":            "uncertain",
			"confidence":       topConfidence,
			"candidate_routes": candidateRoutes,
			"next_step":        "human_review",
			"reason":           "Multiple traffic routes have similar evidence.",
		}
	}
	return map[string]interface{}{
		"route":            topRoute,
		"confidence":       topConfidence,
		"candidate_routes": candidateRoutes,
		"next_step":        trafficNextStep(topRoute),
		"reason":           "Top candidate flow maps to this traffic lane.",
	}
}

func trafficRouteForFlow(flow string) string {
	switch flow {
	case "buy":
		return "buyer"
	case "sell":
		return "seller"
	case "lease_out":
		return "landlord"
	case "lease_in":
		return "tenant"
	default:
		return "uncertain"
	}
}

func trafficNextStep(route string) string {
	switch route {
	case "buyer":
		return "buyer_flow_review"
	case "seller":
		return "seller_flow_review"
	case "landlord":
		return "landlord_flow_review"
	case "tenant":
		return "tenant_flow_review"
	default:
		return "human_review"
	}
}

func trafficRouteCounts() map[string]int {
	return map[string]int{"buyer": 0, "seller": 0, "landlord": 0, "tenant": 0, "uncertain": 0}
}

func offsetRelation(offset int) string {
	if offset < 0 {
		return "previous"
	}
	if offset > 0 {
		return "next"
	}
	return "current"
}

func fetchSignalCrawlSourceEvents(artifact map[string]interface{}, radius int) ([]map[string]interface{}, map[string]interface{}) {
	handles := collectSignalCrawlHandles(artifact)
	status := map[string]interface{}{
		"source":       "closingthreads",
		"status":       "skipped",
		"handle_count": len(handles),
		"event_count":  0,
	}
	if len(handles) == 0 {
		status["message"] = "No contact handles were available for source neighbor lookup."
		return []map[string]interface{}{}, status
	}
	dbURL, host, port, err := closingthreadsDatabaseURL()
	status["host"] = host
	status["port"] = port
	if err != nil {
		status["status"] = "unavailable"
		status["message"] = err.Error()
		return []map[string]interface{}{}, status
	}
	values := make([]string, 0, len(handles))
	for _, handle := range handles {
		values = append(values, "("+sqlStringLiteral(handle)+")")
	}
	limit := len(handles) * radius * 4
	if limit < 100 {
		limit = 100
	}
	if limit > 2000 {
		limit = 2000
	}
	query := fmt.Sprintf(`
WITH wanted(handle) AS (VALUES %s),
matched AS (
  SELECT e.id::text, lower(coalesce(e.kind, '')) AS kind, e.occurred_at::text AS occurred_at,
    coalesce(e.from_handle, '') AS from_handle,
    coalesce(e.to_handle, '') AS to_handle,
    coalesce(e.subject, '') AS subject,
    coalesce(e.raw->>'conversation_key', e.raw->>'thread_key', e.raw->>'thread_id',
      e.raw->>'contact_id', e.raw->>'client_id', '') AS conversation_key,
    coalesce(e.raw->>'partner_role', e.raw->>'participant_role', '') AS partner_role
  FROM events e
  WHERE lower(coalesce(e.kind, '')) IN ('email', 'sms', 'placeholder')
    AND (
      lower(coalesce(e.from_handle, '')) IN (SELECT handle FROM wanted)
      OR lower(coalesce(e.to_handle, '')) IN (SELECT handle FROM wanted)
    )
  ORDER BY e.occurred_at DESC, e.id DESC
  LIMIT %d
)
SELECT coalesce(json_agg(json_build_object(
  'event_id', id,
  'kind', kind,
  'occurred_at', occurred_at,
  'from_handle', from_handle,
  'to_handle', to_handle,
  'subject', subject,
  'conversation_key', conversation_key,
  'partner_role', partner_role
) ORDER BY occurred_at, id), '[]'::json)::text
FROM matched;
`, strings.Join(values, ","), limit)
	events, err := runPsqlJSONArray(dbURL, query)
	if err != nil {
		status["status"] = "error"
		status["message"] = err.Error()
		return []map[string]interface{}{}, status
	}
	status["status"] = "ok"
	status["event_count"] = len(events)
	return events, status
}

func collectSignalCrawlHandles(artifact map[string]interface{}) []string {
	seen := map[string]bool{}
	for _, row := range mapSlice(artifact["results"]) {
		for _, value := range []string{firstString(row["contact_handle"]), firstString(row["from_handle"]), firstString(row["to_handle"])} {
			handle := strings.ToLower(strings.TrimSpace(value))
			if handle == "" {
				continue
			}
			seen[handle] = true
		}
	}
	out := make([]string, 0, len(seen))
	for handle := range seen {
		out = append(out, handle)
	}
	sort.Strings(out)
	return out
}

func parseFlexibleTime(value string) time.Time {
	value = strings.TrimSpace(value)
	if value == "" {
		return time.Time{}
	}
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339, "2006-01-02 15:04:05-07", "2006-01-02 15:04:05-07:00"} {
		if parsed, err := time.Parse(layout, value); err == nil {
			return parsed
		}
	}
	return time.Time{}
}

func sqlStringLiteral(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}

func topCandidateFlow(row map[string]interface{}) (string, float64, []string) {
	candidates := mapSlice(row["candidate_flows"])
	if len(candidates) == 0 {
		return "", 0, []string{}
	}
	top := candidates[0]
	return firstString(top["flow"]), floatFrom(top["confidence"]), stringSlice(top["evidence_labels"])
}

func topStage(row map[string]interface{}, flow string) string {
	for _, stage := range mapSlice(row["selected_stages"]) {
		if firstString(stage["flow"]) == flow {
			return firstString(stage["stage"])
		}
	}
	return ""
}

func extractionQuestionCount(artifact map[string]interface{}) int {
	if value := intFrom(artifact["question_count"]); value > 0 {
		return value
	}
	path := firstString(artifact["extraction_artifact_path"])
	if path == "" {
		return 0
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	var extraction map[string]interface{}
	if err := json.Unmarshal(data, &extraction); err != nil {
		return 0
	}
	return intFrom(extraction["question_count"])
}

func adjacentCoverageStatus(artifact map[string]interface{}, summary map[string]interface{}) map[string]interface{} {
	freshness := mapOrEmpty(artifact["extraction_source_freshness"])
	liveSource := boolFrom(freshness["live_source"])
	status := "saved_or_local_artifact"
	message := "Coverage is limited to the saved flow-recognition artifact loaded here; all-agent Supabase coverage is not verified by this run."
	if liveSource {
		status = "live_supabase_artifact"
		message = "This run used live Supabase extraction freshness, but all-agent coverage still depends on running every realtor/user scope through the matrix."
	}
	return map[string]interface{}{
		"status":                      status,
		"all_agent_coverage_verified": false,
		"matrix_question_count":       intFrom(summary["question_count"]),
		"assessed_row_count":          intFrom(summary["row_count"]),
		"live_supabase_source":        liveSource,
		"source":                      firstString(artifact["source"]),
		"mode":                        firstString(artifact["mode"]),
		"message":                     message,
	}
}

// Skill: read_workflow_rules
// Purpose: Read or validate and save the recommend-only YAML rules that map detected signals to business actions.
// Endpoint: GET or PUT /api/workflows
// Input: GET takes no body; PUT takes the complete YAML document in a raw field.
// Output: The current YAML, or validation and backup metadata after a successful update.
// SideEffects: PUT writes the YAML and a timestamped backup; configured workflow actions remain recommend-only.
func workflowsHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodPut {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", map[string]interface{}{"method": r.Method})
		return
	}
	path, err := workflowConfigPath()
	if err != nil {
		writeError(w, http.StatusInternalServerError, "workflow_config_path_failed", map[string]interface{}{"error": err.Error()})
		return
	}
	if r.Method == http.MethodPut {
		updateWorkflowConfigHandler(w, r, path)
		return
	}
	data, err := os.ReadFile(path)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "workflow_config_read_failed", map[string]interface{}{"path": path, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"source":  string(path),
		"raw":     string(data),
		"message": "Workflow YAML defines recommend-only flow-step triggers, document categories, and next actions.",
	})
}

func updateWorkflowConfigHandler(w http.ResponseWriter, r *http.Request, path string) {
	var req workflowUpdateRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", map[string]interface{}{"error": err.Error()})
		return
	}
	raw := strings.TrimSpace(req.Raw)
	if raw == "" {
		writeError(w, http.StatusBadRequest, "workflow_config_empty", nil)
		return
	}
	if err := validateWorkflowConfig(raw); err != nil {
		writeError(w, http.StatusBadRequest, "workflow_config_invalid", map[string]interface{}{"error": err.Error()})
		return
	}

	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		writeError(w, http.StatusInternalServerError, "workflow_config_dir_failed", map[string]interface{}{"path": dir, "error": err.Error()})
		return
	}

	backupPath := ""
	if existing, err := os.ReadFile(path); err == nil {
		backupPath = path + ".bak." + time.Now().UTC().Format("20060102T150405Z")
		if err := os.WriteFile(backupPath, existing, 0o644); err != nil {
			writeError(w, http.StatusInternalServerError, "workflow_config_backup_failed", map[string]interface{}{"path": backupPath, "error": err.Error()})
			return
		}
	}

	tmp, err := os.CreateTemp(dir, ".closingthreads-workflows-*.yaml")
	if err != nil {
		writeError(w, http.StatusInternalServerError, "workflow_config_temp_failed", map[string]interface{}{"error": err.Error()})
		return
	}
	tmpPath := tmp.Name()
	if _, err := tmp.WriteString(req.Raw); err != nil {
		tmp.Close()
		os.Remove(tmpPath)
		writeError(w, http.StatusInternalServerError, "workflow_config_write_failed", map[string]interface{}{"error": err.Error()})
		return
	}
	if !strings.HasSuffix(req.Raw, "\n") {
		if _, err := tmp.WriteString("\n"); err != nil {
			tmp.Close()
			os.Remove(tmpPath)
			writeError(w, http.StatusInternalServerError, "workflow_config_write_failed", map[string]interface{}{"error": err.Error()})
			return
		}
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpPath)
		writeError(w, http.StatusInternalServerError, "workflow_config_write_failed", map[string]interface{}{"error": err.Error()})
		return
	}
	if err := os.Rename(tmpPath, path); err != nil {
		os.Remove(tmpPath)
		writeError(w, http.StatusInternalServerError, "workflow_config_rename_failed", map[string]interface{}{"path": path, "error": err.Error()})
		return
	}

	writeJSON(w, http.StatusOK, map[string]interface{}{
		"source":      path,
		"backup":      backupPath,
		"raw":         req.Raw,
		"message":     "Workflow YAML saved. Recommendations remain recommend-only.",
		"updated_at":  time.Now().UTC().Format(time.RFC3339Nano),
		"validated":   true,
		"mode_policy": "recommend_only",
	})
}

func validateWorkflowConfig(raw string) error {
	if len(raw) > 512*1024 {
		return fmt.Errorf("workflow config is too large")
	}
	hasRules := strings.Contains(raw, "workflows:") || strings.Contains(raw, "action_families:")
	if !strings.Contains(raw, "workflow_set:") || !hasRules || !strings.Contains(raw, "mode: recommend_only") {
		return fmt.Errorf("workflow config must include workflow_set, workflows or action_families, and mode: recommend_only")
	}
	modePattern := regexp.MustCompile(`(?m)^\s*mode:\s*([^#\s]+)`)
	for _, match := range modePattern.FindAllStringSubmatch(raw, -1) {
		if len(match) == 2 && strings.TrimSpace(match[1]) != "recommend_only" {
			return fmt.Errorf("unsupported workflow mode %q; only recommend_only is allowed", match[1])
		}
	}

	root, err := projectRoot()
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp("", "closingthreads-workflows-*.yaml")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)
	if _, err := tmp.WriteString(raw); err != nil {
		tmp.Close()
		return err
	}
	if !strings.HasSuffix(raw, "\n") {
		if _, err := tmp.WriteString("\n"); err != nil {
			tmp.Close()
			return err
		}
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	flowRunner := filepath.Join(root, "experiments", "flow-recognition", "run.py")
	script := `
import importlib.util
import pathlib
import sys

config_path = pathlib.Path(sys.argv[1])
runner_path = pathlib.Path(sys.argv[2])
spec = importlib.util.spec_from_file_location("flow_recognition_runner", runner_path)
if spec is None or spec.loader is None:
    raise SystemExit("could not load flow-recognition runner")
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
module.load_workflow_config(config_path)
`
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, pythonExecutable(), "-c", script, tmpPath, flowRunner)
	cmd.Dir = root
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		message := strings.TrimSpace(stderr.String())
		if message == "" {
			message = err.Error()
		}
		return fmt.Errorf(message)
	}
	return nil
}

func supabaseStatusHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", map[string]interface{}{"method": r.Method})
		return
	}
	start := time.Now()
	baseURL := strings.TrimRight(strings.TrimSpace(os.Getenv("SUPABASE_URL")), "/")
	key := strings.TrimSpace(firstNonEmpty(
		os.Getenv("SUPABASE_SERVICE_KEY"),
		os.Getenv("SUPABASE_KEY"),
		os.Getenv("SUPABASE_PUBLISHABLE_KEY"),
	))
	userID := strings.TrimSpace(firstNonEmpty(
		os.Getenv("REALTOR_USER_ID"),
		os.Getenv("SUPABASE_EMAIL_USER_ID"),
		os.Getenv("EMAIL_USER_ID"),
	))
	table := envOrDefault("SUPABASE_EMAIL_TABLE", "email_cache")
	orderCol := envOrDefault("SUPABASE_EMAIL_ORDER_COL", envOrDefault("EMAIL_ORDER_COL", "internal_date"))
	payload := map[string]interface{}{
		"configured":        baseURL != "" && key != "" && userID != "",
		"supabase_url_set":  baseURL != "",
		"key_set":           key != "",
		"realtor_user_set":  userID != "",
		"table":             table,
		"order_column":      orderCol,
		"checked_at":        time.Now().UTC().Format(time.RFC3339Nano),
		"duration_ms":       int64(0),
		"latest_event_id":   "",
		"latest_event_at":   "",
		"latest_row_source": "",
	}
	defer func() {
		payload["duration_ms"] = time.Since(start).Milliseconds()
		writeJSON(w, http.StatusOK, payload)
	}()
	if baseURL == "" || key == "" || userID == "" {
		payload["status"] = "not_configured"
		payload["message"] = "Set SUPABASE_URL, SUPABASE_SERVICE_KEY, and REALTOR_USER_ID/SUPABASE_EMAIL_USER_ID for live Supabase extraction."
		return
	}
	params := url.Values{}
	params.Set("select", "id,gmail_message_id,internal_date,received_at,cached_at,user_id")
	params.Set("user_id", "eq."+userID)
	params.Set("order", orderCol+".desc.nullslast")
	params.Set("limit", "1")
	req, err := http.NewRequest(http.MethodGet, baseURL+"/rest/v1/"+table+"?"+params.Encode(), nil)
	if err != nil {
		payload["status"] = "error"
		payload["message"] = err.Error()
		return
	}
	req.Header.Set("apikey", key)
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Accept", "application/json")
	client := http.Client{Timeout: time.Duration(envIntOrDefault("SUPABASE_HTTP_TIMEOUT_SECONDS", 20)) * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		payload["status"] = "error"
		payload["message"] = err.Error()
		return
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		payload["status"] = "error"
		payload["http_status"] = resp.StatusCode
		payload["message"] = strings.TrimSpace(string(body))
		return
	}
	var rows []map[string]interface{}
	if err := json.Unmarshal(body, &rows); err != nil {
		payload["status"] = "error"
		payload["message"] = "Supabase status query returned invalid JSON."
		return
	}
	payload["status"] = "ok"
	payload["row_count"] = len(rows)
	if len(rows) == 0 {
		payload["message"] = "Supabase is configured, but no email_cache rows were found for the configured realtor user."
		return
	}
	row := rows[0]
	payload["latest_event_id"] = strings.TrimSpace(firstNonEmpty(
		jsonString(row["gmail_message_id"]),
		jsonString(row["id"]),
	))
	payload["latest_event_at"] = strings.TrimSpace(firstNonEmpty(
		jsonString(row["internal_date"]),
		jsonString(row["received_at"]),
		jsonString(row["cached_at"]),
	))
	payload["latest_row_source"] = "supabase_rest"
}

func postgresStatusHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", map[string]interface{}{"method": r.Method})
		return
	}
	start := time.Now()
	payload := map[string]interface{}{
		"configured":          false,
		"checked_at":          time.Now().UTC().Format(time.RFC3339Nano),
		"duration_ms":         int64(0),
		"source":              "closingthreads",
		"table":               "events",
		"events_table_exists": false,
	}
	defer func() {
		payload["duration_ms"] = time.Since(start).Milliseconds()
		writeJSON(w, http.StatusOK, payload)
	}()

	dbURL, host, port, err := closingthreadsDatabaseURL()
	payload["host"] = host
	payload["port"] = port
	if err != nil {
		payload["status"] = "not_configured"
		payload["message"] = err.Error()
		return
	}
	payload["configured"] = true

	if _, err := psqlExecutable(); err != nil {
		payload["status"] = "error"
		payload["message"] = err.Error()
		return
	}

	base, err := runPsqlJSONObject(dbURL, `
SELECT json_build_object(
  'database', current_database(),
  'user', current_user,
  'events_table_exists', to_regclass('public.events') IS NOT NULL
)::text;
`)
	if err != nil {
		payload["status"] = "error"
		payload["message"] = err.Error()
		return
	}
	for key, value := range base {
		payload[key] = value
	}
	if !boolFrom(payload["events_table_exists"]) {
		payload["status"] = "not_ready"
		payload["message"] = "Postgres is reachable, but public.events does not exist yet."
		return
	}

	stats, err := runPsqlJSONObject(dbURL, `
SELECT json_build_object(
  'event_count', count(*),
  'email_count', count(*) FILTER (WHERE lower(kind) = 'email'),
  'sms_count', count(*) FILTER (WHERE lower(kind) = 'sms'),
  'placeholder_count', count(*) FILTER (WHERE lower(kind) = 'placeholder'),
  'latest_event_at', coalesce(max(occurred_at)::text, ''),
  'latest_event_id', coalesce((array_agg(id ORDER BY occurred_at DESC, id DESC))[1], '')
)::text
FROM events
WHERE lower(coalesce(kind, '')) IN ('email', 'sms', 'placeholder');
`)
	if err != nil {
		payload["status"] = "error"
		payload["message"] = err.Error()
		return
	}
	for key, value := range stats {
		payload[key] = value
	}
	payload["status"] = "ok"
	if intFrom(payload["event_count"]) == 0 {
		payload["message"] = "ClosingThreads Postgres is ready, but no email, SMS, or placeholder events have been inserted yet."
	}
}

func closingthreadsDatabaseURL() (string, string, string, error) {
	if value := strings.TrimSpace(firstNonEmpty(os.Getenv("CLOSINGTHREADS_DATABASE_URL"), os.Getenv("CLOSINGTHREADS_DB_URL"))); value != "" {
		parsed, err := url.Parse(value)
		if err == nil {
			return value, parsed.Hostname(), parsed.Port(), nil
		}
		return value, "", "", nil
	}

	envValues := readDotEnvValues()
	host := strings.TrimSpace(firstNonEmpty(os.Getenv("CLOSINGTHREADS_DB_HOST"), os.Getenv("POSTGRES_BIND_ADDR"), envValues["POSTGRES_BIND_ADDR"]))
	if host == "" {
		host = "100.64.0.1"
	}
	port := strings.TrimSpace(firstNonEmpty(os.Getenv("CLOSINGTHREADS_DB_PORT"), os.Getenv("POSTGRES_PORT"), envValues["POSTGRES_PORT"]))
	if port == "" {
		port = "5432"
	}
	user := strings.TrimSpace(firstNonEmpty(os.Getenv("CLOSINGTHREADS_DB_USER"), os.Getenv("POSTGRES_USER"), envValues["POSTGRES_USER"]))
	if user == "" {
		user = "closingthreads"
	}
	name := strings.TrimSpace(firstNonEmpty(os.Getenv("CLOSINGTHREADS_DB_NAME"), os.Getenv("POSTGRES_DB"), envValues["POSTGRES_DB"]))
	if name == "" {
		name = "closingthreads"
	}
	password := strings.TrimSpace(os.Getenv("CLOSINGTHREADS_DB_PASSWORD"))
	if password == "" {
		password = strings.TrimSpace(envValues["POSTGRES_PASSWORD"])
	}
	if password == "" {
		if root, err := projectRoot(); err == nil {
			if data, err := os.ReadFile(filepath.Join(root, "secrets", "postgres_password")); err == nil {
				password = strings.TrimSpace(string(data))
			}
		}
	}
	if password == "" {
		return "", host, port, fmt.Errorf("set CLOSINGTHREADS_DATABASE_URL or CLOSINGTHREADS_DB_PASSWORD, or create secrets/postgres_password")
	}
	dbURL := url.URL{
		Scheme: "postgresql",
		User:   url.UserPassword(user, password),
		Host:   net.JoinHostPort(host, port),
		Path:   name,
	}
	return dbURL.String(), host, port, nil
}

func readDotEnvValues() map[string]string {
	values := map[string]string{}
	root, err := projectRoot()
	if err != nil {
		return values
	}
	data, err := os.ReadFile(filepath.Join(root, ".env"))
	if err != nil {
		return values
	}
	scanner := bufio.NewScanner(bytes.NewReader(data))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") || !strings.Contains(line, "=") {
			continue
		}
		parts := strings.SplitN(line, "=", 2)
		key := strings.TrimSpace(parts[0])
		value := strings.Trim(strings.TrimSpace(parts[1]), `"'`)
		if key != "" {
			values[key] = value
		}
	}
	return values
}

func psqlExecutable() (string, error) {
	if path, err := exec.LookPath("psql"); err == nil {
		return path, nil
	}
	for _, candidate := range []string{"/opt/homebrew/bin/psql", "/usr/local/bin/psql", "/usr/bin/psql"} {
		if info, err := os.Stat(candidate); err == nil && !info.IsDir() {
			return candidate, nil
		}
	}
	return "", fmt.Errorf("psql executable not found")
}

func runPsqlJSONObject(dbURL, sql string) (map[string]interface{}, error) {
	psql, err := psqlExecutable()
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, psql, dbURL, "-X", "-A", "-t", "-v", "ON_ERROR_STOP=1", "-c", sql)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		message := strings.TrimSpace(stderr.String())
		if message == "" {
			message = err.Error()
		}
		return nil, fmt.Errorf(message)
	}
	var parsed map[string]interface{}
	if err := json.Unmarshal([]byte(strings.TrimSpace(stdout.String())), &parsed); err != nil {
		return nil, fmt.Errorf("psql status query returned invalid JSON: %w", err)
	}
	return parsed, nil
}

func runPsqlJSONArray(dbURL, sql string) ([]map[string]interface{}, error) {
	psql, err := psqlExecutable()
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, psql, dbURL, "-X", "-A", "-t", "-v", "ON_ERROR_STOP=1", "-c", sql)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		message := strings.TrimSpace(stderr.String())
		if message == "" {
			message = err.Error()
		}
		return nil, fmt.Errorf(message)
	}
	var parsed []map[string]interface{}
	if err := json.Unmarshal([]byte(strings.TrimSpace(stdout.String())), &parsed); err != nil {
		return nil, fmt.Errorf("psql query returned invalid JSON: %w", err)
	}
	return parsed, nil
}

func complianceDocumentsHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", map[string]interface{}{"method": r.Method})
		return
	}
	start := time.Now()
	baseURL := strings.TrimRight(envOrDefault("CLOSINGTHREADS_SIGN_BASE_URL", "https://sign.closingthreads.com"), "/")
	token := strings.TrimSpace(os.Getenv("CLOSINGTHREADS_SIGN_TOKEN"))
	if token == "" {
		writeJSON(w, http.StatusOK, map[string]interface{}{
			"status":      "unavailable",
			"source":      "not_configured",
			"base_url":    baseURL,
			"templates":   []interface{}{},
			"duration_ms": time.Since(start).Milliseconds(),
			"message":     "CLOSINGTHREADS_SIGN_TOKEN is not configured.",
		})
		return
	}
	req, err := http.NewRequest(http.MethodGet, baseURL+"/api/templates", nil)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "template_request_failed", map[string]interface{}{"error": err.Error()})
		return
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("X-Auth-Token", token)
	client := http.Client{Timeout: time.Duration(envIntOrDefault("CLOSINGTHREADS_SIGN_TIMEOUT_SECONDS", 20)) * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]interface{}{
			"status":      "error",
			"source":      "live_api",
			"base_url":    baseURL,
			"templates":   []interface{}{},
			"duration_ms": time.Since(start).Milliseconds(),
			"message":     err.Error(),
		})
		return
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		writeJSON(w, http.StatusOK, map[string]interface{}{
			"status":      "auth_failed",
			"source":      "live_api",
			"base_url":    baseURL,
			"templates":   []interface{}{},
			"duration_ms": time.Since(start).Milliseconds(),
			"http_status": resp.StatusCode,
			"message":     "ClosingThreads Sign template fetch failed.",
		})
		return
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		writeJSON(w, http.StatusOK, map[string]interface{}{
			"status":      "error",
			"source":      "live_api",
			"base_url":    baseURL,
			"templates":   []interface{}{},
			"duration_ms": time.Since(start).Milliseconds(),
			"http_status": resp.StatusCode,
			"message":     strings.TrimSpace(string(body)),
		})
		return
	}
	var parsed interface{}
	if err := json.Unmarshal(body, &parsed); err != nil {
		writeJSON(w, http.StatusOK, map[string]interface{}{
			"status":      "error",
			"source":      "live_api",
			"base_url":    baseURL,
			"templates":   []interface{}{},
			"duration_ms": time.Since(start).Milliseconds(),
			"message":     "ClosingThreads Sign template API returned invalid JSON.",
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"status":      "ok",
		"source":      "live_api",
		"base_url":    baseURL,
		"templates":   normalizeTemplateList(parsed),
		"duration_ms": time.Since(start).Milliseconds(),
	})
}

func extractionListHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", map[string]interface{}{"method": r.Method})
		return
	}
	dir, err := extractionArtifactDir()
	if err != nil {
		writeError(w, http.StatusInternalServerError, "project_root_not_found", map[string]interface{}{"error": err.Error()})
		return
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			writeJSON(w, http.StatusOK, map[string]interface{}{"count": 0, "runs": []interface{}{}})
			return
		}
		writeError(w, http.StatusInternalServerError, "extraction_list_failed", map[string]interface{}{"error": err.Error()})
		return
	}
	type summary struct {
		RunID       string `json:"run_id"`
		CreatedAt   string `json:"created_at"`
		StartedAt   string `json:"started_at,omitempty"`
		FinishedAt  string `json:"finished_at,omitempty"`
		DurationMS  int64  `json:"duration_ms,omitempty"`
		Source      string `json:"source"`
		Mode        string `json:"mode"`
		ResultCount int    `json:"result_count"`
	}
	runs := make([]summary, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			continue
		}
		var payload struct {
			RunID      string            `json:"run_id"`
			CreatedAt  string            `json:"created_at"`
			StartedAt  string            `json:"started_at"`
			FinishedAt string            `json:"finished_at"`
			DurationMS int64             `json:"duration_ms"`
			Source     string            `json:"source"`
			Mode       string            `json:"mode"`
			Results    []json.RawMessage `json:"results"`
		}
		if err := json.Unmarshal(data, &payload); err != nil || strings.TrimSpace(payload.RunID) == "" {
			continue
		}
		runs = append(runs, summary{
			RunID:       payload.RunID,
			CreatedAt:   payload.CreatedAt,
			StartedAt:   payload.StartedAt,
			FinishedAt:  payload.FinishedAt,
			DurationMS:  payload.DurationMS,
			Source:      payload.Source,
			Mode:        payload.Mode,
			ResultCount: len(payload.Results),
		})
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{"count": len(runs), "runs": runs})
}

func extractionArtifactHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", map[string]interface{}{"method": r.Method})
		return
	}
	runID := strings.Trim(strings.TrimPrefix(r.URL.Path, "/api/extractions/"), "/")
	if runID == "" || strings.Contains(runID, "/") || strings.Contains(runID, "..") {
		writeError(w, http.StatusBadRequest, "invalid_run_id", map[string]interface{}{"run_id": runID})
		return
	}
	if strings.HasSuffix(runID, ".json") {
		runID = strings.TrimSuffix(runID, ".json")
	}
	dir, err := extractionArtifactDir()
	if err != nil {
		writeError(w, http.StatusInternalServerError, "project_root_not_found", map[string]interface{}{"error": err.Error()})
		return
	}
	path := filepath.Join(dir, runID+".json")
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			writeError(w, http.StatusNotFound, "extraction_not_found", map[string]interface{}{"run_id": runID})
			return
		}
		writeError(w, http.StatusInternalServerError, "extraction_read_failed", map[string]interface{}{"error": err.Error()})
		return
	}
	var payload json.RawMessage
	if err := json.Unmarshal(data, &payload); err != nil {
		writeError(w, http.StatusInternalServerError, "extraction_invalid_artifact", map[string]interface{}{"run_id": runID, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, payload)
}

func extractionCatalogHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", map[string]interface{}{"method": r.Method})
		return
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"detail_types": []map[string]string{
			{"name": "EMAIL", "meaning": "Email address found directly in message text.", "source": "regex"},
			{"name": "PHONE", "meaning": "Phone number found directly in message text.", "source": "regex"},
			{"name": "URL", "meaning": "Link found directly in message text.", "source": "regex"},
			{"name": "MLS_NUMBER", "meaning": "MLS or listing number found directly in message text.", "source": "regex"},
			{"name": "MONEY_AMOUNT", "meaning": "Money amount found directly in message text.", "source": "regex"},
			{"name": "DATE", "meaning": "Date or relative date phrase found directly in message text.", "source": "regex"},
			{"name": "TIME", "meaning": "Time phrase found directly in message text.", "source": "regex"},
			{"name": "PROPERTY_ADDRESS", "meaning": "Transaction property address or clear candidate address.", "source": "model detail span"},
			{"name": "PERSON_NAME", "meaning": "Named client, counterparty, agent, lawyer, lender, or vendor.", "source": "model detail span"},
			{"name": "DOCUMENT_TYPE", "meaning": "Document type such as offer, waiver, lease, ID, receipt, or disclosure.", "source": "model detail span"},
			{"name": "ACTION_ITEM", "meaning": "Concrete requested or committed action.", "source": "model detail span"},
			{"name": "ISSUE_OR_RISK", "meaning": "Blocker, objection, delay, missing item, or other risk phrase.", "source": "model detail span"},
			{"name": "MEMORY_CANDIDATE", "meaning": "Possible client memory extracted only after a positive memory gate.", "source": "gated model extraction"},
		},
		"calculated_signals": []map[string]string{
			{"name": "mixed_channel_contact", "meaning": "The selected messages include both email and SMS activity."},
			{"name": "has_media_or_link", "meaning": "A link is present in the selected message text."},
			{"name": "property_reference_found", "meaning": "A property-adjacent identifier such as postal code or MLS/listing number is present."},
			{"name": "money_detail_count", "meaning": "Count of money amounts found in the selected message text."},
			{"name": "date_or_time_detail_count", "meaning": "Count of date or time phrases found in the selected message text."},
			{"name": "likely_automated_or_marketing", "meaning": "Common automated or marketing wording appears in the message text."},
		},
	})
}

func webUIHandler(dir string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		p := filepath.Join(dir, "index.html")
		http.ServeFile(w, r, p)
	}
}

func skillsDocumentHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", map[string]interface{}{"method": r.Method})
		return
	}
	root, err := projectRoot()
	if err != nil {
		writeError(w, http.StatusInternalServerError, "skills_document_path_failed", map[string]interface{}{"error": err.Error()})
		return
	}
	path := filepath.Join(root, ".well-known", "skills.md")
	data, err := os.ReadFile(path)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "skills_document_read_failed", map[string]interface{}{"path": path, "error": err.Error()})
		return
	}
	w.Header().Set("Content-Type", "text/markdown; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

// Skill: assess_message
// Purpose: Run one communication through the deterministic matrix, with one exact closed-enum assessment per question.
// Endpoint: POST /agents/run
// Input: The openai_matrix agent selection plus message text, channel metadata, and the question array.
// Output: One validated yes, no, or unclear answer per question, labels, model usage, and execution metadata.
// SideEffects: Calls the configured OpenAI model and records activity; it does not dispatch business workflows.
func runAgentHandler(cfg Config) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", map[string]interface{}{"method": r.Method})
			return
		}

		var req runRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeError(w, http.StatusBadRequest, "invalid_json", map[string]interface{}{"error": err.Error()})
			return
		}

		req.TraceID = strings.TrimSpace(req.TraceID)
		if req.TraceID == "" {
			req.TraceID = newTraceID()
		}
		if req.Category = strings.TrimSpace(req.Category); req.Category == "" {
			writeError(w, http.StatusBadRequest, "missing_category", nil)
			return
		}
		if req.Agent = strings.TrimSpace(req.Agent); req.Agent == "" {
			writeError(w, http.StatusBadRequest, "missing_agent", nil)
			return
		}

		timeoutMS := cfg.RequestTimeoutMS
		if req.TimeoutMS > 0 {
			timeoutMS = req.TimeoutMS
		}

		emit(Event{Timestamp: time.Now().UTC().Format(time.RFC3339Nano), Level: "info", Source: "orchestrator", TraceID: req.TraceID, Event: "agent_run_requested", Category: req.Category, Agent: req.Agent, Details: map[string]interface{}{
			"timeout_ms": timeoutMS,
		}})

		result, err := runPythonAgent(r.Context(), cfg.AgentsRoot, req.Category, req.Agent, req.Input, req.Env, timeoutMS, req.TraceID)
		if err != nil {
			emit(Event{Timestamp: time.Now().UTC().Format(time.RFC3339Nano), Level: "error", Source: "orchestrator", TraceID: req.TraceID, Event: "agent_run_failed", Category: req.Category, Agent: req.Agent, Details: map[string]interface{}{"error": err.Error()}})
			writeError(w, http.StatusBadRequest, "agent_run_failed", map[string]interface{}{
				"trace_id":    req.TraceID,
				"error":       err.Error(),
				"exit_code":   result.ExitCode,
				"stdout":      result.Stdout,
				"stderr":      result.Stderr,
				"duration_ms": result.DurationMS,
			})
			return
		}
		if req.Category == "labeller" && req.Agent == "openai_matrix" {
			if err := recordOpenAITokenUsage(result.Output); err != nil {
				emit(Event{Timestamp: time.Now().UTC().Format(time.RFC3339Nano), Level: "warn", Source: "orchestrator", TraceID: req.TraceID, Event: "token_usage_record_failed", Category: req.Category, Agent: req.Agent, Details: map[string]interface{}{"error": err.Error()}})
			}
		}

		emit(Event{Timestamp: time.Now().UTC().Format(time.RFC3339Nano), Level: "info", Source: "orchestrator", TraceID: req.TraceID, Event: "agent_run_completed", Category: req.Category, Agent: req.Agent, Details: map[string]interface{}{
			"exit_code":   result.ExitCode,
			"duration_ms": result.DurationMS,
		}})

		result.TraceID = req.TraceID
		result.Category = req.Category
		result.Agent = req.Agent
		writeJSON(w, http.StatusOK, result)
	}
}

func discoverAgents(root string) ([]agentInfo, error) {
	root = filepath.Clean(root)
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, err
	}
	var agents []agentInfo
	for _, cat := range entries {
		if !cat.IsDir() {
			continue
		}
		category := cat.Name()
		categoryPath := filepath.Join(root, category)
		files, err := os.ReadDir(categoryPath)
		if err != nil {
			continue
		}
		for _, f := range files {
			name := f.Name()
			if f.IsDir() || !strings.HasSuffix(name, ".py") {
				continue
			}
			if strings.HasPrefix(name, "__") {
				continue
			}
			base := strings.TrimSuffix(name, ".py")
			agents = append(agents, agentInfo{
				Name:       base,
				Category:   category,
				Path:       filepath.ToSlash(filepath.Join(categoryPath, name)),
				EntryPoint: name,
			})
		}
	}
	return agents, nil
}

func loadQuestionSpecs(cfg Config) ([]questionSpec, string, error) {
	if raw := strings.TrimSpace(os.Getenv("CT_CLASSIFIER_QUESTIONS")); raw != "" {
		parts := strings.Split(raw, ",")
		questions := make([]questionSpec, 0, len(parts))
		for _, part := range parts {
			question := strings.TrimSpace(part)
			if question == "" {
				continue
			}
			id := fmt.Sprintf("custom_%02d", len(questions)+1)
			questions = append(questions, questionSpec{ID: id, Feature: "custom", Question: question})
		}
		return questions, "CT_CLASSIFIER_QUESTIONS", nil
	}

	path := strings.TrimSpace(cfg.QuestionsPath)
	if path == "" {
		path = defaultQuestionsPath(cfg)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, path, err
	}

	text := strings.TrimSpace(string(data))
	ext := strings.ToLower(filepath.Ext(path))
	if ext == ".yaml" || ext == ".yml" {
		specs, err := parseYAMLQuestionSpecs(text)
		if err != nil {
			return nil, path, err
		}
		return specs, path, nil
	}
	if strings.HasPrefix(text, "[") {
		var specs []questionSpec
		if err := json.Unmarshal(data, &specs); err == nil {
			normalized := normalizeQuestionSpecs(specs)
			if len(normalized) > 0 {
				return normalized, path, nil
			}
		}
		var plain []string
		if err := json.Unmarshal(data, &plain); err != nil {
			return nil, path, err
		}
		specs = make([]questionSpec, 0, len(plain))
		for _, item := range plain {
			question := strings.TrimSpace(item)
			if question == "" {
				continue
			}
			id := fmt.Sprintf("question_%02d", len(specs)+1)
			specs = append(specs, questionSpec{ID: id, Feature: "unmapped", Question: question})
		}
		return specs, path, nil
	}
	if strings.HasPrefix(text, "{") {
		specs, err := parseJSONQuestionSet(data)
		if err != nil {
			return nil, path, err
		}
		return specs, path, nil
	}

	lines := strings.Split(text, "\n")
	specs := make([]questionSpec, 0, len(lines))
	for _, line := range lines {
		question := strings.TrimSpace(line)
		if question == "" {
			continue
		}
		id := fmt.Sprintf("question_%02d", len(specs)+1)
		specs = append(specs, questionSpec{ID: id, Feature: "unmapped", Question: question})
	}
	return specs, path, nil
}

func questionSourceStats(source string, promptCount int) questionSourceCounts {
	stats := questionSourceCounts{Total: promptCount}
	path := strings.TrimSpace(source)
	if path == "" || path == "CT_CLASSIFIER_QUESTIONS" {
		return stats
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return stats
	}
	ext := strings.ToLower(filepath.Ext(path))
	if ext != ".yaml" && ext != ".yml" {
		return stats
	}

	total := countYAMLQuestionEntries(string(data))
	if total <= 0 {
		return stats
	}
	stats.Total = total
	if total > promptCount {
		stats.Derived = total - promptCount
	}
	return stats
}

func countYAMLQuestionEntries(text string) int {
	inQuestions := false
	count := 0
	for _, raw := range strings.Split(text, "\n") {
		if strings.TrimSpace(raw) == "questions:" {
			inQuestions = true
			continue
		}
		if !inQuestions {
			continue
		}
		if len(raw) > 0 && raw[0] != ' ' && raw[0] != '-' {
			break
		}
		if strings.HasPrefix(raw, "- ") {
			count++
		}
	}
	return count
}

func defaultQuestionsPath(cfg Config) string {
	if root, err := projectRoot(); err == nil {
		candidates := []string{
			filepath.Join(root, "email-listener", "questions", "phase-drift-v2.portable.yaml"),
			filepath.Join(root, "..", "noah-replanning", "services", "timeline", "evals", "question_sets", "phase-drift-v1.portable.yaml"),
			filepath.Join(root, "email-listener", "questions", "phase-drift-v1.portable.yaml"),
			filepath.Join(root, "agents", "labeller", "email_feature_questions.json"),
		}
		for _, candidate := range candidates {
			if _, err := os.Stat(candidate); err == nil {
				return candidate
			}
		}
	}
	return filepath.Join(cfg.AgentsRoot, "labeller", "email_feature_questions.json")
}

func parseJSONQuestionSet(data []byte) ([]questionSpec, error) {
	var payload struct {
		Questions []struct {
			Name     string `json:"name"`
			ID       string `json:"id"`
			Feature  string `json:"feature"`
			Question string `json:"question"`
			Prompt   string `json:"prompt"`
			Text     string `json:"text"`
			Negative string `json:"negative"`
			Positive string `json:"positive"`
		} `json:"questions"`
	}
	if err := json.Unmarshal(data, &payload); err != nil {
		return nil, err
	}
	specs := make([]questionSpec, 0, len(payload.Questions))
	for _, item := range payload.Questions {
		id := firstNonEmpty(item.ID, item.Name)
		question := firstNonEmpty(item.Question, item.Prompt, item.Text)
		feature := firstNonEmpty(item.Feature, item.Name)
		specs = append(specs, questionSpec{
			ID:       id,
			Feature:  feature,
			Question: question,
			Negative: item.Negative,
			Positive: item.Positive,
		})
	}
	return normalizeQuestionSpecs(specs), nil
}

func parseYAMLQuestionSpecs(text string) ([]questionSpec, error) {
	lines := strings.Split(text, "\n")
	var specs []questionSpec
	inQuestions := false
	var current questionSpec
	var activeField string
	var activeIndent int
	inAnswers := false

	flush := func() {
		normalized := normalizeQuestionSpecs([]questionSpec{current})
		if len(normalized) > 0 {
			specs = append(specs, normalized[0])
		}
		current = questionSpec{}
		activeField = ""
		activeIndent = 0
		inAnswers = false
	}

	for _, raw := range lines {
		if strings.TrimSpace(raw) == "questions:" {
			inQuestions = true
			continue
		}
		if !inQuestions {
			continue
		}
		if len(raw) > 0 && raw[0] != ' ' && raw[0] != '-' {
			break
		}
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		indent := len(raw) - len(strings.TrimLeft(raw, " "))
		if activeField != "" && indent > activeIndent && !strings.Contains(trimmed, ":") {
			appendYAMLField(&current, activeField, parseYAMLScalar(trimmed))
			continue
		}
		activeField = ""

		if strings.HasPrefix(trimmed, "- ") {
			if current.ID != "" || current.Feature != "" || current.Question != "" {
				flush()
			}
			trimmed = strings.TrimSpace(strings.TrimPrefix(trimmed, "- "))
			inAnswers = false
			if trimmed == "" {
				continue
			}
		}
		key, value, ok := splitYAMLKeyValue(trimmed)
		if !ok {
			continue
		}
		value = parseYAMLScalar(value)
		if inAnswers {
			switch key {
			case "no":
				current.Negative = value
				continue
			case "yes":
				current.Positive = value
				continue
			}
		}
		switch key {
		case "name", "id":
			current.ID = value
			if current.Feature == "" {
				current.Feature = value
			}
		case "feature", "group":
			if current.Feature == "" || key == "feature" {
				current.Feature = value
			}
		case "question", "prompt", "text":
			current.Question = value
			activeField = key
			activeIndent = indent
		case "answers":
			inAnswers = true
		}
	}
	if current.ID != "" || current.Feature != "" || current.Question != "" {
		flush()
	}
	if len(specs) == 0 {
		return nil, fmt.Errorf("no questions found in YAML question set")
	}
	return specs, nil
}

func splitYAMLKeyValue(line string) (string, string, bool) {
	parts := strings.SplitN(line, ":", 2)
	if len(parts) != 2 {
		return "", "", false
	}
	return strings.TrimSpace(parts[0]), strings.TrimSpace(parts[1]), true
}

var yamlQuotePattern = regexp.MustCompile(`^['"](.*)['"]$`)

func parseYAMLScalar(value string) string {
	value = strings.TrimSpace(value)
	if value == "|" || value == ">" {
		return ""
	}
	if match := yamlQuotePattern.FindStringSubmatch(value); len(match) == 2 {
		return strings.TrimSpace(match[1])
	}
	return strings.TrimSpace(value)
}

func appendYAMLField(spec *questionSpec, field, value string) {
	if value == "" {
		return
	}
	switch field {
	case "question", "prompt", "text":
		if spec.Question == "" {
			spec.Question = value
		} else {
			spec.Question += " " + value
		}
	}
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value != "" {
			return value
		}
	}
	return ""
}

func jsonString(value interface{}) string {
	switch item := value.(type) {
	case string:
		return item
	case nil:
		return ""
	default:
		return fmt.Sprint(item)
	}
}

func normalizeQuestionSpecs(specs []questionSpec) []questionSpec {
	out := make([]questionSpec, 0, len(specs))
	for _, spec := range specs {
		spec.ID = strings.TrimSpace(spec.ID)
		spec.Feature = strings.TrimSpace(spec.Feature)
		spec.Question = strings.TrimSpace(spec.Question)
		if spec.Question == "" {
			continue
		}
		if spec.ID == "" {
			spec.ID = fmt.Sprintf("question_%02d", len(out)+1)
		}
		if spec.Feature == "" {
			spec.Feature = "unmapped"
		}
		spec.Negative = strings.TrimSpace(spec.Negative)
		spec.Positive = strings.TrimSpace(spec.Positive)
		if spec.Negative == "" {
			spec.Negative = "not_" + spec.ID
		}
		if spec.Positive == "" {
			spec.Positive = spec.ID
		}
		out = append(out, spec)
	}
	return out
}

func runPythonAgent(parent context.Context, agentsRoot, category, agent string, input json.RawMessage, extraEnv map[string]string, timeoutMS int, traceID string) (runResponse, error) {
	var result runResponse
	scriptPath := filepath.Join(agentsRoot, category, agent)
	if !strings.HasSuffix(scriptPath, ".py") {
		scriptPath = scriptPath + ".py"
	}
	if !isSafeScriptPath(scriptPath) {
		return result, errors.New("invalid script path")
	}
	if _, err := os.Stat(scriptPath); err != nil {
		return result, fmt.Errorf("agent script not found at %s", filepath.Base(scriptPath))
	}

	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithTimeout(parent, time.Duration(timeoutMS)*time.Millisecond)
	defer cancel()
	cmd := exec.CommandContext(ctx, pythonExecutable(), scriptPath)

	payload := input
	if len(payload) == 0 {
		payload = []byte("{}")
	}
	cmd.Stdin = bytes.NewReader(payload)

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Env = buildEnv(traceID, category, agent, extraEnv)
	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		return result, fmt.Errorf("agent stderr pipe failed: %w", err)
	}

	start := time.Now()
	if err := cmd.Start(); err != nil {
		return result, fmt.Errorf("agent execution failed: %w", err)
	}
	var stderrMu sync.Mutex
	stderrDone := make(chan struct{})
	go func() {
		defer close(stderrDone)
		scanner := bufio.NewScanner(stderrPipe)
		for scanner.Scan() {
			line := scanner.Text()
			stderrMu.Lock()
			if stderr.Len() > 0 {
				stderr.WriteByte('\n')
			}
			stderr.WriteString(line)
			stderrMu.Unlock()
			emitAgentProgress(traceID, category, agent, line)
		}
	}()
	err = cmd.Wait()
	<-stderrDone
	result.DurationMS = time.Since(start).Milliseconds()
	result.Stdout = strings.TrimRight(stdout.String(), "\n")
	stderrMu.Lock()
	result.Stderr = strings.TrimRight(stderr.String(), "\n")
	stderrMu.Unlock()

	if exit := cmd.ProcessState; exit != nil {
		result.ExitCode = exit.ExitCode()
	}
	if err != nil {
		if ctx.Err() == context.DeadlineExceeded {
			result.ExitCode = 124
			return result, errors.New("agent execution timed out")
		}
		return result, fmt.Errorf("agent execution failed: %w", err)
	}

	if output := stdout.Bytes(); len(output) > 0 {
		var parsed json.RawMessage
		if err := json.Unmarshal(output, &parsed); err == nil {
			result.Output = parsed
		} else {
			result.Output, _ = json.Marshal(map[string]string{"raw": result.Stdout})
		}
	} else {
		result.Output = json.RawMessage("null")
	}
	return result, nil
}

func buildEnv(traceID, category, agent string, extra map[string]string) []string {
	env := os.Environ()
	env = append(env, "TRACE_ID="+traceID, "AGENT_CATEGORY="+category, "AGENT_NAME="+agent)
	for k, v := range extra {
		safe := strings.TrimSpace(k)
		if safe == "" {
			continue
		}
		env = append(env, fmt.Sprintf("%s=%s", safe, v))
	}
	return env
}

func emitAgentProgress(traceID, category, agent, line string) {
	line = strings.TrimSpace(line)
	if line == "" {
		return
	}
	var details map[string]interface{}
	if err := json.Unmarshal([]byte(line), &details); err != nil {
		details = map[string]interface{}{"message": line}
	}
	eventName := "agent_progress"
	if value, ok := details["event"].(string); ok && strings.TrimSpace(value) != "" {
		eventName = strings.TrimSpace(value)
	}
	emit(Event{
		Timestamp: time.Now().UTC().Format(time.RFC3339Nano),
		Level:     "info",
		Source:    "agent",
		TraceID:   traceID,
		Event:     eventName,
		Category:  category,
		Agent:     agent,
		Details:   details,
	})
}

func pythonExecutable() string {
	if value := strings.TrimSpace(os.Getenv("CT_PYTHON")); value != "" {
		return value
	}
	candidates := []string{
		"/opt/homebrew/bin/python3",
		"/usr/local/bin/python3",
		"/usr/bin/python3",
	}
	for _, candidate := range candidates {
		if info, err := os.Stat(candidate); err == nil && !info.IsDir() {
			return candidate
		}
	}
	return "python3"
}

func isSafeScriptPath(scriptPath string) bool {
	clean := filepath.Clean(scriptPath)
	if strings.Contains(clean, "..") {
		return false
	}
	if !strings.HasSuffix(clean, ".py") {
		return false
	}
	parts := strings.Split(clean, string(filepath.Separator))
	if len(parts) < 3 {
		return false
	}
	return true
}

func projectRoot() (string, error) {
	cwd, err := os.Getwd()
	if err != nil {
		return "", err
	}
	dir := cwd
	for i := 0; i < 8; i++ {
		if _, err := os.Stat(filepath.Join(dir, "agents", "labeller", "openai_matrix.py")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	return "", fmt.Errorf("could not locate repository root from %s", cwd)
}

func buildIntentWindowEnv(r *http.Request, cfg Config, source string, req intentWindowExperimentRequest) []string {
	env := os.Environ()
	env = append(env, "SOURCE="+source)
	env = append(env, "ORCHESTRATOR_URL="+internalOrchestratorURL(r, cfg))
	if value := strings.TrimSpace(req.OriginEventID); value != "" {
		env = append(env, "ORIGIN_EVENT_ID="+value)
	}
	if value := strings.TrimSpace(req.CohortHandle); value != "" {
		env = append(env, "COHORT_HANDLE="+value)
	}
	if req.WindowSize != nil {
		env = append(env, fmt.Sprintf("WINDOW_SIZE=%d", *req.WindowSize))
	}
	if req.TimelineLookbackHours != nil {
		env = append(env, fmt.Sprintf("TIMELINE_LOOKBACK_HOURS=%d", *req.TimelineLookbackHours))
	}
	if req.TimelineLookaheadHours != nil {
		env = append(env, fmt.Sprintf("TIMELINE_LOOKAHEAD_HOURS=%d", *req.TimelineLookaheadHours))
	}
	return env
}

func buildExtractionEnv(r *http.Request, cfg Config, source, mode, persist string, req extractionRunRequest) []string {
	env := os.Environ()
	env = append(env, "SOURCE="+source)
	env = append(env, "EXTRACTION_MODE="+mode)
	env = append(env, "PERSIST="+persist)
	env = append(env, "ORCHESTRATOR_URL="+internalOrchestratorURL(r, cfg))
	if value := strings.TrimSpace(firstNonEmpty(req.OriginEventID, req.EventID)); value != "" {
		env = append(env, "ORIGIN_EVENT_ID="+value)
	}
	if value := strings.TrimSpace(req.CohortHandle); value != "" {
		env = append(env, "COHORT_HANDLE="+value)
	}
	if value := strings.TrimSpace(firstNonEmpty(req.RealtorUserID, req.SupabaseUserID)); value != "" {
		env = append(env, "REALTOR_USER_ID="+value)
		env = append(env, "SUPABASE_EMAIL_USER_ID="+value)
	}
	if req.WindowSize != nil {
		env = append(env, fmt.Sprintf("WINDOW_SIZE=%d", *req.WindowSize))
	}
	if req.Limit != nil {
		env = append(env, fmt.Sprintf("EXTRACTION_LIMIT=%d", *req.Limit))
	}
	return env
}

func buildFlowRecognitionEnv(r *http.Request, cfg Config, source string, req flowRecognitionRunRequest) []string {
	env := os.Environ()
	env = append(env, "SOURCE="+source)
	env = append(env, "ORCHESTRATOR_URL="+internalOrchestratorURL(r, cfg))
	if value := strings.ToLower(strings.TrimSpace(req.Mode)); value != "" {
		env = append(env, "EXTRACTION_MODE="+value)
	}
	if value := strings.TrimSpace(firstNonEmpty(req.OriginEventID, req.EventID)); value != "" {
		env = append(env, "ORIGIN_EVENT_ID="+value)
	}
	if value := strings.TrimSpace(req.CohortHandle); value != "" {
		env = append(env, "COHORT_HANDLE="+value)
	}
	if value := strings.TrimSpace(firstNonEmpty(req.RealtorUserID, req.SupabaseUserID)); value != "" {
		env = append(env, "REALTOR_USER_ID="+value)
		env = append(env, "SUPABASE_EMAIL_USER_ID="+value)
	}
	if value := strings.TrimSpace(req.ExtractionRunID); value != "" {
		env = append(env, "EXTRACTION_RUN_ID="+value)
	}
	if req.WindowSize != nil {
		env = append(env, fmt.Sprintf("WINDOW_SIZE=%d", *req.WindowSize))
	}
	if req.Limit != nil {
		env = append(env, fmt.Sprintf("EXTRACTION_LIMIT=%d", *req.Limit))
	}
	return env
}

func extractionArtifactDir() (string, error) {
	root, err := projectRoot()
	if err != nil {
		return "", err
	}
	return filepath.Join(root, "experiments", "extractions"), nil
}

func flowRecognitionArtifactDir() (string, error) {
	root, err := projectRoot()
	if err != nil {
		return "", err
	}
	return filepath.Join(root, "experiments", "flow-recognition"), nil
}

func workflowConfigPath() (string, error) {
	if value := strings.TrimSpace(os.Getenv("CT_WORKFLOW_CONFIG")); value != "" {
		return value, nil
	}
	root, err := projectRoot()
	if err != nil {
		return "", err
	}
	return filepath.Join(root, "config", "closingthreads-workflows.yaml"), nil
}

func normalizeTemplateList(parsed interface{}) []map[string]interface{} {
	var rawTemplates []interface{}
	switch value := parsed.(type) {
	case []interface{}:
		rawTemplates = value
	case map[string]interface{}:
		if nested, ok := value["templates"].([]interface{}); ok {
			rawTemplates = nested
		} else if nested, ok := value["data"].([]interface{}); ok {
			rawTemplates = nested
		}
	}
	templates := make([]map[string]interface{}, 0, len(rawTemplates))
	for _, item := range rawTemplates {
		raw, ok := item.(map[string]interface{})
		if !ok {
			continue
		}
		name := firstString(raw["name"], raw["title"], raw["external_id"], raw["id"])
		externalID := firstString(raw["external_id"])
		keySource := externalID
		if keySource == "" {
			keySource = name
		}
		key := regexp.MustCompile(`[^a-z0-9]+`).ReplaceAllString(strings.ToLower(keySource), "_")
		key = strings.Trim(key, "_")
		templates = append(templates, map[string]interface{}{
			"id":          raw["id"],
			"key":         key,
			"name":        name,
			"external_id": externalID,
			"documents":   arrayOrEmpty(raw["documents"]),
			"submitters":  arrayOrEmpty(raw["submitters"]),
			"metadata":    mapOrEmpty(raw["metadata"]),
		})
	}
	return templates
}

func firstString(values ...interface{}) string {
	for _, value := range values {
		switch typed := value.(type) {
		case string:
			if strings.TrimSpace(typed) != "" {
				return strings.TrimSpace(typed)
			}
		case float64:
			return strconv.FormatFloat(typed, 'f', -1, 64)
		case int:
			return strconv.Itoa(typed)
		}
	}
	return ""
}

func intFrom(value interface{}) int {
	switch typed := value.(type) {
	case int:
		return typed
	case int64:
		return int(typed)
	case float64:
		return int(typed)
	case json.Number:
		parsed, _ := typed.Int64()
		return int(parsed)
	case string:
		parsed, _ := strconv.Atoi(strings.TrimSpace(typed))
		return parsed
	default:
		return 0
	}
}

func floatFrom(value interface{}) float64 {
	switch typed := value.(type) {
	case float64:
		return typed
	case float32:
		return float64(typed)
	case int:
		return float64(typed)
	case json.Number:
		parsed, _ := typed.Float64()
		return parsed
	case string:
		parsed, _ := strconv.ParseFloat(strings.TrimSpace(typed), 64)
		return parsed
	default:
		return 0
	}
}

func boolFrom(value interface{}) bool {
	switch typed := value.(type) {
	case bool:
		return typed
	case string:
		return strings.EqualFold(strings.TrimSpace(typed), "true") || strings.TrimSpace(typed) == "1"
	default:
		return false
	}
}

func interfaceSlice(value interface{}) []interface{} {
	if items, ok := value.([]interface{}); ok {
		return items
	}
	return []interface{}{}
}

func stringSlice(value interface{}) []string {
	items, ok := value.([]interface{})
	if !ok {
		if values, ok := value.([]string); ok {
			return values
		}
		return []string{}
	}
	out := make([]string, 0, len(items))
	for _, item := range items {
		if value := firstString(item); value != "" {
			out = append(out, value)
		}
	}
	return out
}

func mapSlice(value interface{}) []map[string]interface{} {
	items, ok := value.([]interface{})
	if !ok {
		if values, ok := value.([]map[string]interface{}); ok {
			return values
		}
		return []map[string]interface{}{}
	}
	out := make([]map[string]interface{}, 0, len(items))
	for _, item := range items {
		if value, ok := item.(map[string]interface{}); ok {
			out = append(out, value)
		}
	}
	return out
}

func arrayOrEmpty(value interface{}) []interface{} {
	if items, ok := value.([]interface{}); ok {
		return items
	}
	return []interface{}{}
}

func mapOrEmpty(value interface{}) map[string]interface{} {
	if item, ok := value.(map[string]interface{}); ok {
		return item
	}
	return map[string]interface{}{}
}

func requestBaseURL(r *http.Request, cfg Config) string {
	host := strings.TrimSpace(r.Host)
	if host == "" {
		port := cfg.Address
		if strings.Contains(port, ":") {
			port = port[strings.LastIndex(port, ":")+1:]
		}
		host = "127.0.0.1:" + port
	}
	if strings.HasPrefix(host, "0.0.0.0:") {
		host = "127.0.0.1:" + strings.TrimPrefix(host, "0.0.0.0:")
	}
	return "http://" + host
}

func internalOrchestratorURL(r *http.Request, cfg Config) string {
	if value := strings.TrimSpace(os.Getenv("CT_INTERNAL_ORCHESTRATOR_URL")); value != "" {
		return strings.TrimRight(value, "/")
	}
	address := strings.TrimSpace(cfg.Address)
	if address == "" {
		address = defaultAddress
	}
	port := address
	if strings.Contains(port, ":") {
		port = port[strings.LastIndex(port, ":")+1:]
	}
	if port == "" || port == address {
		return requestBaseURL(r, cfg)
	}
	return "http://127.0.0.1:" + port
}

func newTraceID() string {
	raw := make([]byte, 12)
	if _, err := rand.Read(raw); err != nil {
		return fmt.Sprintf("trace-%d", time.Now().UnixNano())
	}
	return "trace-" + hex.EncodeToString(raw)
}

func writeError(w http.ResponseWriter, status int, code string, details map[string]interface{}) {
	payload := map[string]interface{}{
		"error":  code,
		"status": status,
	}
	if details != nil {
		payload["details"] = details
	}
	writeJSON(w, status, payload)
}

func writeJSON(w http.ResponseWriter, status int, payload interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		io.WriteString(w, "{}")
	}
}

func emit(evt Event) {
	recentEvents.add(evt)
	fmt.Println(mustJSON(evt))
}

func mustJSON(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return "{}"
	}
	return string(b)
}
