package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"

	"gopkg.in/yaml.v3"
)

const (
	signalEnvelopeSchema = "closingthreads.signal-flow-envelope.v1"
	pricingAsOf          = "2026-07-17"
)

type signalPolicy struct {
	Outcomes          map[string]float64    `yaml:"outcomes"`
	TriggerScore      float64               `yaml:"trigger_score"`
	Adjacency         signalAdjacencyPolicy `yaml:"adjacency"`
	PartnerAdjacency  signalPartnerPolicy   `yaml:"partner_adjacency"`
	SuppressionLabels map[string]bool       `yaml:"-"`
}

type signalAdjacencyPolicy struct {
	InitialRadius         int      `yaml:"initial_radius"`
	ExpandedRadius        int      `yaml:"expanded_radius"`
	AdditionalSignalScore float64  `yaml:"additional_signal_score"`
	Channels              []string `yaml:"channels"`
}

type signalPartnerPolicy struct {
	MaxHours          int      `yaml:"max_hours"`
	StrongDetailTypes []string `yaml:"strong_detail_types"`
	WeakDetailTypes   []string `yaml:"weak_detail_types"`
	RoleLabels        []string `yaml:"role_labels"`
	RoleValues        []string `yaml:"role_values"`
}

type signalWorkflowConfig struct {
	Mode              string       `yaml:"mode"`
	Functions         []string     `yaml:"functions"`
	SignalPolicy      signalPolicy `yaml:"signal_policy"`
	SuppressionLabels []string     `yaml:"suppression_labels"`
}

type signalPlanRequest struct {
	OriginEventID string                   `json:"origin_event_id"`
	Messages      []map[string]interface{} `json:"messages"`
}

type labelingCostRequest struct {
	EmailCount               *int64   `json:"email_count"`
	SMSCount                 *int64   `json:"sms_count"`
	PlaceholderCount         *int64   `json:"placeholder_count"`
	QuestionCount            *int64   `json:"question_count"`
	AverageEmailTokens       *int64   `json:"average_email_tokens"`
	AverageSMSTokens         *int64   `json:"average_sms_tokens"`
	AveragePlaceholderTokens *int64   `json:"average_placeholder_tokens"`
	PromptOverheadTokens     *int64   `json:"prompt_overhead_tokens"`
	OutputTokensPerQuestion  *int64   `json:"output_tokens_per_question"`
	RetryRate                *float64 `json:"retry_rate"`
	UseObservedUsage         *bool    `json:"use_observed_usage"`
}

type tokenUsageObservation struct {
	ObservedAt       string `json:"observed_at"`
	TraceID          string `json:"trace_id,omitempty"`
	Provider         string `json:"provider"`
	Model            string `json:"model"`
	Channel          string `json:"channel"`
	QuestionCount    int64  `json:"question_count"`
	PromptTokens     int64  `json:"prompt_tokens"`
	CompletionTokens int64  `json:"completion_tokens"`
	InputChars       int64  `json:"input_chars,omitempty"`
}

type tokenUsageChannelAggregate struct {
	SampleCount      int64
	QuestionCalls    int64
	PromptTokens     int64
	CompletionTokens int64
	LatestObservedAt string
}

type tokenUsageAggregate struct {
	Model    string
	Channels map[string]tokenUsageChannelAggregate
}

type modelPrice struct {
	ID               string
	Model            string
	Processing       string
	InputPerMillion  float64
	OutputPerMillion float64
}

var tokenUsageLedgerMu sync.Mutex

func defaultSignalPolicy() signalPolicy {
	return signalPolicy{
		Outcomes:     map[string]float64{"yes": 1, "no": 0, "unclear": 0},
		TriggerScore: 2,
		Adjacency: signalAdjacencyPolicy{
			InitialRadius:         1,
			ExpandedRadius:        3,
			AdditionalSignalScore: 1,
			Channels:              []string{"email", "sms", "placeholder"},
		},
		PartnerAdjacency: signalPartnerPolicy{
			MaxHours:          336,
			StrongDetailTypes: []string{"PROPERTY_ADDRESS", "MLS_NUMBER"},
			WeakDetailTypes:   []string{"POSTAL_CODE"},
			RoleLabels: []string{
				"relationship_lawyer_revealed",
				"relationship_lender_revealed",
				"waiting_on_third_party",
				"third_party_action_requested",
			},
			RoleValues: []string{"lawyer", "lender", "mortgage_broker", "cooperating_agent", "insurer", "inspector"},
		},
		SuppressionLabels: map[string]bool{
			"marketing_email":             true,
			"newsletter_or_market_update": true,
			"personal_non_deal_message":   true,
			"admin_email":                 true,
			"not_deal":                    true,
			"not_deal_relevance":          true,
		},
	}
}

func loadSignalPolicy() (signalPolicy, error) {
	path, err := workflowConfigPath()
	if err != nil {
		return signalPolicy{}, err
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return signalPolicy{}, err
	}
	var config signalWorkflowConfig
	if err := yaml.Unmarshal(raw, &config); err != nil {
		return signalPolicy{}, fmt.Errorf("parse workflow signal_policy: %w", err)
	}
	if config.Mode != "recommend_only" {
		return signalPolicy{}, fmt.Errorf("unsupported workflow mode %q; only recommend_only is allowed", config.Mode)
	}
	policy := config.SignalPolicy
	defaults := defaultSignalPolicy()
	if policy.Outcomes == nil {
		policy.Outcomes = defaults.Outcomes
	}
	if policy.TriggerScore <= 0 {
		policy.TriggerScore = defaults.TriggerScore
	}
	if policy.Adjacency.InitialRadius <= 0 {
		policy.Adjacency.InitialRadius = defaults.Adjacency.InitialRadius
	}
	if policy.Adjacency.ExpandedRadius < policy.Adjacency.InitialRadius {
		policy.Adjacency.ExpandedRadius = defaults.Adjacency.ExpandedRadius
	}
	if policy.Adjacency.AdditionalSignalScore <= 0 {
		policy.Adjacency.AdditionalSignalScore = defaults.Adjacency.AdditionalSignalScore
	}
	if len(policy.Adjacency.Channels) == 0 {
		policy.Adjacency.Channels = defaults.Adjacency.Channels
	}
	if policy.PartnerAdjacency.MaxHours <= 0 {
		policy.PartnerAdjacency.MaxHours = defaults.PartnerAdjacency.MaxHours
	}
	if len(policy.PartnerAdjacency.StrongDetailTypes) == 0 {
		policy.PartnerAdjacency.StrongDetailTypes = defaults.PartnerAdjacency.StrongDetailTypes
	}
	if len(policy.PartnerAdjacency.WeakDetailTypes) == 0 {
		policy.PartnerAdjacency.WeakDetailTypes = defaults.PartnerAdjacency.WeakDetailTypes
	}
	if len(policy.PartnerAdjacency.RoleLabels) == 0 {
		policy.PartnerAdjacency.RoleLabels = defaults.PartnerAdjacency.RoleLabels
	}
	if len(policy.PartnerAdjacency.RoleValues) == 0 {
		policy.PartnerAdjacency.RoleValues = defaults.PartnerAdjacency.RoleValues
	}
	policy.SuppressionLabels = map[string]bool{}
	for _, label := range config.SuppressionLabels {
		policy.SuppressionLabels[normalizeSignalLabel(label)] = true
	}
	if len(policy.SuppressionLabels) == 0 {
		policy.SuppressionLabels = defaults.SuppressionLabels
	}
	for _, outcome := range []string{"yes", "no", "unclear"} {
		if _, ok := policy.Outcomes[outcome]; !ok {
			return signalPolicy{}, fmt.Errorf("signal_policy.outcomes must define %q", outcome)
		}
	}
	return policy, nil
}

// Skill: plan_signal_drift
// Purpose: Select adaptive same-conversation context and separate potential partner conversations from pre-labelled email, SMS, and placeholder messages.
// Endpoint: POST /api/signals/plan
// Input: An ordered messages array with event identifiers, channels, conversation metadata, and exact yes/no/unclear matrix answers or derived positive labels.
// Output: N+1 or N+3 context, traffic-cop routing, partner review candidates, and a recommend-only API envelope.
// SideEffects: None. This operation does not classify, send, sign, pay, or invoke downstream tools.
func signalPlanHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", map[string]interface{}{"method": r.Method})
		return
	}
	var req signalPlanRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 8<<20)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", map[string]interface{}{"error": err.Error()})
		return
	}
	if len(req.Messages) == 0 {
		writeError(w, http.StatusBadRequest, "messages_required", nil)
		return
	}
	policy, err := loadSignalPolicy()
	if err != nil {
		writeError(w, http.StatusInternalServerError, "signal_policy_load_failed", map[string]interface{}{"error": err.Error()})
		return
	}
	plans, summary, err := planSignalDrift(req.Messages, req.OriginEventID, policy)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_signal_messages", map[string]interface{}{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"status":  "ok",
		"policy":  signalPolicyPayload(policy),
		"summary": summary,
		"plans":   plans,
		"notice":  "Recommend-only: no downstream flow or tool was executed.",
	})
}

func planSignalDrift(messages []map[string]interface{}, originEventID string, policy signalPolicy) ([]map[string]interface{}, map[string]interface{}, error) {
	prepared := make([]map[string]interface{}, 0, len(messages))
	allowedChannels := stringSet(policy.Adjacency.Channels)
	for index, original := range messages {
		row := copyMap(original)
		eventID := firstString(row["event_id"])
		if eventID == "" {
			eventID = fmt.Sprintf("message-%d", index+1)
			row["event_id"] = eventID
		}
		if err := validateSignalAnswers(row); err != nil {
			return nil, nil, fmt.Errorf("event %s: %w", eventID, err)
		}
		kind := normalizeSignalLabel(firstString(row["kind"]))
		if kind == "" {
			kind = "email"
			row["kind"] = kind
		}
		if !allowedChannels[kind] {
			return nil, nil, fmt.Errorf("event %s has unsupported channel %q", eventID, kind)
		}
		row["_input_index"] = index
		row["_conversation_key"] = messageConversationKey(row)
		row["_signal_labels"] = signalLabels(row, policy)
		row["_signal_score"] = signalScore(row, policy)
		row["_suppressed"] = signalMessageSuppressed(row, policy)
		prepared = append(prepared, row)
	}

	plans := make([]map[string]interface{}, 0)
	routes := trafficRouteCounts()
	channelCounts := map[string]int{"email": 0, "sms": 0, "placeholder": 0}
	radiusCounts := map[string]int{"n_plus_1": 0, "n_plus_3": 0}
	partnerCount := 0
	assessmentNeededCount := 0
	for _, row := range prepared {
		channelCounts[normalizeSignalLabel(firstString(row["kind"]))]++
		eventID := firstString(row["event_id"])
		if originEventID != "" && eventID != originEventID {
			continue
		}
		if boolFrom(row["_suppressed"]) || floatFrom(row["_signal_score"]) < policy.TriggerScore {
			continue
		}
		plan := planSignalOrigin(prepared, row, policy)
		plans = append(plans, plan)
		route := firstString(mapOrEmpty(plan["traffic_cop"])["route"])
		if _, ok := routes[route]; ok {
			routes[route]++
		}
		appliedRadius := intFrom(plan["applied_radius"])
		if appliedRadius > policy.Adjacency.InitialRadius {
			radiusCounts["n_plus_3"]++
		} else {
			radiusCounts["n_plus_1"]++
		}
		partnerCount += len(mapSlice(plan["partner_candidates"]))
		assessmentNeededCount += len(stringSlice(plan["assessment_needed_event_ids"]))
	}
	return plans, map[string]interface{}{
		"message_count":           len(prepared),
		"origin_count":            len(plans),
		"channel_counts":          channelCounts,
		"applied_radius_counts":   radiusCounts,
		"partner_candidate_count": partnerCount,
		"assessment_needed_count": assessmentNeededCount,
		"routes":                  routes,
	}, nil
}

func mergeSignalCrawlMessages(assessed, source []map[string]interface{}) []map[string]interface{} {
	merged := make([]map[string]interface{}, 0, len(assessed)+len(source))
	seen := map[string]bool{}
	contacts := map[string]string{}
	for _, original := range assessed {
		row := copyMap(original)
		merged = append(merged, row)
		seen[firstString(row["event_id"])] = true
		if contact := normalizeConversationValue(firstString(row["contact_handle"])); contact != "" {
			contacts[contact] = firstString(row["contact_handle"])
		}
	}
	for _, original := range source {
		if eventID := firstString(original["event_id"]); eventID != "" && seen[eventID] {
			continue
		}
		row := copyMap(original)
		from := normalizeConversationValue(firstString(row["from_handle"]))
		to := normalizeConversationValue(firstString(row["to_handle"]))
		if contact := contacts[from]; contact != "" {
			row["contact_handle"] = contact
		} else if contact := contacts[to]; contact != "" {
			row["contact_handle"] = contact
		}
		merged = append(merged, row)
	}
	return merged
}

func planSignalOrigin(messages []map[string]interface{}, origin map[string]interface{}, policy signalPolicy) map[string]interface{} {
	conversationKey := firstString(origin["_conversation_key"])
	conversation := make([]map[string]interface{}, 0)
	for _, row := range messages {
		if firstString(row["_conversation_key"]) == conversationKey {
			conversation = append(conversation, row)
		}
	}
	sortSignalMessages(conversation)
	originIndex := 0
	for index, row := range conversation {
		if firstString(row["event_id"]) == firstString(origin["event_id"]) {
			originIndex = index
			break
		}
	}

	originRoute := firstString(trafficCopRoute(origin)["route"])
	outerSignalIDs := make([]string, 0)
	assessmentNeededIDs := make([]string, 0)
	for index, row := range conversation {
		offset := index - originIndex
		if absInt(offset) <= policy.Adjacency.InitialRadius || absInt(offset) > policy.Adjacency.ExpandedRadius {
			continue
		}
		if !signalMessageAssessed(row) {
			assessmentNeededIDs = append(assessmentNeededIDs, firstString(row["event_id"]))
			continue
		}
		if usefulSignalNeighbor(row, originRoute, policy.Adjacency.AdditionalSignalScore) {
			outerSignalIDs = append(outerSignalIDs, firstString(row["event_id"]))
		}
	}
	appliedRadius := policy.Adjacency.InitialRadius
	if len(outerSignalIDs) > 0 {
		appliedRadius = policy.Adjacency.ExpandedRadius
	}

	selected := make([]map[string]interface{}, 0, appliedRadius*2+1)
	useful := make([]map[string]interface{}, 0)
	rejected := make([]map[string]interface{}, 0)
	for index, row := range conversation {
		offset := index - originIndex
		if absInt(offset) > appliedRadius {
			continue
		}
		selected = append(selected, compactSignalMessage(row, offset))
		if offset == 0 {
			continue
		}
		neighbor := assessedSignalNeighbor(row, offset, originRoute, policy)
		if boolFrom(neighbor["useful"]) {
			useful = append(useful, neighbor)
		} else {
			rejected = append(rejected, neighbor)
		}
	}

	partners := findPartnerCandidates(messages, origin, selected, policy)
	trafficCop := trafficCopRoute(origin)
	selectedIDs := make([]string, 0, len(selected))
	for _, row := range selected {
		selectedIDs = append(selectedIDs, firstString(row["event_id"]))
	}
	envelope := map[string]interface{}{
		"schema":                      signalEnvelopeSchema,
		"mode":                        "recommend_only",
		"origin_event_id":             firstString(origin["event_id"]),
		"conversation_key":            conversationKey,
		"signal_score":                floatFrom(origin["_signal_score"]),
		"trigger_score":               policy.TriggerScore,
		"applied_radius":              appliedRadius,
		"selected_event_ids":          selectedIDs,
		"messages":                    selected,
		"traffic_cop":                 trafficCop,
		"partner_candidates":          partners,
		"assessment_needed_event_ids": assessmentNeededIDs,
		"workflow_recommendations":    interfaceSlice(origin["workflow_recommendations"]),
		"notice":                      "Recommendation only. A downstream consumer must review and explicitly dispatch this envelope.",
	}
	return map[string]interface{}{
		"origin":                      compactSignalMessage(origin, 0),
		"conversation_key":            conversationKey,
		"signal_score":                floatFrom(origin["_signal_score"]),
		"trigger_score":               policy.TriggerScore,
		"initial_radius":              policy.Adjacency.InitialRadius,
		"expanded_radius":             policy.Adjacency.ExpandedRadius,
		"applied_radius":              appliedRadius,
		"expansion_reason":            expansionReason(outerSignalIDs, assessmentNeededIDs),
		"outer_signal_event_ids":      outerSignalIDs,
		"assessment_needed_event_ids": assessmentNeededIDs,
		"selected_messages":           selected,
		"useful_neighbors":            useful,
		"rejected_neighbors":          rejected,
		"partner_candidates":          partners,
		"traffic_cop":                 trafficCop,
		"api_payload":                 envelope,
	}
}

func expansionReason(outerSignalIDs, assessmentNeededIDs []string) string {
	if len(outerSignalIDs) == 0 {
		if len(assessmentNeededIDs) > 0 {
			return "N+1 context was retained provisionally; unassessed messages at offsets 2 or 3 must pass through assess_message before expansion is decided."
		}
		return "No compatible signal appeared at offsets 2 or 3, so only N+1 context was retained."
	}
	return "A compatible signal appeared at offset 2 or 3, so N+3 context was retained."
}

func assessedSignalNeighbor(row map[string]interface{}, offset int, originRoute string, policy signalPolicy) map[string]interface{} {
	score := floatFrom(row["_signal_score"])
	suppressed := boolFrom(row["_suppressed"])
	assessed := signalMessageAssessed(row)
	route := trafficCopRoute(row)
	neighborRoute := firstString(route["route"])
	useful := assessed && !suppressed && score >= policy.Adjacency.AdditionalSignalScore && routesCompatible(originRoute, neighborRoute)
	reason := ""
	switch {
	case !assessed:
		reason = "message has not been assessed by the matrix"
	case suppressed:
		reason = "message is suppressed"
	case score < policy.Adjacency.AdditionalSignalScore:
		reason = "no additional positive matrix signal"
	case !routesCompatible(originRoute, neighborRoute):
		reason = "signal belongs to a different traffic route"
	}
	return map[string]interface{}{
		"relation":         offsetRelation(offset),
		"offset":           offset,
		"event_id":         firstString(row["event_id"]),
		"kind":             firstString(row["kind"]),
		"subject":          firstString(row["subject"]),
		"from_handle":      firstString(row["from_handle"]),
		"to_handle":        firstString(row["to_handle"]),
		"contact_handle":   firstString(row["contact_handle"]),
		"occurred_at":      firstString(row["occurred_at"]),
		"traffic_cop":      route,
		"signal_score":     score,
		"positive_labels":  stringSlice(row["_signal_labels"]),
		"assessed":         assessed,
		"suppressed":       suppressed,
		"useful":           useful,
		"rejection_reason": reason,
	}
}

func usefulSignalNeighbor(row map[string]interface{}, originRoute string, threshold float64) bool {
	if !signalMessageAssessed(row) || boolFrom(row["_suppressed"]) || floatFrom(row["_signal_score"]) < threshold {
		return false
	}
	return routesCompatible(originRoute, firstString(trafficCopRoute(row)["route"]))
}

func routesCompatible(originRoute, candidateRoute string) bool {
	return originRoute == "" || originRoute == "uncertain" || candidateRoute == "" || candidateRoute == "uncertain" || originRoute == candidateRoute
}

func validateSignalAnswers(row map[string]interface{}) error {
	for _, value := range []interface{}{row["answers"], row["matrix_answers"]} {
		switch answers := value.(type) {
		case map[string]interface{}:
			for question, raw := range answers {
				if err := validateSignalOutcome(question, raw); err != nil {
					return err
				}
			}
		case []interface{}:
			for index, raw := range answers {
				answer, ok := raw.(map[string]interface{})
				if !ok {
					return fmt.Errorf("answers[%d] must be an object", index)
				}
				if err := validateSignalOutcome(firstNonEmpty(firstString(answer["id"]), fmt.Sprintf("answers[%d]", index)), answer["answer"]); err != nil {
					return err
				}
			}
		case nil:
		default:
			return fmt.Errorf("answers must be an object or array")
		}
	}
	return nil
}

func validateSignalOutcome(question string, raw interface{}) error {
	value, ok := raw.(string)
	if !ok || (value != "yes" && value != "no" && value != "unclear") {
		return fmt.Errorf("answer for %s must be exactly yes, no, or unclear", question)
	}
	return nil
}

func signalLabels(row map[string]interface{}, policy signalPolicy) []string {
	labels := map[string]bool{}
	add := func(value string) {
		value = normalizeSignalLabel(value)
		if value == "" || strings.HasPrefix(value, "not_") || policy.SuppressionLabels[value] {
			return
		}
		labels[value] = true
	}
	for _, value := range stringSlice(row["positive_labels"]) {
		add(value)
	}
	if values, ok := row["labels"].(map[string]interface{}); ok {
		for _, raw := range values {
			add(firstString(raw))
		}
	}
	for _, rawAnswers := range []interface{}{row["answers"], row["matrix_answers"]} {
		switch answers := rawAnswers.(type) {
		case map[string]interface{}:
			for question, raw := range answers {
				if raw == "yes" {
					add(question)
				}
			}
		case []interface{}:
			for _, raw := range answers {
				answer, ok := raw.(map[string]interface{})
				if !ok || answer["answer"] != "yes" {
					continue
				}
				add(firstNonEmpty(firstString(answer["label"]), firstString(answer["feature"]), firstString(answer["id"])))
			}
		}
	}
	out := make([]string, 0, len(labels))
	for label := range labels {
		out = append(out, label)
	}
	sort.Strings(out)
	return out
}

func signalScore(row map[string]interface{}, policy signalPolicy) float64 {
	return float64(len(stringSlice(row["_signal_labels"]))) * policy.Outcomes["yes"]
}

func signalMessageAssessed(row map[string]interface{}) bool {
	return row["answers"] != nil || row["matrix_answers"] != nil || row["labels"] != nil || row["positive_labels"] != nil ||
		len(interfaceSlice(row["workflow_recommendations"])) > 0 || len(interfaceSlice(row["watch_signals"])) > 0 || len(mapSlice(row["candidate_flows"])) > 0
}

func signalMessageSuppressed(row map[string]interface{}, policy signalPolicy) bool {
	for _, reason := range stringSlice(row["suppression_reasons"]) {
		if policy.SuppressionLabels[normalizeSignalLabel(reason)] {
			return true
		}
	}
	for _, value := range stringSlice(row["positive_labels"]) {
		if policy.SuppressionLabels[normalizeSignalLabel(value)] {
			return true
		}
	}
	if labels, ok := row["labels"].(map[string]interface{}); ok {
		for _, raw := range labels {
			if policy.SuppressionLabels[normalizeSignalLabel(firstString(raw))] {
				return true
			}
		}
	}
	return false
}

func messageConversationKey(row map[string]interface{}) string {
	for _, key := range []string{"conversation_key", "thread_key", "thread_id", "cohort_handle", "contact_handle"} {
		if value := normalizeConversationValue(firstString(row[key])); value != "" {
			return key + ":" + value
		}
	}
	participants := make([]string, 0, 2)
	for _, key := range []string{"from_handle", "to_handle"} {
		if value := normalizeConversationValue(firstString(row[key])); value != "" {
			participants = append(participants, value)
		}
	}
	sort.Strings(participants)
	if len(participants) > 0 {
		return "participants:" + strings.Join(participants, "|")
	}
	return "event:" + firstString(row["event_id"])
}

func normalizeConversationValue(value string) string {
	return strings.ToLower(strings.TrimSpace(value))
}

func sortSignalMessages(messages []map[string]interface{}) {
	sort.SliceStable(messages, func(i, j int) bool {
		left := parseFlexibleTime(firstString(messages[i]["occurred_at"]))
		right := parseFlexibleTime(firstString(messages[j]["occurred_at"]))
		if left.Equal(right) {
			return intFrom(messages[i]["_input_index"]) < intFrom(messages[j]["_input_index"])
		}
		if left.IsZero() {
			return false
		}
		if right.IsZero() {
			return true
		}
		return left.Before(right)
	})
}

func compactSignalMessage(row map[string]interface{}, offset int) map[string]interface{} {
	return map[string]interface{}{
		"event_id":         firstString(row["event_id"]),
		"kind":             firstString(row["kind"]),
		"occurred_at":      firstString(row["occurred_at"]),
		"subject":          firstString(row["subject"]),
		"body":             firstNonEmpty(firstString(row["body"]), firstString(row["text"])),
		"from_handle":      firstString(row["from_handle"]),
		"to_handle":        firstString(row["to_handle"]),
		"contact_handle":   firstString(row["contact_handle"]),
		"conversation_key": firstString(row["_conversation_key"]),
		"offset":           offset,
		"relation":         offsetRelation(offset),
		"assessed":         signalMessageAssessed(row),
		"signal_score":     floatFrom(row["_signal_score"]),
		"positive_labels":  stringSlice(row["_signal_labels"]),
		"details_found":    interfaceSlice(row["details_found"]),
		"selected_flow":    firstString(row["selected_flow"]),
		"selected_stage":   firstString(row["selected_stage"]),
	}
}

type signalDetail struct {
	Type  string
	Value string
}

func findPartnerCandidates(messages []map[string]interface{}, origin map[string]interface{}, selected []map[string]interface{}, policy signalPolicy) []map[string]interface{} {
	strong := stringSet(policy.PartnerAdjacency.StrongDetailTypes)
	weak := stringSet(policy.PartnerAdjacency.WeakDetailTypes)
	roles := stringSet(policy.PartnerAdjacency.RoleLabels)
	roleValues := stringSet(policy.PartnerAdjacency.RoleValues)
	originDetails := map[string]signalDetail{}
	selectedIDs := map[string]bool{}
	for _, row := range selected {
		selectedIDs[firstString(row["event_id"])] = true
	}
	for _, row := range messages {
		if !selectedIDs[firstString(row["event_id"])] {
			continue
		}
		for _, detail := range signalDetails(row) {
			detailKey := normalizeSignalLabel(detail.Type)
			if strong[detailKey] || weak[detailKey] {
				originDetails[detail.Type+"\x00"+detail.Value] = detail
			}
		}
	}
	if len(originDetails) == 0 {
		return []map[string]interface{}{}
	}

	originConversation := firstString(origin["_conversation_key"])
	originRoute := firstString(trafficCopRoute(origin)["route"])
	originTime := parseFlexibleTime(firstString(origin["occurred_at"]))
	byConversation := map[string]map[string]interface{}{}
	for _, row := range messages {
		conversation := firstString(row["_conversation_key"])
		if conversation == "" || conversation == originConversation || boolFrom(row["_suppressed"]) {
			continue
		}
		roleLabels := intersectStrings(stringSlice(row["_signal_labels"]), roles)
		if role := normalizeSignalLabel(firstString(row["partner_role"])); roleValues[role] {
			roleLabels = append(roleLabels, "partner_role:"+role)
		}
		if len(roleLabels) == 0 {
			continue
		}
		candidateRoute := firstString(trafficCopRoute(row)["route"])
		if !routesCompatible(originRoute, candidateRoute) {
			continue
		}
		candidateTime := parseFlexibleTime(firstString(row["occurred_at"]))
		if originTime.IsZero() || candidateTime.IsZero() || math.Abs(candidateTime.Sub(originTime).Hours()) > float64(policy.PartnerAdjacency.MaxHours) {
			continue
		}
		matches := make([]signalDetail, 0)
		matchStrength := ""
		for _, detail := range signalDetails(row) {
			if _, ok := originDetails[detail.Type+"\x00"+detail.Value]; !ok {
				continue
			}
			matches = append(matches, detail)
			detailKey := normalizeSignalLabel(detail.Type)
			if strong[detailKey] {
				matchStrength = "strong"
			} else if matchStrength == "" && weak[detailKey] {
				matchStrength = "weak"
			}
		}
		if len(matches) == 0 || matchStrength == "" {
			continue
		}
		matchPayload := make([]map[string]string, 0, len(matches))
		for _, match := range matches {
			matchPayload = append(matchPayload, map[string]string{"type": match.Type, "value": match.Value})
		}
		confidence := 0.65
		if matchStrength == "strong" {
			confidence = 0.90
		}
		candidate := map[string]interface{}{
			"status":                     "review",
			"conversation_key":           conversation,
			"event_id":                   firstString(row["event_id"]),
			"kind":                       firstString(row["kind"]),
			"occurred_at":                firstString(row["occurred_at"]),
			"subject":                    firstString(row["subject"]),
			"from_handle":                firstString(row["from_handle"]),
			"to_handle":                  firstString(row["to_handle"]),
			"role_labels":                roleLabels,
			"shared_transaction_details": matchPayload,
			"match_strength":             matchStrength,
			"confidence":                 confidence,
			"notice":                     "Potential partner conversation only; it was not merged into the selected context.",
		}
		current := byConversation[conversation]
		if current == nil || floatFrom(current["confidence"]) < confidence {
			byConversation[conversation] = candidate
		}
	}
	out := make([]map[string]interface{}, 0, len(byConversation))
	for _, candidate := range byConversation {
		out = append(out, candidate)
	}
	sort.Slice(out, func(i, j int) bool {
		if floatFrom(out[i]["confidence"]) == floatFrom(out[j]["confidence"]) {
			return firstString(out[i]["occurred_at"]) < firstString(out[j]["occurred_at"])
		}
		return floatFrom(out[i]["confidence"]) > floatFrom(out[j]["confidence"])
	})
	return out
}

func signalDetails(row map[string]interface{}) []signalDetail {
	out := make([]signalDetail, 0)
	for _, raw := range interfaceSlice(row["details_found"]) {
		detail, ok := raw.(map[string]interface{})
		if !ok {
			continue
		}
		detailType := strings.ToUpper(strings.TrimSpace(firstNonEmpty(firstString(detail["type"]), firstString(detail["name"]))))
		value := firstNonEmpty(
			firstString(detail["normalized"]),
			firstString(detail["value"]),
			firstString(detail["text"]),
			firstString(detail["span"]),
			firstString(detail["raw"]),
		)
		value = normalizeDetailValue(detailType, value)
		if detailType != "" && value != "" {
			out = append(out, signalDetail{Type: detailType, Value: value})
		}
	}
	return out
}

func normalizeDetailValue(detailType, value string) string {
	value = strings.ToLower(strings.TrimSpace(value))
	if detailType == "MLS_NUMBER" || detailType == "POSTAL_CODE" {
		var b strings.Builder
		for _, char := range value {
			if unicode.IsLetter(char) || unicode.IsDigit(char) {
				b.WriteRune(char)
			}
		}
		return b.String()
	}
	return strings.Join(strings.Fields(value), " ")
}

func intersectStrings(values []string, allowed map[string]bool) []string {
	seen := map[string]bool{}
	for _, value := range values {
		value = normalizeSignalLabel(value)
		if allowed[value] {
			seen[value] = true
		}
	}
	out := make([]string, 0, len(seen))
	for value := range seen {
		out = append(out, value)
	}
	sort.Strings(out)
	return out
}

func signalPolicyPayload(policy signalPolicy) map[string]interface{} {
	return map[string]interface{}{
		"trigger_score": policy.TriggerScore,
		"outcomes":      policy.Outcomes,
		"adjacency": map[string]interface{}{
			"initial_radius":          policy.Adjacency.InitialRadius,
			"expanded_radius":         policy.Adjacency.ExpandedRadius,
			"additional_signal_score": policy.Adjacency.AdditionalSignalScore,
			"channels":                policy.Adjacency.Channels,
		},
		"partner_adjacency": map[string]interface{}{
			"max_hours":           policy.PartnerAdjacency.MaxHours,
			"strong_detail_types": policy.PartnerAdjacency.StrongDetailTypes,
			"weak_detail_types":   policy.PartnerAdjacency.WeakDetailTypes,
			"role_labels":         policy.PartnerAdjacency.RoleLabels,
			"role_values":         policy.PartnerAdjacency.RoleValues,
		},
	}
}

func recordOpenAITokenUsage(raw json.RawMessage) error {
	observation, ok, err := parseOpenAITokenUsage(raw)
	if err != nil || !ok {
		return err
	}
	path, err := tokenUsageLedgerPath()
	if err != nil {
		return err
	}
	line, err := json.Marshal(observation)
	if err != nil {
		return err
	}

	tokenUsageLedgerMu.Lock()
	defer tokenUsageLedgerMu.Unlock()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer file.Close()
	if _, err := file.Write(append(line, '\n')); err != nil {
		return err
	}
	return nil
}

func parseOpenAITokenUsage(raw json.RawMessage) (tokenUsageObservation, bool, error) {
	var payload map[string]interface{}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return tokenUsageObservation{}, false, fmt.Errorf("parse agent usage output: %w", err)
	}
	provider := strings.ToLower(strings.TrimSpace(firstString(payload["provider"])))
	if provider != "openai" || strings.ToLower(strings.TrimSpace(firstString(payload["status"]))) != "ok" {
		return tokenUsageObservation{}, false, nil
	}
	channel := strings.ToLower(strings.TrimSpace(firstString(payload["kind"])))
	if channel != "email" && channel != "sms" && channel != "placeholder" {
		return tokenUsageObservation{}, false, nil
	}
	usage := mapOrEmpty(payload["usage"])
	output := mapOrEmpty(payload["output"])
	counts := mapOrEmpty(output["counts"])
	if intFrom(counts["failed"]) > 0 {
		return tokenUsageObservation{}, false, nil
	}
	questionCount := int64(intFrom(counts["questions"]))
	if questionCount == 0 {
		questionCount = int64(len(mapSlice(output["answers"])))
	}
	observation := tokenUsageObservation{
		ObservedAt:       time.Now().UTC().Format(time.RFC3339Nano),
		TraceID:          firstString(payload["trace_id"]),
		Provider:         provider,
		Model:            strings.TrimSpace(firstString(payload["model"])),
		Channel:          channel,
		QuestionCount:    questionCount,
		PromptTokens:     int64(intFrom(usage["prompt_tokens"])),
		CompletionTokens: int64(intFrom(usage["completion_tokens"])),
		InputChars:       int64(intFrom(payload["input_chars"])),
	}
	if observation.Model == "" || observation.QuestionCount <= 0 || observation.PromptTokens <= 0 {
		return tokenUsageObservation{}, false, nil
	}
	return observation, true, nil
}

func tokenUsageLedgerPath() (string, error) {
	root, err := projectRoot()
	if err != nil {
		return "", err
	}
	return filepath.Join(root, "experiments", "extractions", "token-usage.jsonl"), nil
}

func loadObservedOpenAIUsage(model string) (tokenUsageAggregate, error) {
	aggregate := tokenUsageAggregate{Model: model, Channels: map[string]tokenUsageChannelAggregate{}}
	path, err := tokenUsageLedgerPath()
	if err != nil {
		return aggregate, err
	}
	file, err := os.Open(path)
	if os.IsNotExist(err) {
		return aggregate, nil
	}
	if err != nil {
		return aggregate, err
	}
	defer file.Close()

	seen := map[string]bool{}
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)
	for scanner.Scan() {
		var observation tokenUsageObservation
		if err := json.Unmarshal(scanner.Bytes(), &observation); err != nil {
			continue
		}
		if observation.Provider != "openai" || observation.Model != model || observation.QuestionCount <= 0 || observation.PromptTokens <= 0 {
			continue
		}
		if observation.Channel != "email" && observation.Channel != "sms" && observation.Channel != "placeholder" {
			continue
		}
		if observation.TraceID != "" {
			key := observation.Model + "\x00" + observation.TraceID
			if seen[key] {
				continue
			}
			seen[key] = true
		}
		channel := aggregate.Channels[observation.Channel]
		channel.SampleCount++
		channel.QuestionCalls += observation.QuestionCount
		channel.PromptTokens += observation.PromptTokens
		channel.CompletionTokens += observation.CompletionTokens
		if observation.ObservedAt > channel.LatestObservedAt {
			channel.LatestObservedAt = observation.ObservedAt
		}
		aggregate.Channels[observation.Channel] = channel
	}
	if err := scanner.Err(); err != nil {
		return aggregate, err
	}
	return aggregate, nil
}

// Skill: estimate_labeling_cost
// Purpose: Estimate model calls, tokens, batch files, and model spend from observed OpenAI usage for matrix-labelling email, SMS, and placeholder messages.
// Endpoint: GET or POST /api/signals/estimate
// Input: Optional message counts, question count, fallback token assumptions, retry rate, and observed-usage toggle; defaults model 250,000 emails plus 250,000 SMS messages.
// Output: Usage provenance, token totals, request volume, and current standard or Batch API cost scenarios.
// SideEffects: None. This operation performs arithmetic only and does not submit a model batch.
func labelingCostHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", map[string]interface{}{"method": r.Method})
		return
	}
	var req labelingCostRequest
	if r.Method == http.MethodPost {
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
			writeError(w, http.StatusBadRequest, "invalid_json", map[string]interface{}{"error": err.Error()})
			return
		}
	}
	observed := tokenUsageAggregate{Model: envOrDefault("OPENAI_MODEL", "gpt-4.1-mini"), Channels: map[string]tokenUsageChannelAggregate{}}
	var usageLoadError string
	if boolValue(req.UseObservedUsage, true) {
		var err error
		observed, err = loadObservedOpenAIUsage(observed.Model)
		if err != nil {
			usageLoadError = err.Error()
		}
	}
	payload, err := estimateLabelingCostWithObserved(req, observed)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_cost_assumptions", map[string]interface{}{"error": err.Error()})
		return
	}
	if usageLoadError != "" {
		payload["usage_load_error"] = usageLoadError
	}
	writeJSON(w, http.StatusOK, payload)
}

func estimateLabelingCost(req labelingCostRequest) (map[string]interface{}, error) {
	return estimateLabelingCostWithObserved(req, tokenUsageAggregate{Channels: map[string]tokenUsageChannelAggregate{}})
}

func estimateLabelingCostWithObserved(req labelingCostRequest, observed tokenUsageAggregate) (map[string]interface{}, error) {
	emailCount := int64Value(req.EmailCount, 250000)
	smsCount := int64Value(req.SMSCount, 250000)
	placeholderCount := int64Value(req.PlaceholderCount, 0)
	questionCount := int64Value(req.QuestionCount, 226)
	emailTokens := int64Value(req.AverageEmailTokens, 300)
	smsTokens := int64Value(req.AverageSMSTokens, 40)
	placeholderTokens := int64Value(req.AveragePlaceholderTokens, 40)
	overheadTokens := int64Value(req.PromptOverheadTokens, 300)
	outputTokens := int64Value(req.OutputTokensPerQuestion, 1)
	retryRate := float64Value(req.RetryRate, 0.02)
	for name, value := range map[string]int64{
		"email_count": emailCount, "sms_count": smsCount, "placeholder_count": placeholderCount,
		"question_count": questionCount, "average_email_tokens": emailTokens, "average_sms_tokens": smsTokens,
		"average_placeholder_tokens": placeholderTokens, "prompt_overhead_tokens": overheadTokens,
		"output_tokens_per_question": outputTokens,
	} {
		if value < 0 {
			return nil, fmt.Errorf("%s cannot be negative", name)
		}
	}
	if questionCount == 0 {
		return nil, fmt.Errorf("question_count must be greater than zero")
	}
	if retryRate < 0 || retryRate > 1 {
		return nil, fmt.Errorf("retry_rate must be between 0 and 1")
	}

	messageCount := emailCount + smsCount + placeholderCount
	baseCalls := messageCount * questionCount
	retryMultiplier := 1 + retryRate
	expectedCalls := int64(math.Ceil(float64(baseCalls) * retryMultiplier))
	useObserved := boolValue(req.UseObservedUsage, true)
	channelCounts := map[string]int64{"email": emailCount, "sms": smsCount, "placeholder": placeholderCount}
	fallbackPromptTokens := map[string]float64{
		"email":       float64(emailTokens + overheadTokens),
		"sms":         float64(smsTokens + overheadTokens),
		"placeholder": float64(placeholderTokens + overheadTokens),
	}
	inputTokensPerQuestion := map[string]float64{}
	outputTokensByChannel := map[string]float64{}
	usageChannels := map[string]interface{}{}
	observedChannels := 0
	fallbackChannels := 0
	observedSampleCount := int64(0)
	for _, channelName := range []string{"email", "sms", "placeholder"} {
		channel := observed.Channels[channelName]
		inputPerQuestion := fallbackPromptTokens[channelName]
		outputPerQuestion := float64(outputTokens)
		source := "fallback_assumption"
		if useObserved && channel.QuestionCalls > 0 {
			inputPerQuestion = float64(channel.PromptTokens) / float64(channel.QuestionCalls)
			outputPerQuestion = float64(channel.CompletionTokens) / float64(channel.QuestionCalls)
			source = "observed_openai"
			observedChannels++
			observedSampleCount += channel.SampleCount
		} else if channelCounts[channelName] > 0 {
			fallbackChannels++
		}
		inputTokensPerQuestion[channelName] = inputPerQuestion
		outputTokensByChannel[channelName] = outputPerQuestion
		usageChannels[channelName] = map[string]interface{}{
			"source":                     source,
			"sample_count":               channel.SampleCount,
			"question_calls":             channel.QuestionCalls,
			"input_tokens_per_question":  roundTokenRate(inputPerQuestion),
			"output_tokens_per_question": roundTokenRate(outputPerQuestion),
			"latest_observed_at":         channel.LatestObservedAt,
		}
	}
	baseInputTokens := float64(questionCount) * (float64(emailCount)*inputTokensPerQuestion["email"] +
		float64(smsCount)*inputTokensPerQuestion["sms"] +
		float64(placeholderCount)*inputTokensPerQuestion["placeholder"])
	baseOutputTokens := float64(questionCount) * (float64(emailCount)*outputTokensByChannel["email"] +
		float64(smsCount)*outputTokensByChannel["sms"] +
		float64(placeholderCount)*outputTokensByChannel["placeholder"])
	expectedInputTokens := baseInputTokens * retryMultiplier
	expectedOutputTokens := baseOutputTokens * retryMultiplier
	batchFiles := int64(math.Ceil(float64(expectedCalls) / 50000))

	prices := []modelPrice{
		{ID: "gpt-4.1-mini-standard", Model: "gpt-4.1-mini", Processing: "standard", InputPerMillion: 0.40, OutputPerMillion: 1.60},
		{ID: "gpt-4.1-mini-batch", Model: "gpt-4.1-mini", Processing: "batch", InputPerMillion: 0.20, OutputPerMillion: 0.80},
		{ID: "gpt-4.1-nano-batch", Model: "gpt-4.1-nano", Processing: "batch", InputPerMillion: 0.05, OutputPerMillion: 0.20},
		{ID: "gpt-4o-mini-batch", Model: "gpt-4o-mini", Processing: "batch", InputPerMillion: 0.075, OutputPerMillion: 0.30},
	}
	scenarios := make([]map[string]interface{}, 0, len(prices))
	for _, price := range prices {
		inputCost := expectedInputTokens / 1_000_000 * price.InputPerMillion
		outputCost := expectedOutputTokens / 1_000_000 * price.OutputPerMillion
		scenarios = append(scenarios, map[string]interface{}{
			"id":                            price.ID,
			"model":                         price.Model,
			"processing":                    price.Processing,
			"input_usd_per_million_tokens":  price.InputPerMillion,
			"output_usd_per_million_tokens": price.OutputPerMillion,
			"estimated_input_cost_usd":      roundCurrency(inputCost),
			"estimated_output_cost_usd":     roundCurrency(outputCost),
			"estimated_total_cost_usd":      roundCurrency(inputCost + outputCost),
		})
	}
	usageSource := "fallback_assumptions"
	if observedChannels > 0 && fallbackChannels == 0 {
		usageSource = "observed_openai"
	} else if observedChannels > 0 {
		usageSource = "mixed_observed_and_fallback"
	} else if !useObserved {
		usageSource = "manual_assumptions"
	}
	notes := []string{
		"Adjacency planning reuses stored labels, so N+1 or N+3 reads do not add model calls when every message was classified once.",
		"OpenAI Batch API files allow up to 50,000 requests; each matrix question is currently one request.",
	}
	if observedSampleCount > 0 {
		notes = append([]string{"Observed token rates come from successful OpenAI API usage metadata; no message contents or credentials are stored in the usage ledger."}, notes...)
	} else {
		notes = append([]string{"No matching OpenAI usage samples are available for one or more active channels, so those channels use editable fallback assumptions."}, notes...)
	}
	return map[string]interface{}{
		"status": "ok",
		"usage_basis": map[string]interface{}{
			"source":       usageSource,
			"model":        observed.Model,
			"requested":    useObserved,
			"sample_count": observedSampleCount,
			"channels":     usageChannels,
		},
		"assumptions": map[string]interface{}{
			"email_count":                emailCount,
			"sms_count":                  smsCount,
			"placeholder_count":          placeholderCount,
			"question_count":             questionCount,
			"average_email_tokens":       emailTokens,
			"average_sms_tokens":         smsTokens,
			"average_placeholder_tokens": placeholderTokens,
			"prompt_and_metadata_overhead_tokens_per_question": overheadTokens,
			"output_tokens_per_question":                       outputTokens,
			"retry_rate":                                       retryRate,
		},
		"totals": map[string]interface{}{
			"messages":                      messageCount,
			"base_question_calls":           baseCalls,
			"expected_question_calls":       expectedCalls,
			"expected_input_tokens":         int64(math.Ceil(expectedInputTokens)),
			"expected_output_tokens":        int64(math.Ceil(expectedOutputTokens)),
			"batch_files_at_50000_requests": batchFiles,
		},
		"scenarios": scenarios,
		"pricing": map[string]interface{}{
			"as_of":       pricingAsOf,
			"source":      "https://developers.openai.com/api/docs/pricing",
			"batch_guide": "https://developers.openai.com/api/docs/guides/batch",
		},
		"notes": notes,
	}, nil
}

func int64Value(value *int64, fallback int64) int64 {
	if value == nil {
		return fallback
	}
	return *value
}

func float64Value(value *float64, fallback float64) float64 {
	if value == nil {
		return fallback
	}
	return *value
}

func boolValue(value *bool, fallback bool) bool {
	if value == nil {
		return fallback
	}
	return *value
}

func roundTokenRate(value float64) float64 {
	return math.Round(value*100) / 100
}

func roundCurrency(value float64) float64 {
	return math.Round(value*100) / 100
}

func stringSet(values []string) map[string]bool {
	out := make(map[string]bool, len(values))
	for _, value := range values {
		out[normalizeSignalLabel(value)] = true
	}
	return out
}

func normalizeSignalLabel(value string) string {
	return strings.ToLower(strings.TrimSpace(strings.ReplaceAll(value, " ", "_")))
}

func copyMap(source map[string]interface{}) map[string]interface{} {
	out := make(map[string]interface{}, len(source)+8)
	for key, value := range source {
		out[key] = value
	}
	return out
}

func absInt(value int) int {
	if value < 0 {
		return -value
	}
	return value
}
