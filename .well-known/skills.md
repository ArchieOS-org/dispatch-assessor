# ClosingThreads Signal Skills

Generated from structured Go comments. These operations assess and route evidence; workflow recommendations never execute automatically.

## `assess_message`

Run one communication through the deterministic matrix, with one exact closed-enum assessment per question.

- **Endpoint:** `POST /agents/run`
- **Input:** The openai_matrix agent selection plus message text, channel metadata, and the question array.
- **Output:** One validated yes, no, or unclear answer per question, labels, model usage, and execution metadata.
- **Side effects:** Calls the configured OpenAI model and records activity; it does not dispatch business workflows.

## `recognize_flow`

Map stored matrix labels to seller, buyer, landlord, or tenant timeline stages and recommend-only workflow actions.

- **Endpoint:** `POST /api/flow-recognition/run`
- **Input:** A ClosingThreads extraction source, optional event or cohort scope, and an optional saved extraction run.
- **Output:** Timeline candidates, evidence, conflicts, watch signals, document recommendations, and workflow recommendations.
- **Side effects:** Writes a flow-recognition artifact; it does not execute any recommended workflow or tool.

## `plan_signal_drift`

Select adaptive same-conversation context and separate potential partner conversations from pre-labelled email, SMS, and placeholder messages.

- **Endpoint:** `POST /api/signals/plan`
- **Input:** An ordered messages array with event identifiers, channels, conversation metadata, and exact yes/no/unclear matrix answers or derived positive labels.
- **Output:** N+1 or N+3 context, traffic-cop routing, partner review candidates, and a recommend-only API envelope.
- **Side effects:** None. This operation does not classify, send, sign, pay, or invoke downstream tools.

## `estimate_labeling_cost`

Estimate model calls, tokens, batch files, and model spend from observed OpenAI usage for matrix-labelling email, SMS, and placeholder messages.

- **Endpoint:** `GET or POST /api/signals/estimate`
- **Input:** Optional message counts, question count, fallback token assumptions, retry rate, and observed-usage toggle; defaults model 250,000 emails plus 250,000 SMS messages.
- **Output:** Usage provenance, token totals, request volume, and current standard or Batch API cost scenarios.
- **Side effects:** None. This operation performs arithmetic only and does not submit a model batch.

## `read_workflow_rules`

Read or validate and save the recommend-only YAML rules that map detected signals to business actions.

- **Endpoint:** `GET or PUT /api/workflows`
- **Input:** GET takes no body; PUT takes the complete YAML document in a raw field.
- **Output:** The current YAML, or validation and backup metadata after a successful update.
- **Side effects:** PUT writes the YAML and a timestamped backup; configured workflow actions remain recommend-only.
