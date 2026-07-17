# email-listener

Standalone email listener + relationship tagger for ClosingThreads.

Pulls the configured realtor's `email_cache` out of Supabase into its own
Postgres, then tags each sender with a **relationship role** (lawyer, realtor,
mortgage broker, bulk newsletter, ...). No CRM, no deal tracking, no Warp
dependency — just *listen* and *tag*.

This pipeline is currently **email-only** from Supabase (`email_cache`).
SMS conversations are part of the question-db dataset in the fourpi deployment.

Lifted from `noah-replanning/services/{supabase-puller,timeline}`:

| Piece | Origin | Notes |
|---|---|---|
| `supabase.py`, `mappers.py`, `state.py` | supabase-puller | copied |
| `puller.py`, `realtime.py`, `main.py` | supabase-puller | adapted: write to local DB instead of POSTing to Warp |
| `ingest.py` | timeline `routes_write.ingest_event_data` | slimmed: no deals, blocklist, or pubsub |
| `models.py`, `db.py`, `normalize.py`, `threads.py` | timeline | slimmed to 4 tables |
| `senders/{taxonomy,rules,cooccur,cascade,build_senders}.py` | timeline | copied; cascade made env-configurable |

## How it works

```
Supabase email_cache ──(Realtime push + watermark recovery)──▶ ingest.py ──▶ Postgres (events)
                                                                                   │
                                                          app.tag ────────────────┤
                                                                                   ▼
                                          build_senders (roll up)  →  cascade (classify role)
                                                                                   ▼
                                                                         email_senders.inferred_role
```

The tagging cascade is deterministic (rules, not an LLM):

1. **self** — handles in `CT_SELF_ALIASES` → `noah`
2. **address rules** — handle/domain patterns (`noreply@`, brokerage domains, banks, ESPs, ...)
3. **header / subject sampling** — e.g. "Statement of Adjustments" → lawyer
4. **contacts overlap** — copy role from a matching `clients` row (if you load contacts)
5. **co-occurrence** — someone who always appears alongside a known lawyer → `law_firm_admin`

Confidence convention and the full role vocabulary live in
`app/senders/taxonomy.py`. Human-confirmed rows (`role_reviewed=True`)
are never overwritten.

## Run (Docker)

```sh
cp .env.example .env.local
# paste the service_role key into SUPABASE_SERVICE_KEY
# set CT_SELF_ALIASES to Duncan's sending address(es)

docker compose up -d
docker compose logs -f listener

# tag on demand (or set CT_AUTO_TAG=1 to run it after every recovery round)
docker compose exec listener python -m app.tag
```

Inspect results:

```sh
docker compose exec db psql -U ct -d ct -c \
  "select inferred_role, count(*) from email_senders group by 1 order by 2 desc;"
```

Inspect latest raw messages (plus optional SMS from fourpi mirror):

```sh
# Local email listener data
./scripts/fetch-latest-communications.sh  # plain pipe output
OUTPUT=json ./scripts/fetch-latest-communications.sh  # JSON rows

# Fourpi question DB (requires FOURPI_DB_URL)
SOURCE=fourpi FOURPI_DB_URL="postgresql://warp:pass@127.0.0.1:15432/warp" \
  KIND=all DUNCAN_FILTER=duncan ./scripts/fetch-latest-communications.sh
```

Example one-liner to label fetched records with the OpenAI matrix labeller through the local orchestrator:

```sh
LIMIT=10 KIND=email \
SOURCE=fourpi FOURPI_DB_URL="postgresql://warp:pass@127.0.0.1:15432/warp" \
OUTPUT=json ./scripts/fetch-latest-communications.sh | while read -r line; do
  body=$(jq -r '.body_snippet // empty' <<<"$line")
  event_id=$(jq -r '.event_id // empty' <<<"$line")
  kind=$(jq -r '.kind // "email"' <<<"$line")
  curl -sS -X POST http://127.0.0.1:23030/agents/run \
    -H 'Content-Type: application/json' \
    -d "{\"category\":\"labeller\",\"agent\":\"openai_matrix\",\"input\":{\"event_id\":\"$event_id\",\"kind\":\"$kind\",\"text\":\"$body\"}}" | jq .
done
```

## Live flow observability

The listener emits compact events to the orchestrator UI at
`/events/ingest` when ingestion happens so `/ui` can display near-real-time flow.

Environment:

- `CT_FLOW_EVENTS=1` (default): enable outbound flow events.
- `CT_FLOW_EVENTS_ENDPOINT=http://127.0.0.1:23030/events/ingest` (override to
  match your orchestrator host)
- `CT_ORCHESTRATOR_AGENT_ENDPOINT=http://127.0.0.1:23030/agents/run`
- `REALTOR_USER_ID` / `SUPABASE_EMAIL_USER_ID` / `EMAIL_USER_ID` selects the
  live Supabase mailbox owner. One is required; the listener does not default
  to Duncan unless `CT_ALLOW_DUNCAN_DEFAULT=1` is set intentionally.
- `CT_AUTO_CLASSIFY=1` enables an automatic classifier trigger per incoming email.
- `CT_CLASSIFIER_AGENT=openai_matrix` selects the OpenAI matrix labeller.
- `OPENAI_API_KEY` enables api.openai.com.
- `OPENAI_BASE_URL=https://api.openai.com/v1` can be changed for an
  OpenAI-compatible endpoint.
- `OPENAI_MODEL=gpt-4.1-mini` selects the model for the matrix assessment.
- `CT_CLASSIFIER_QUESTIONS` optional comma-separated list of questions.
- `CT_CLASSIFIER_QUESTIONS_FILE` optional path to question list file. Each line
  is one question, or provide a JSON array/object or portable YAML question set.
  By default this prefers
  `email-listener/questions/phase-drift-v2.portable.yaml`, then the noah
  `phase-drift-v1` file when that repo is present.

## Run (no Docker, quick smoke)

```sh
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
cp .env.example .env.local   # add the service key
set -a; . ./.env.local; set +a
export DATABASE_URL=sqlite:///./email-listener.db   # or point at a Postgres
python -m app.main      # listen
python -m app.tag       # tag
```

## What it deliberately does NOT do

- No deals, milestones, routing, NER, or LLM classification.
- No UI or API — it's a background pipeline writing to Postgres.
- Co-occurrence and contacts-overlap stages stay quiet until there's
  thread volume / a `clients` table to work with. Address, header, and
  subject rules carry the early tagging.

## Loading contacts (optional)

The contacts-overlap stage matches `clients.email` to sender handles. If
you want it active, insert rows into `clients` (id, name, email, role).
There's no importer here yet — Warp's `/data/contacts` + Apple-contacts
JSON importer is the reference if you decide to add one.
