CREATE TABLE IF NOT EXISTS events (
  id text PRIMARY KEY,
  kind text NOT NULL CHECK (lower(kind) IN ('email', 'sms', 'placeholder')),
  occurred_at timestamptz NOT NULL,
  from_handle text NOT NULL DEFAULT '',
  to_handle text NOT NULL DEFAULT '',
  subject text NOT NULL DEFAULT '',
  body text NOT NULL DEFAULT '',
  raw jsonb NOT NULL DEFAULT '{}'::jsonb,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS events_kind_occurred_at_idx
  ON events (lower(kind), occurred_at DESC, id);

CREATE INDEX IF NOT EXISTS events_from_handle_idx
  ON events (lower(from_handle));

CREATE INDEX IF NOT EXISTS events_to_handle_idx
  ON events (lower(to_handle));

COMMENT ON TABLE events IS 'Normalized incoming/outgoing email, SMS, and placeholder messages for ClosingThreads matrix extraction.';
COMMENT ON COLUMN events.kind IS 'email, sms, or placeholder.';
