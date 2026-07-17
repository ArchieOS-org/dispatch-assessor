ALTER TABLE events
  DROP CONSTRAINT IF EXISTS events_kind_check;

ALTER TABLE events
  ADD CONSTRAINT events_kind_check
  CHECK (lower(kind) IN ('email', 'sms', 'placeholder'));

COMMENT ON TABLE events IS 'Normalized incoming/outgoing email, SMS, and placeholder messages for ClosingThreads matrix extraction.';
COMMENT ON COLUMN events.kind IS 'email, sms, or placeholder.';
