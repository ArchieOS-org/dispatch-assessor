# Local Postgres + Norestic

This repo includes a local Docker Compose stack for a tailnet-reachable
PostgreSQL database and a Norestic sidecar for encrypted restic snapshots.

## Services

- Postgres: `postgres:latest`
- Norestic: built from `../norestic`
- Default Postgres tailnet URL: `100.64.0.1:5432`
- Default Norestic tailnet UI: `http://100.64.0.1:8088`

Both published ports bind to `100.64.0.1` by default. Override
`POSTGRES_BIND_ADDR` or `NORESTIC_BIND_ADDR` in `.env` if this host's tailnet IP
changes.

## First Run

```sh
scripts/init-local-postgres-secrets.sh
docker compose up -d --build
```

The app reads normalized communications from the `public.events` table. Apply
the schema to an already-initialized database with:

```sh
PGPASSWORD="$(cat secrets/postgres_password)" psql \
  -h 100.64.0.1 -p 5432 -U closingthreads -d closingthreads \
  -v ON_ERROR_STOP=1 -f db/init/001-events.sql
PGPASSWORD="$(cat secrets/postgres_password)" psql \
  -h 100.64.0.1 -p 5432 -U closingthreads -d closingthreads \
  -v ON_ERROR_STOP=1 -f db/init/002-placeholder-channel.sql
```

Email, SMS, and placeholder ingestors should insert one row per message with:

```text
id, kind, occurred_at, from_handle, to_handle, subject, body, raw
```

`kind` must be `email`, `sms`, or `placeholder`. `raw` can hold the
provider-specific payload. The planner recognizes these optional normalized
keys in `raw`:

```text
conversation_key, thread_key, thread_id, contact_id, client_id,
partner_role, participant_role
```

Use a stable conversation or contact key to join email and SMS handles into one
chronological matter. Recognized partner roles remain review candidates and are
never merged automatically.

The Norestic admin token is stored in:

```text
secrets/norestic_admin_token
```

## Backup Now

```sh
scripts/backup-postgres-now.sh
```

Each snapshot contains:

```text
data/db/closingthreads.sql.gz
```

That file is produced with `pg_dump --clean --if-exists --no-owner --no-acl`.

## Restore A Snapshot

In the Norestic UI, copy a snapshot ID, then run:

```sh
scripts/restore-postgres-snapshot.sh <snapshot-id>
```

For non-interactive restore:

```sh
scripts/restore-postgres-snapshot.sh <snapshot-id> --yes
```

Restore is destructive to objects covered by the SQL dump.
