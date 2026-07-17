#!/usr/bin/env sh
set -eu

root="$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)"
mkdir -p "$root/secrets" "$root/data/postgres" "$root/backups/source" "$root/backups/restic-repo" "$root/backups/staging"

make_secret() {
  path="$1"
  bytes="$2"
  if [ -s "$path" ]; then
    printf 'exists %s\n' "$path"
    return
  fi
  umask 077
  openssl rand -base64 "$bytes" > "$path"
  printf 'created %s\n' "$path"
}

make_secret "$root/secrets/postgres_password" 32
make_secret "$root/secrets/norestic_restic_password" 48
make_secret "$root/secrets/norestic_admin_token" 48

printf '\nNorestic admin token is stored at:\n  %s\n' "$root/secrets/norestic_admin_token"
printf 'Postgres password is stored at:\n  %s\n' "$root/secrets/postgres_password"
