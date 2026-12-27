#!/bin/sh
# Default single-tenant Compose project. Run from the repository root.
set -eu
umask 077
db() { docker compose exec -T db "$@"; }
case "${1:-}" in
  backup)
    mkdir -p backups
    work=$(mktemp -d backups/eventflow.XXXXXXXX)
    db pg_dump -U eventflow -d eventflow --format=custom --no-owner > "$work/snapshot.partial"
    db pg_restore --list < "$work/snapshot.partial" > /dev/null
    mv "$work/snapshot.partial" "$work/snapshot.dump"
    echo "$work/snapshot.dump"
    ;;
  verify)
    test -s "${2:?provide a trusted dump path}"
    name="restore_check_$(date +%s)_$$"
    db createdb -U eventflow -T template0 "$name"
    # Only clean up a database successfully created by this invocation.
    trap 'db dropdb -U eventflow "$name"' EXIT
    db pg_restore -U eventflow -d "$name" --exit-on-error --single-transaction --no-owner --no-privileges < "$2"
    db psql -X -v ON_ERROR_STOP=1 -U eventflow -d "$name" < scripts/verify-restore.sql
    ;;
  retention)
    db psql -X -v ON_ERROR_STOP=1 -U eventflow -d eventflow < scripts/retention.sql
    ;;
  *) echo "Usage: sh scripts/recovery.sh backup | verify DUMP | retention" >&2; exit 2 ;;
esac
