#!/usr/bin/env bash
# run_db_integration.sh - run tests/db_integration_check.py on a scratch database.
# From the repo root (Git Bash), with the db and spark containers up:
#   bash tests/run_db_integration.sh
# Creates kloudkart_hardening_test from sql/001-007, runs the checks inside the
# Spark container, then drops the scratch database (also on failure). The live
# database is never touched.
set -euo pipefail
cd "$(dirname "$0")/.."
TEST_DB=kloudkart_hardening_test
psql_db() { docker compose exec -T db sh -c "psql -U \"\$POSTGRES_USER\" -v ON_ERROR_STOP=1 -q $*"; }

cleanup() { psql_db -d postgres -c "'DROP DATABASE IF EXISTS $TEST_DB'" >/dev/null || true; }
trap cleanup EXIT

cleanup
psql_db -d postgres -c "'CREATE DATABASE $TEST_DB'"
for f in sql/00[1-7]_*.sql; do
  psql_db -d "$TEST_DB" < "$f" > /dev/null
done
psql_db -d "$TEST_DB" < sql/007_hardening.sql > /dev/null    # idempotent: a second run must succeed
echo "scratch database ready (sql/001-007, 007 applied twice)"

docker compose exec -T -e PGDATABASE="$TEST_DB" spark python3 - < tests/db_integration_check.py
