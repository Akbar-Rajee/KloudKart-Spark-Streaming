#!/usr/bin/env bash
# ops.sh - start / stop / check the Kloud Kart streaming job (runs INSIDE the
# Spark container). From the repo root on the host (PowerShell or Git Bash):
#
#   docker compose exec spark bash /opt/kloudkart/jobs/ops.sh status
#   docker compose exec spark bash /opt/kloudkart/jobs/ops.sh start
#   docker compose exec spark bash /opt/kloudkart/jobs/ops.sh stop      # graceful
#   docker compose exec spark bash /opt/kloudkart/jobs/ops.sh kill      # hard kill -9 (drills only)
#   docker compose exec spark bash /opt/kloudkart/jobs/ops.sh logs      # last batches
#
# By default every command acts on the ACTIVE version recorded in the database
# (kloudkart.active_version, switched with sql/set_active_version.sql), so after a
# cutover nobody has to remember a -e flag. Pass -e QUERY_NAME=... only to act on
# another version on purpose (load tests, rollback); the job's own guard still
# refuses to START a version that is not the active one.
# If a job is RUNNING, stop/kill/status/logs act on that job's own version (read
# from the process), so a database outage cannot point them at the wrong one.
#
# Exit codes: 0 ok; 1 failed; 3 refused (start) or not running (status).
set -euo pipefail
# Under pipefail, `tail ... | grep -q` can fail even when grep matched (grep exits at
# the first match and tail dies of SIGPIPE), so matches below read from <(tail ...).
pids() { pgrep -f "SparkSubmit.*stream_events.py" || true; }

if [ -z "${QUERY_NAME:-}" ] && [ -n "$(pids)" ]; then
  # the running job's own settings: the truth for stop/kill/status/logs
  RUNNING_ENV="$(tr '\0' '\n' < "/proc/$(pids | head -1)/environ" 2>/dev/null || true)"
  QUERY_NAME="$(sed -n 's/^QUERY_NAME=//p' <<< "$RUNNING_ENV")"
  SB="$(sed -n 's/^SCOREBOARD_VERSION=//p' <<< "$RUNNING_ENV")"
  if [ -n "$SB" ]; then export SCOREBOARD_VERSION="${SCOREBOARD_VERSION:-$SB}"; fi
fi
if [ -z "${QUERY_NAME:-}" ]; then
  ACTIVE="$(python3 - 2>/dev/null <<'PY'
try:
    import psycopg
    with psycopg.connect(connect_timeout=5) as c:   # PG* variables from .env
        row = c.execute("SELECT query_name, scoreboard_version FROM kloudkart.active_version").fetchone()
        print(*row)
except Exception:
    pass                                            # no table yet, or database down: fall back below
PY
)" || ACTIVE=""
  QUERY_NAME="${ACTIVE%% *}"
  if [ -n "$QUERY_NAME" ]; then export SCOREBOARD_VERSION="${SCOREBOARD_VERSION:-${ACTIVE##* }}"; fi
  if [ -z "$QUERY_NAME" ]; then
    echo "note: active version unknown (database unreachable?); assuming shopper_events_v1" >&2
    QUERY_NAME=shopper_events_v1
  fi
fi
export QUERY_NAME
LOG_DIR="${LOG_DIR:-/opt/kloudkart/logs}"
JOB=/opt/kloudkart/jobs/stream_events.py
OUT="$LOG_DIR/${QUERY_NAME}.stdout"
STATUS="$LOG_DIR/status_${QUERY_NAME}.json"
mkdir -p "$LOG_DIR"

case "${1:-status}" in
  start)
    # one start at a time: without the lock, two starts a second apart both see
    # "not running" and both launch a job on the same checkpoint
    exec 9> "$LOG_DIR/.ops_start.lock"
    if ! flock -n 9; then echo "REFUSED: another 'ops start' is in progress."; exit 3; fi
    if [ -n "$(pids)" ]; then
      echo "REFUSED: a streaming job is already running (pid $(pids | tr '\n' ' '))."
      echo "Two copies writing one checkpoint can corrupt it. Stop it first."
      exit 1
    fi
    rm -f "$LOG_DIR/STOP_${QUERY_NAME}"
    echo "$(date -u +%FT%TZ) ops.sh start QUERY_NAME=$QUERY_NAME FAULT_INJECT=${FAULT_INJECT:-}" >> "$OUT"
    # only look at log lines written AFTER this start, never an older run's
    BEFORE=$(wc -l < "$OUT")
    nohup spark-submit "$JOB" >> "$OUT" 2>&1 9>&- &   # the job must not inherit the lock
    # Start-up includes a first listing of landing/: ~25 s with archiving on (the
    # default since 2026-12-18), but 86-91 s when the day's files stay in landing/
    # (Drill 1, 2026-12-17), so allow 300 s by default; START_WAIT_S overrides.
    WAIT_S="${START_WAIT_S:-300}"
    for _ in $(seq 1 $((WAIT_S / 2))); do
      sleep 2
      if grep -q '"event": "query_started"' <(tail -n +"$((BEFORE + 1))" "$OUT"); then
        echo "started: $QUERY_NAME (pid $(pids | head -1)); log: logs/${QUERY_NAME}.log"
        exit 0
      fi
      if grep -q '"result": "REFUSED"' <(tail -n +"$((BEFORE + 1))" "$OUT"); then
        REF="$(grep '"result": "REFUSED"' <(tail -n +"$((BEFORE + 1))" "$OUT") | tail -1)"
        GUARD="$(echo "$REF" | sed 's/.*"event": "\([a-z_]*\)".*/\1/')"
        echo "REFUSED by the ${GUARD//_/ }:"
        echo "$REF" | sed 's/.*"reason": "\([^"]*\)".*/  \1/'
        if [ "$GUARD" = active_version_guard ]; then
          echo "  -> docs/operations/runbook.md, section 6 (Drill 2): start the active version, or switch it deliberately"
        else
          echo "  -> docs/operations/runbook.md, section 'Checkpoint: deleted, lost or out of step'"
        fi
        exit 3
      fi
      if [ -z "$(pids)" ]; then
        echo "FAILED: the job exited during start-up. Last lines:"; tail -n 5 "$OUT"; exit 1
      fi
    done
    echo "WARNING: no query_started line after ${WAIT_S} s; check: ops.sh logs"; exit 1 ;;

  stop)
    if [ -z "$(pids)" ]; then echo "not running"; exit 0; fi
    touch "$LOG_DIR/STOP_${QUERY_NAME}"
    echo "stop requested: finishing the batch in flight..."
    for i in $(seq 1 60); do
      sleep 2
      if [ -z "$(pids)" ]; then echo "stopped cleanly"; exit 0; fi
    done
    echo "still running after 120 s; use 'ops.sh kill' (safe: writes are idempotent)"; exit 1 ;;

  kill)
    P="$(pids)"
    if [ -z "$P" ]; then echo "not running"; exit 0; fi
    echo "$(date -u +%FT%TZ) ops.sh kill -9 pid $P" | tee -a "$OUT"
    pkill -9 -f "SparkSubmit.*stream_events.py" || true   # may have died on its own meanwhile
    pkill -9 -f "python3.*stream_events.py" 2>/dev/null || true
    echo "killed" ;;

  status)
    P="$(pids)"
    echo "process : ${P:+running (pid $(echo $P | tr '\n' ' '))}${P:-NOT RUNNING}"
    if [ -f "$STATUS" ]; then
      # the status file is written by the job itself, so after a crash it still says
      # "running": label it, so nobody trusts a dead job's last words
      AGE=$(( $(date +%s) - $(stat -c %Y "$STATUS") ))
      if [ -n "$P" ]; then LABEL="status  :"; else LABEL="LAST status the job wrote (${AGE} s ago; job not running, so STALE):"; fi
      echo "$LABEL $(tr -d '\n' < "$STATUS" | sed 's/  */ /g')"
    fi
    python3 - <<'PY' || true
import os, psycopg
q = os.environ.get("QUERY_NAME", "shopper_events_v1")
try:
    with psycopg.connect(host=os.environ["PGHOST"], port=os.environ["PGPORT"], dbname=os.environ["PGDATABASE"],
                         user=os.environ["PGUSER"], password=os.environ["PGPASSWORD"], connect_timeout=5,
                         options="-c statement_timeout=5000") as c:
        r = c.execute("""SELECT max(batch_id), max(committed_at),
                                round(extract(epoch FROM now() - max(committed_at))::numeric, 1),
                                (SELECT worst_file_latency_s FROM kloudkart.v_batch_latency
                                  WHERE query_name = %s ORDER BY batch_id DESC LIMIT 1)
                         FROM kloudkart.batch_log WHERE query_name = %s""", (q, q)).fetchone()
        print(f"database: last batch {r[0]} committed {r[1]} ({r[2]} s ago); its worst file latency {r[3]} s")
except psycopg.Error as e:
    print(f"database: UNREACHABLE ({type(e).__name__}): runbook section 8, 'Database down'")
PY
    [ -n "$P" ] || exit 3 ;;

  logs)
    grep -E '"event": "(batch_committed|batch_skipped|query_failed|query_started|job_start|job_stopped|giving_up|version_not_active|file_possibly_partial|catalogue_rows_ignored)' \
      "$LOG_DIR/${QUERY_NAME}.log" | tail -n "${2:-10}" || echo "(no batch lines yet in logs/${QUERY_NAME}.log)" ;;

  *) echo "usage: ops.sh start|stop|kill|status|logs [n]"; exit 2 ;;
esac
