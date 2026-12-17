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
# Pass settings with -e, e.g.  docker compose exec -e QUERY_NAME=shopper_events_v2 spark bash ... start
set -u
QUERY_NAME="${QUERY_NAME:-shopper_events_v1}"
LOG_DIR="${LOG_DIR:-/opt/kloudkart/logs}"
JOB=/opt/kloudkart/jobs/stream_events.py
OUT="$LOG_DIR/${QUERY_NAME}.stdout"
STATUS="$LOG_DIR/status_${QUERY_NAME}.json"
mkdir -p "$LOG_DIR"

pids() { pgrep -f "SparkSubmit.*stream_events.py" || true; }

case "${1:-status}" in
  start)
    if [ -n "$(pids)" ]; then
      echo "REFUSED: a streaming job is already running (pid $(pids | tr '\n' ' '))."
      echo "Two copies writing one checkpoint can corrupt it. Stop it first."
      exit 1
    fi
    rm -f "$LOG_DIR/STOP_${QUERY_NAME}"
    echo "$(date -u +%FT%TZ) ops.sh start QUERY_NAME=$QUERY_NAME FAULT_INJECT=${FAULT_INJECT:-}" >> "$OUT"
    # only look at log lines written AFTER this start, never an older run's
    BEFORE=$(wc -l < "$OUT")
    nohup spark-submit "$JOB" >> "$OUT" 2>&1 &
    for i in $(seq 1 60); do
      sleep 2
      if tail -n +"$((BEFORE + 1))" "$OUT" | grep -q '"event": "query_started"'; then
        echo "started: $QUERY_NAME (pid $(pids | head -1)); log: logs/${QUERY_NAME}.log"
        exit 0
      fi
      if tail -n +"$((BEFORE + 1))" "$OUT" | grep -q '"result": "REFUSED"'; then
        echo "REFUSED by the checkpoint guard:"
        tail -n +"$((BEFORE + 1))" "$OUT" | grep '"result": "REFUSED"' | sed 's/.*"reason": "\([^"]*\)".*/  \1/'
        echo "  -> runbook.md, section 'Checkpoint: deleted, lost or out of step'"
        exit 3
      fi
      if [ -z "$(pids)" ]; then
        echo "FAILED: the job exited during start-up. Last lines:"; tail -n 5 "$OUT"; exit 1
      fi
    done
    echo "WARNING: no query_started line after 120 s; check: ops.sh logs"; exit 1 ;;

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
    pkill -9 -f "SparkSubmit.*stream_events.py"
    pkill -9 -f "python3.*stream_events.py" 2>/dev/null || true
    echo "killed" ;;

  status)
    P="$(pids)"
    echo "process : ${P:+running (pid $(echo $P | tr '\n' ' '))}${P:-NOT RUNNING}"
    [ -f "$STATUS" ] && echo "status  : $(tr -d '\n' < "$STATUS" | sed 's/  */ /g')"
    python3 - <<'PY'
import os, psycopg
q = os.environ.get("QUERY_NAME", "shopper_events_v1")
with psycopg.connect(host=os.environ["PGHOST"], port=os.environ["PGPORT"], dbname=os.environ["PGDATABASE"],
                     user=os.environ["PGUSER"], password=os.environ["PGPASSWORD"]) as c:
    r = c.execute("""SELECT max(batch_id), max(committed_at),
                            round(extract(epoch FROM now() - max(committed_at))::numeric, 1),
                            (SELECT worst_file_latency_s FROM kloudkart.v_batch_latency
                              WHERE query_name = %s ORDER BY batch_id DESC LIMIT 1)
                     FROM kloudkart.batch_log WHERE query_name = %s""", (q, q)).fetchone()
    print(f"database: last batch {r[0]} committed {r[1]} ({r[2]} s ago); its worst file latency {r[3]} s")
PY
    ;;

  logs)
    grep -E '"event": "(batch_committed|batch_skipped|query_failed|query_started|job_start|job_stopped|giving_up)' \
      "$LOG_DIR/${QUERY_NAME}.log" | tail -n "${2:-10}" ;;

  *) echo "usage: ops.sh start|stop|kill|status|logs [n]"; exit 2 ;;
esac
