#!/usr/bin/env bash
# load_test.sh - repeatable load steps for one design (spark | poller).
# Run from the repo root in Git Bash, with the live job STOPPED (they share 2 CPUs):
#   bash tools/load_test.sh spark          # all steps
#   bash tools/load_test.sh poller x1 x3   # chosen steps
#   GEN_MINUTES=100 bash tools/load_test.sh sparkarchive long   # ~90 min at today's rate
#
# Each step: a fresh landing subfolder, a fresh query name, its own cohort
# (Load_<step>, the SAME for both designs, so both get identical events), into a
# separate database per design (never the live tables). The generator runs as
# shipped, paced with --rate and capped with --max-batches.
# Results: evidence/stage7/load_results.jsonl (one JSON line per design x step).
set -euo pipefail
export MSYS_NO_PATHCONV=1
DESIGN="${1:?spark|sparkarchive|poller}"; shift
# sparkarchive = Spark with cleanSource=archive (processed files moved out of the folder)
STEPS="${*:-x1 x3 x3f x10 x20 x40}"
OUT=evidence/stage7; mkdir -p "$OUT" logs
DB="kloudkart_load_${DESIGN}"
RUN="${RUN:-$(date +%m%d%H%M)}"          # fresh folder + query names per run
# A repeat must use new events: the same cohort re-sends the same event ids, which the
# database rejects as duplicates. COHORT_SUFFIX=_r2 gives both designs new, identical events.
SUFFIX="${COHORT_SUFFIX:-}"
SPARK_C=$(docker compose ps --format "{{.Name}}" spark)
DB_C=$(docker compose ps --format "{{.Name}}" db)
PY=python

# step -> "rate files flash"   (files: ~80 rows each, ~176 in a flash sale)
spec() { case "$1" in
  x1)  echo "27 60 0" ;;      # today's rate, ~3 min
  x3)  echo "80 180 0" ;;     # traffic tripled, ~3 min
  x3f) echo "175 180 1" ;;    # tripled + flash sale, ~3 min
  x10) echo "270 400 0" ;;    # beyond: ~10x today
  x20) echo "540 600 0" ;;    # ~20x
  x40) echo "1080 1200 0" ;;  # ~40x
  x80) echo "2160 2400 0" ;;  # ~80x: where does the poller (or the generator) break?
  x160) echo "4320 4800 0" ;; # ~160x
  long) echo "27 1800 0" ;;    # today's rate for ~90 min: does the day's folder slow it?
  *) echo "unknown step $1" >&2; exit 2 ;; esac; }

psql_load() { docker compose exec -T db psql -U kloudkart -d "$DB" -Atc "$1"; }

for STEP in $STEPS; do
  SPEC="$(spec "$STEP")"                    # unknown step: stops here (exit 2)
  read -r RATE FILES FLASH <<< "$SPEC"
  Q="load_${DESIGN}_${STEP}_${RUN}"
  DIR="landing/load/${RUN}/${DESIGN}_${STEP}"
  mkdir -p "$DIR"
  echo "=== $DESIGN $STEP: ${RATE} ev/s asked, ${FILES} files$([ "$FLASH" = 1 ] && echo ', flash sale')"

  # 1. start the consumer on an empty folder
  if [ "$DESIGN" != poller ]; then
    docker compose exec -T -e CLEAN_SOURCE="$([ "$DESIGN" = sparkarchive ] && echo archive || echo off)" \
      -e QUERY_NAME="$Q" -e LANDING_DIR="/opt/kloudkart/$DIR" -e PGDATABASE="$DB" \
      spark bash /opt/kloudkart/jobs/ops.sh start || { echo "start failed"; exit 1; }
  else
    docker compose exec -d -e QUERY_NAME="$Q" -e LANDING_DIR="/opt/kloudkart/$DIR" -e PGDATABASE="$DB" \
      spark python3 /opt/kloudkart/jobs/poller.py
    for i in $(seq 1 30); do sleep 1; grep -q poller_start "logs/$Q.log" 2>/dev/null && break; done
  fi

  # 2. sample CPU / memory of the spark and db containers while the step runs
  STATS="$OUT/stats_${Q}.csv"; : > "$STATS"
  ( while [ ! -f "$OUT/.stop_stats" ]; do
      docker stats --no-stream --format "{{.Name}},{{.CPUPerc}},{{.MemUsage}}" \
        "$SPARK_C" "$DB_C" | sed "s/^/$(date +%s),/" >> "$STATS"
    done ) &
  SAMPLER=$!

  # 3. the feed, as shipped
  GEN="$OUT/gen_${Q}.log"
  T_GEN0=$(date +%s)
  $PY event_generator.py --cohort "Load_${STEP}${SUFFIX}" --out "$DIR" --rate "$RATE" --max-batches "$FILES" \
      --minutes "${GEN_MINUTES:-15}" $([ "$FLASH" = 1 ] && echo --flash-sale) > "$GEN" 2>&1
  T_GEN1=$(date +%s)

  # 4. wait for the consumer to load every file (max 10 min)
  ONDISK=$(sed -n "s/^\([0-9]*\) file(s).*/\1/p" "$GEN")   # files written (archive may move them)
  : "${ONDISK:?the generator log $GEN has no 'N file(s)' line: the feed did not finish}"
  for i in $(seq 1 300); do
    N=$(psql_load "select count(*) from kloudkart.file_manifest where query_name='$Q'") || N=0   # a DB hiccup: retry
    [ "$N" -ge "$ONDISK" ] && break; sleep 2
  done
  T_DRAINED=$(date +%s)

  # 5. stop the consumer and the sampler
  if [ "$DESIGN" != poller ]; then
    docker compose exec -T -e QUERY_NAME="$Q" spark bash /opt/kloudkart/jobs/ops.sh stop > /dev/null
  else
    touch "logs/STOP_$Q"; sleep 6
  fi
  touch "$OUT/.stop_stats"; wait $SAMPLER; rm -f "$OUT/.stop_stats"

  # 6. results
  SQLJSON=$(psql_load "select row_to_json(t) from (
      select count(*) files, sum(data_lines) data_lines,
             round(percentile_cont(0.5)  within group (order by landed_to_queryable_s)::numeric,1) p50_s,
             round(percentile_cont(0.95) within group (order by landed_to_queryable_s)::numeric,1) p95_s,
             max(landed_to_queryable_s) max_s,
             count(*) filter (where landed_to_queryable_s > 30) files_over_30s,
             extract(epoch from max(landed_at) - min(landed_at)) feed_span_s,
             extract(epoch from max(committed_at) - max(landed_at)) drain_after_last_file_s
      from kloudkart.v_file_latency where query_name='$Q') t")
  BATCHJSON=$(psql_load "select row_to_json(t) from (select count(*) batches, sum(inserted) inserted,
      sum(duplicates) duplicates, sum(quarantined) quarantined from kloudkart.batch_log where query_name='$Q') t")
  $PY tools/load_summarise.py --design "$DESIGN" --step "$STEP" --rate "$RATE" --files "$FILES" \
      --flash "$FLASH" --query "$Q" --gen "$GEN" --stats "$STATS" --gen-seconds $((T_GEN1 - T_GEN0)) \
      --drained-after $((T_DRAINED - T_GEN1)) --sql "$SQLJSON" --batch "$BATCHJSON" \
      | tee -a "$OUT/load_results.jsonl"
done
