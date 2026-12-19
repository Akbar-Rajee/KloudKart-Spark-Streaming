# Drill 2 with Spark-side state, rehearsed 19 December 2026

The reviewer's gap: earlier Drill 2 rehearsals changed only the database side
(a new scoreboard), so they never tested what the runbook says about a change
to **Spark-side state** (section 6, third row). This rehearsal tests it.

Script: [`tests/drill2_stateful_rehearsal.py`](../../../tests/drill2_stateful_rehearsal.py), run in the spark
container (Spark 4.1.3, `local[2]`, container 2 CPU / 4 GiB; host i7-10510U
4C/8T, 31 GB, Windows 11 + Docker Desktop) on six archived event files copied
into a throwaway folder under `/tmp`. It never touched `landing/`,
`checkpoints/` or the database. Each phase restarts a query on an existing
checkpoint, as a careless deploy would.

```
docker compose cp tests/drill2_stateful_rehearsal.py spark:/tmp/
docker compose exec -T spark spark-submit --master "local[2]" /tmp/drill2_stateful_rehearsal.py /opt/kloudkart/landing/_archive
```

## Results (`results.jsonl`; Spark's own log in `stderr.log`; times in `run.txt`)

| Phase | Change on deploy | What Spark did |
|---|---|---|
| A | v1 as shipped: no Spark-side state | read 3 files, 270 rows |
| B | same checkpoint, **add** `withWatermark` + `dropDuplicates(event_id, event_time)` | **refused**, loudly, on the first batch: `CANNOT_LOAD_STATE_STORE.CANNOT_READ_DELTA_FILE_NOT_EXISTS` (the checkpoint has no state for an operator that did not exist) |
| C | same checkpoint, **change** the dropDuplicates key to (event_id, session_id, event_time) | **refused**: `STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE`, naming the old and new key |
| D | the runbook's procedure: B's code under a **new name** (new checkpoint) | ran: re-read every file; of 515 rows landed by then, kept 423: the 92 dropped are exactly the re-uploaded copy of a file A had read |
| E | D's checkpoint, which now holds working state, with C's key change and one new file | **refused**: `STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE` |

## What this changes

* The runbook said such a change makes Spark "refuse to start with a
  state-schema error, or worse, silently mix old and new state". On Spark
  4.1.3, in all three cases it **refused loudly** on the first batch (not at
  start), and mixed nothing. The runbook now says that, and why the new-name
  procedure is the fix.
* Spark's message offers `spark.sql.streaming.stateStore.stateSchemaCheck=false`
  to force the run "with non-deterministic behavior". The runbook now forbids it.
* In the real job these errors would surface inside the batch function: the
  batch's transaction rolls back, and the restart policy backs off and gives up
  (6 failures in a row), which pages. That path is tested for other failures
  (`evidence/stage8/hardening_2026-12-19/`), not with this exact error.
* Today's job has no Spark-side state (all de-duplication is in PostgreSQL by
  `event_id`), so this applies only if a future change adds some.
