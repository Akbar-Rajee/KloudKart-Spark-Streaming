# Drill 2, attempt 1 (failed at 14:57:58 UTC, aborted 15:00)

`ops.sh` had been saved with Windows line endings (CRLF) by an editing script a few minutes earlier, so inside the Linux container
`ops stop` / `ops start` failed with `$'\r': command not found`. The orchestration did not check their exit codes, so it carried on:
v2 was declared active and the analyst views were switched to the v2 board, while v1 kept running and v2 never started.

Effect: from 14:58:16 to 15:01 the analyst views showed the v2 board, which missed the 1,331 events v1 loaded after the v2 rebuild
(50 minute-cells behind). No event was lost or double-counted: the raw table had every event (66,282), and v1's board was complete.

Recovered by attempt 2 (`../drill2_*.txt`), which starts by re-running `sql/003_views.sql` (views back on the complete v1 board).
`drill2_run.log` is empty on purpose and kept as found: it was meant for the v2 job's output, and v2 never started (the `ops start` failure is in `drill2_05_start_rebuild_cutover.txt`).

Lessons are in `evidence/stage8/SUMMARY.md` (Drill 2 and "Fixes made because of the drills"), `.gitattributes` (shell scripts forced to LF) and the runbook: every step checks the previous one's exit code.
