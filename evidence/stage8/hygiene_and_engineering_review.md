# Hygiene and engineering review (Stage 8)

2026-12-17. The professional hygiene checklist was run against the whole repo, together with a review for efficiency, trade-offs, anti-patterns and robustness. Every hit is fixed, or kept with the reason given. Commands are from the checklist's automated sweep, run from the repo root in Git Bash.

## Automated sweep
| Check | Result | Action |
|---|---|---|
| Merge-conflict markers | 0 | – |
| Leftover debug prints | 0 | – |
| Notes to self, internal codes | 1 hit: `XXX` in a date-format string (`parsing.py`, `yyyy-MM-dd'T'HH:mm:ssXXX` = Spark's offset pattern) | Kept: not a note. A comment reading "then add…" was reworded |
| ADRs listing the chosen option as an alternative | 0 | – |
| Duplicate files | 4 empty `.gitkeep` files in folders that now hold files | **Removed**. The empty `jobs/common/__init__.py` stays (it makes the package importable) |
| Unguarded `sum`/`max` | Views: sums per category over existing rows (never empty groups; columns `NOT NULL DEFAULT 0`) | Kept. **Fixed** the two rebuild scripts' "after" totals (`coalesce`: an empty board printed NULL) |
| Unsorted `os.listdir` | 1, in the checkpoint guard: only `max()` is taken | Kept: the order cannot matter |
| Secrets committed | 0 files, 0 inline values; the `.env` password value is checked against staged files before every commit | – |
| Stray files at the repo root | supplied brief and requirements register | **Moved** to `course/` with an index (`course/README.md`); the root now holds only deliverables the brief names, plus the unmodified generator, whose path the brief and the container mount use |
| Shell scripts without `set -euo pipefail` | `jobs/ops.sh`, `tools/load_test.sh` | **Fixed**, with the traps handled: `tail \| grep -q` under pipefail (now `grep … <(tail …)`), `pkill` races, an unknown step, a missing generator count. `ops.sh` re-tested: status, logs, refusals, a full stop and start of the live job (`ops_strict_mode_test.txt`). `load_test.sh`: syntax-checked and the unknown-step path tested; **not** re-run end to end (the Stage 7 numbers come from the earlier version) |
| Non-atomic writes | `reconcile.py --out`, `profile_feed.py` wrote in place | **Fixed** (temp file + rename). The monitor state and job status were already atomic; the generator is supplied and unmodified |
| Lambdas, bare `except`, swallowed errors | 0 (two `try/except: pass` replaced by `contextlib.suppress`, each with a comment saying why) | – |
| Images not pinned by digest | postgres, mailpit, redpanda, the Spark base | **Pinned** (`docker-compose.yml`, `spark/Dockerfile`). `kloudkart-spark:4.1.3` is built locally from the pinned base. Note: changing an image line recreates the container; the database volume survived it (67,746 events before and after) |
| Broken Markdown links | 0 | – |
| Lint (`ruff 0.14.10`, `E,F,W,B,UP,SIM,PL,C4,PIE,RET`) | 27 findings | **All checks passed** after fixes: magic numbers named (`RECENT_FILE_WINDOW_S`, `EXTRA_COLUMN_TOKENS`, `LATENESS_BUCKETS_S`, `_ISO_SECONDS_LEN`, `EVENT_TYPE_COL`, `STATS_FIELDS`), files read through context managers or `Path`, argument parsing in `feed_from_folder.py`, `zip(strict=False)` with a reason. Five `noqa` comments, each with its reason on the same line (writer methods that take one batch's parts; an optional import) |
| Windows line endings in files the containers run (new check) | Found the hard way: Drill 2 attempt 1 | **Fixed**, and added to the checklist and the sweep |
| Timestamps without a time zone (new check) | none in the pipeline (`timestamptz` everywhere); `snapshot.sql` cast `now()` to a plain timestamp | **Fixed** |
| Inserts without a conflict rule (new check) | every pipeline insert has `ON CONFLICT`, or runs inside the same all-or-nothing transaction after a delete (rebuilds) or only for rows just inserted (late-arrival log) | – |

**Regression checks after the lint fixes**, run on real data: the plain-Python parser found every event the database attributes to the last 25 live files (1,760 events, 0 missing); `check_generator_log.py` gives identical output before and after; `reconcile.py --all --out` gives `PASS` and valid JSON; both rebuild scripts give mismatch 0.

## Efficiency
| Finding | Measured | Action |
|---|---|---|
| Freshness monitor read the details of **every** file in `landing/` on every 10 s check | 0.83–0.87 s per check at 706 files (0.25 CPU container); would be ~100 s at a full day's ~28,800 files, longer than the check interval | **Fixed**: lists names only, and reads details only of files not yet confirmed loaded: **0.009–0.010 s** per check, same answer; a waiting file is still detected (`monitor_check_cost.txt`) |
| Spark's file source re-lists and checks every file every trigger | 10–28 s per trigger at 624–706 files; it was why the first files after an idle hour took 50 s (Drill 1) | Not fixable inside Spark's file source (its `cleanSource=archive` was tested in Stage 7: no help under load). Decision and fix plan: ADR-005, postmortem action 4. **18 Dec:** archiving switched on for the live job; at today's rate (not under ×10 load) it keeps the folder small: 91 min, 0 files over 30 s |
| A new query version re-reads every file to find the few it has not seen | 686 files re-read in ~1.5 min, 80,751 duplicate rows rejected (Drill 2) | Accepted: it is the safe way to catch files that land during the switch. History comes from the raw table, not from the re-read. **18 Dec:** with archiving on, only the few files still in `landing/` are re-read (15 were waiting in the rehearsal, `drill2_archive_rehearsal_2026-12-18/`) |
| Start-up ~90 s (Java, 31 s warm-up, first listing) | Drill 1: 86 s | Documented in the runbook; postmortem action 6. **18 Dec:** ~25 s with archiving on (22-24 s measured) |

## Trade-offs made deliberately
| Choice | Gain | Cost |
|---|---|---|
| Aggregation in PostgreSQL inside each batch's transaction, not in Spark state | Crash safety and duplicate safety come from one database transaction; most scoreboard changes deploy without touching the checkpoint | The database does the summing (2–17% CPU average in the load test) |
| Distinct shoppers kept as rows (`scoreboard_sessions_v2`), not as an approximate count | Exact, and correct under re-uploads (proved) | One row per shopper per minute per category (43,060 rows for 67,746 events); grows with traffic, so it needs a retention rule before go-live |
| Re-read everything on a new version | Nothing landing during the switch can be missed | ~1.5 min of re-reading; the alert is protected from it. **18 Dec:** with archiving on, only the files still in `landing/` are re-read |
| Keep Spark for now (ADR-005) | Proven, drilled, documented | Over-sized for the volume, and listing-bound before the end of a trading day. **18 Dec:** archiving switched on; 91 min at today's rate with no file over 30 s; a full day untested |

## Anti-patterns removed
| Anti-pattern | Where it was | Now |
|---|---|---|
| A runbook note as the only protection ("remember to pass `-e QUERY_NAME=v2`") | after a cutover | `active_version` row + start-up guard; `ops` and `reconcile` follow it by default (Drill 2: a mistaken v1 start was refused) |
| Trusting a process's own last words | `ops status` and the alert email quoted a dead job's status file | marked `STALE` with its age; the alert reports heartbeat age |
| Hard-coded job name in the monitor | `status_shopper_events_v1.json` | follows the active version |
| Measuring freshness on re-read input | batch latency used the oldest file in the batch | only files new to the database count |
| Orchestration that carries on after a failed step | Drill 2 attempt 1 | the runbook says what success looks like at each step and to stop at the first failure |
| View rollback that could not work (a view cannot lose columns in place) | `003_views.sql` | drop and create in one transaction |
| One bad line able to stop the whole pipeline | a NUL character or an absurd quantity reached the database, which refused the batch on every restart | the parser decides everything the database would refuse (`rules.py`, reasons `contains_nul`, `implausible_quantity`; out-of-range prices kept and flagged) |
| Counting restarts without asking whether anything got through | the job allowed 20 restarts in its window, so a batch that fails every time was retried for many minutes before it gave up | restart policy (`rules.py`): back-off 5-60 s; give up after 6 failures in a row with no batch committed (or 10 in 10 min), with the reason in the log and exit code 1; a failure after progress starts the count again |
| Assuming the active version cannot change mid-batch | the version was checked only at start-up | every batch re-reads `active_version` `FOR SHARE` inside its transaction; a refused batch writes nothing (exit code 3) |

## Re-sweep, 19 December (after the robustness review)
The whole sweep above was run again on the hardened code: 0 conflict markers, 0 debug prints, 0 secrets, 0 broken links, ruff `All checks passed`, every shell script (including `tests/run_db_integration.sh`) under `set -euo pipefail`, LF everywhere except the one recorded email capture (`evidence/stage5/alert_emails.txt`, kept as received). New inserts all carry `ON CONFLICT` or run in the scratch test database; new writes use temp file + rename. Results of the new tests and the live run: `hardening_2026-12-19/`.
